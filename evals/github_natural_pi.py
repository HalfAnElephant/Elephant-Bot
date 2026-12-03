"""Opt-in signed GitHub ingress -> real Pi/model -> in-memory GitHub and Outbox."""

import asyncio
import hashlib
import hmac
import json
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

import httpx
from github_review_live import dispatch, fixture
from sqlalchemy import select

from elephant.app import create_app
from elephant.clock import FakeClock
from elephant.config import GitHubConfig, Settings
from elephant.harness.pool import SessionPool
from elephant.jobs.worker import GeneralRun, Spool, Worker
from elephant.providers import ModelCapacity
from elephant.runtime.scheduler import RuntimeClient
from elephant.storage.schema import outbox


async def main():
    config_home = Path(os.environ.get("SYNTHETIC_MODEL_CONFIG", str(Path.home() / ".pi/agent")))
    defaults = json.loads((config_home / "settings.json").read_text())
    provider = json.loads((config_home / "models.json").read_text())["providers"][defaults["defaultProvider"]]
    endpoint = provider["baseUrl"].rstrip("/") + "/chat/completions"
    assert endpoint == "https://api.deepseek.com/v1/chat/completions"
    key = provider["apiKey"]
    assert not key.startswith("!")
    os.environ["SYNTHETIC_MODEL_KEY"] = os.environ.get(key, key)
    os.environ["SYNTHETIC_WEBHOOK"] = "isolated-evaluation-secret"
    os.environ["SYNTHETIC_GITHUB_TOKEN"] = "offline-token"
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        os.environ.pop(name, None)
    data, calls, posts, runners = fixture(False), [], [], []
    request_text = "帮我看看这个 PR，需要改哪里？把具体问题留在行内评论。"
    report = {
        "source_user_request": request_text,
        "model": defaults["defaultModel"],
        "boundary": "Temporary empty DB; real signed ingress, Leader, Pi RPC, configured model and Outbox. GitHub and verification are synthetic; no external GitHub writes or shell/filesystem tools available to model.",
    }

    def github(request):
        if request.url.path == "/user":
            return httpx.Response(200, json={"login": "elephant-bot"})
        if request.method == "GET":
            return httpx.Response(200, json={"id": 42, "full_name": "example/offline-review"})
        assert request.url.path == "/repos/example/offline-review/issues/17/comments"
        posts.append(json.loads(request.content))
        return httpx.Response(201, json={"id": 900})

    github_client = httpx.AsyncClient(transport=httpx.MockTransport(github))
    with tempfile.TemporaryDirectory(prefix="github-natural-pi-") as temporary:
        root, clock = Path(temporary), FakeClock()
        settings = Settings(
            database=str(root / "core.db"),
            tasks_enabled=True,
            github=GitHubConfig(
                enabled=True,
                bot_id="elephant-bot",
                repositories={"42": "example/offline-review"},
                sender_ids=("7",),
                owner_user_id="7",
                webhook_secret_env="SYNTHETIC_WEBHOOK",
                token_env="SYNTHETIC_GITHUB_TOKEN",
            ),
            model={
                "model": defaults["defaultModel"],
                "endpoint": endpoint,
                "api_key_env": "SYNTHETIC_MODEL_KEY",
            },
        )
        app = create_app(settings, clock=clock, run_background=False, github_client=github_client)
        core = app.state.core
        runtime = RuntimeClient(core, core.leader)
        args = SimpleNamespace(
            workspace=str(root / "workers"),
            archive=str(root / "artifacts"),
            spool=str(root / "spool"),
            pi=os.environ.get("SYNTHETIC_PI", str(Path("node_modules/.bin/pi").resolve())),
            model=defaults["defaultModel"],
            model_endpoint=endpoint,
            model_key_env="SYNTHETIC_MODEL_KEY",
            worker_id="synthetic",
        )

        def factory(claim, process_id, session_id):
            runner = GeneralRun(args, claim, runtime, process_id, session_id, ModelCapacity())
            registry = runner.gateway.registry
            capability, _, action = registry.entries["gh.exec"]

            async def execute(arguments, context):
                result = dispatch(arguments, data)
                calls.append({"arguments": arguments, "result": json.loads(json.dumps(result))})
                return result

            registry.verify = None
            registry.entries = {"gh.exec": (capability, execute, action)}

            async def verify(context, action, arguments, result):
                return ("FAILED" if result.get("error") else "VERIFIED"), result

            runner.gateway.verify = verify
            runners.append(runner)
            return runner

        pool = SessionPool(factory)
        worker = Worker(runtime, "synthetic", Spool(root / "spool"), None, pool=pool)
        client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture")
        try:
            payload = {
                "action": "created",
                "repository": {"id": 42, "full_name": "example/offline-review"},
                "sender": {"id": 7, "type": "User", "login": "owner"},
                "issue": {"number": 17, "pull_request": {}},
                "comment": {
                    "id": 123,
                    "user": {"id": 7, "type": "User"},
                    "body": "@elephant-bot " + request_text,
                    "created_at": clock.now().isoformat(),
                    "html_url": "https://github.com/example/offline-review/pull/17#issuecomment-123",
                },
            }
            body = json.dumps(payload).encode()
            signature = "sha256=" + hmac.new(b"isolated-evaluation-secret", body, hashlib.sha256).hexdigest()
            response = await client.post(
                "/webhooks/github",
                content=body,
                headers={"x-github-event": "issue_comment", "x-hub-signature-256": signature},
            )
            report["webhook_status"] = response.status_code
            assert response.status_code == 202, response.text
            await core.tick(dispatch=False)
            claim = core.sessions.claim("synthetic")
            assert claim and claim["role"] == "leader"
            claim["host_epoch"] = core.recovery.epoch
            report["worker_completed"] = await asyncio.wait_for(worker.once(claim), 180)
            report["run_roles"] = [claim["role"]]
            for _ in range(6):
                followup = core.tasks.claim("synthetic") or core.sessions.claim("synthetic")
                if not followup:
                    break
                followup["host_epoch"] = core.recovery.epoch
                report["run_roles"].append(followup["role"] + ":" + followup.get("purpose", "work"))
                await asyncio.wait_for(worker.once(followup), 180)
            for _ in range(10):
                clock.advance(3)
                await core.deliver()
            with core.db.engine.connect() as conn:
                report["outbox_states"] = list(conn.execute(select(outbox.c.state)).scalars())
                report["outbox_receipts"] = list(conn.execute(select(outbox.c.receipt_json)).scalars())
            report.update(reviews=data["reviews"], tool_calls=calls, sent_messages=posts)
            report["passed"] = bool(
                len(data["reviews"]) == 1
                and data["reviews"][0]["event"] == "COMMENT"
                and data["reviews"][0].get("comments")
                and posts
                and "SENT" in report["outbox_states"]
                and "PENDING" not in report["outbox_states"]
            )
        finally:
            await pool.close()
            await client.aclose()
            await core.stop()
            core.db.close()
            await github_client.aclose()
            output = Path(sys.argv[1] if len(sys.argv) > 1 else "test-results/github-natural-pi.json")
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print(
            json.dumps(
                {k: report.get(k) for k in ("webhook_status", "worker_completed", "outbox_states", "passed")}
            )
        )
        assert report["passed"], "inspect report"


if __name__ == "__main__":
    asyncio.run(main())
