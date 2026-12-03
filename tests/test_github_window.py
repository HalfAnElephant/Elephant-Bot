"""Real locked Pi tool execution behind signed GitHub ingress, with offline external transports."""
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import select
from test_github_inbound import signed
from test_pi_bridge import completion_sse

from elephant.app import create_app
from elephant.config import GitHubConfig, Settings
from elephant.harness.pool import SessionPool
from elephant.jobs.worker import GeneralRun, Spool, Worker
from elephant.permissions import PermissionRule
from elephant.providers import ModelCapacity
from elephant.runtime.scheduler import RuntimeClient
from elephant.storage.agent_schema import dialogue_inputs
from elephant.storage.schema import outbox
from elephant.storage.task_schema import tasks


async def test_signed_github_runs_real_pi_task_tool_and_continues_isolated_sessions(tmp_path, clock, monkeypatch):
    pi = Path("node_modules/.bin/pi").resolve()
    if not pi.exists():
        pytest.skip("locked Pi package is not installed")
    for key in ("ALL_PROXY", "all_proxy", "HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("TEST_GITHUB_WEBHOOK", "webhook-secret")
    monkeypatch.setenv("TEST_GITHUB_BOT_TOKEN", "offline-token")
    github_calls, model_requests, runners = [], [], []
    run_requests = {}
    artifact_text = "offline inspection completed\n"

    def github(request):
        github_calls.append(request)
        if request.url.path == "/user":
            return httpx.Response(200, json={"login": "elephant-bot"})
        if request.method == "GET" and request.url.path == "/repos/acme/repo":
            return httpx.Response(200, json={"id": 42, "full_name": "acme/repo"})
        assert request.method == "POST"
        return httpx.Response(201, json={"id": 900 + len(github_calls)})

    github_client = httpx.AsyncClient(transport=httpx.MockTransport(github))
    config = GitHubConfig(enabled=True, bot_id="elephant-bot", repositories={"42": "acme/repo"},
        sender_ids=("7",), owner_user_id="7", webhook_secret_env="TEST_GITHUB_WEBHOOK",
        token_env="TEST_GITHUB_BOT_TOKEN")
    settings = Settings(database=str(tmp_path / "core.db"), github=config, tasks_enabled=True,
        model={"model": "offline", "endpoint": "https://model.invalid/v1/chat/completions"})
    app = create_app(settings, clock=clock, run_background=False, github_client=github_client)
    core = app.state.core
    runtime_client = RuntimeClient(core, core.leader)
    args = SimpleNamespace(workspace=str(tmp_path / "workers"), archive=str(tmp_path / "artifacts"),
        spool=str(tmp_path / "spool"), pi=str(pi), model="offline",
        model_endpoint="https://model.invalid/v1/chat/completions", worker_id="fixture")

    def model(request, runner):
        payload = json.loads(request.content)
        instructions = "\n".join(str(item["content"]) for item in payload["messages"] if item["role"] in {"system", "developer"})
        assert "name: pr-review" in instructions and "name: create-issue" in instructions
        model_requests.append(payload)
        claim = runner.claim
        run_requests[claim["run_id"]] = run_requests.get(claim["run_id"], 0) + 1
        if claim["role"] == "worker" and run_requests[claim["run_id"]] == 1:
            message = {"role": "assistant", "content": None, "tool_calls": [{"id": "write-1",
                "type": "function", "function": {"name": "capability_invoke", "arguments": json.dumps({
                    "name": "workspace.write", "arguments": {"path": "outputs/inspection.txt",
                    "text": artifact_text}})}}]}
        elif claim.get("purpose") == "finalize":
            message = {"role": "assistant", "content": "Completed inspection: outputs/inspection.txt was created."}
        elif claim["role"] == "worker":
            message = {"role": "assistant", "content": "Created outputs/inspection.txt with the inspection result."}
        elif len(model_requests) == 1:
            message = {"role": "assistant", "content": None, "tool_calls": [{"id": "submit-1",
                "type": "function", "function": {"name": "tasks_submit", "arguments": json.dumps({
                    "goal": "Inspect the configured project", "children": [{"goal": "Inspect locally",
                    "delegation_key": "inspect", "environment": "host",
                    "requested_outputs": ["outputs/inspection.txt"], "success_checks": ["artifact"]}]})}}]}
        else:
            message = {"role": "assistant", "content": "The requested work is queued."}
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, text=completion_sse(message))

    def factory(claim, process_id, session_id):
        runner = GeneralRun(args, claim, runtime_client, process_id, session_id, ModelCapacity())
        runner.gateway.transport = httpx.MockTransport(lambda request: model(request, runner))
        runners.append(runner)
        return runner

    pool = SessionPool(factory)
    worker = Worker(runtime_client, "fixture", Spool(tmp_path / "spool"), None, pool=pool)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture")

    async def turn(comment_id, number, text, *, denied=False):
        payload = {"action": "created", "repository": {"id": 42, "full_name": "acme/repo"},
            "sender": {"id": 7, "type": "User", "login": "owner"}, "issue": {"number": number},
            "comment": {"id": comment_id, "user": {"id": 7, "type": "User"},
                "body": "@elephant-bot " + text, "created_at": clock.now().isoformat(),
                "html_url": f"https://github.com/acme/repo/issues/{number}#issuecomment-{comment_id}"}}
        body, headers = signed(payload)
        response = await client.post("/webhooks/github", content=body, headers=headers)
        assert response.status_code == 202, response.text
        await core.tick(dispatch=False)
        claim = core.sessions.claim("fixture")
        if denied:
            assert claim is None
            return None
        assert claim and claim["role"] == "leader"
        claim["host_epoch"] = core.recovery.epoch
        assert await asyncio.wait_for(worker.once(claim), 30)
        clock.advance(61)
        await core.deliver()
        return claim

    try:
        first = await turn(123, 12, "Inspect the configured project")
        with core.db.engine.connect() as conn:
            rows = conn.execute(select(tasks)).mappings().all()
            assert len(rows) == 2, rows
            assert {row["goal"] for row in rows} == {"Inspect the configured project", "Inspect locally"}
            assert conn.execute(select(outbox.c.state)).scalar_one() == "SENT"
        assert any(message.get("role") == "tool" and "task_id" in str(message.get("content"))
                   for request in model_requests for message in request["messages"])
        child_claim = core.tasks.claim("fixture")
        assert child_claim and child_claim["role"] == "worker"
        child_claim["host_epoch"] = core.recovery.epoch
        assert await asyncio.wait_for(worker.once(child_claim), 30)
        child_runner = next(runner for runner in runners if runner.claim["run_id"] == child_claim["run_id"])
        assert (child_runner.gateway.workspace / "outputs/inspection.txt").read_text() == artifact_text
        final_claim = core.sessions.claim("fixture")
        assert final_claim and final_claim["purpose"] == "finalize"
        final_claim["host_epoch"] = core.recovery.epoch
        assert await asyncio.wait_for(worker.once(final_claim), 30)
        clock.advance(61)
        await core.deliver()
        with core.db.engine.connect() as conn:
            assert set(conn.execute(select(tasks.c.state)).scalars()) == {"SUCCEEDED"}
            child = conn.execute(select(tasks).where(tasks.c.id == child_claim["task_id"])).mappings().one()
            artifact = json.loads(child["result_json"])["artifacts"][0]
            assert (core.tasks.archive_root / artifact["id"]).read_text() == artifact_text
        posts = [request for request in github_calls if request.method == "POST"]
        assert json.loads(posts[-1].content)["body"] == (
            "[回复原评论](https://github.com/acme/repo/issues/12#issuecomment-123)\n\n"
            "Completed inspection: outputs/inspection.txt was created.")
        assert posts[-1].url.path == "/repos/acme/repo/issues/12/comments"
        second = await turn(124, 12, "Continue our discussion")
        isolated = await turn(125, 13, "A separate issue")
        assert first["session_id"] == second["session_id"]
        assert isolated["session_id"] != first["session_id"]
        assert "Inspect the configured project" in str(model_requests[-2]["messages"])
        assert "Continue our discussion" not in str(isolated["context"])
        assert "Continue our discussion" not in str(model_requests[-1]["messages"])
        with core.db.engine.connect() as conn:
            assert len(conn.execute(select(dialogue_inputs)).all()) == 3
            assert set(conn.execute(select(outbox.c.state)).scalars()) == {"SENT"}
        posts = [request for request in github_calls if request.method == "POST"]
        assert [request.url.path for request in posts] == ["/repos/acme/repo/issues/12/comments"] * 3 + [
            "/repos/acme/repo/issues/13/comments"]
        assert all(json.loads(request.content)["body"] for request in posts)
        core.permissions.upsert(PermissionRule(id="deny-github-source", effect="deny",
            subject={"kind": "person", "adapter_instance_id": "github", "identity_namespace": "github.com",
                     "user_id": "7"}, actions=("conversation.receive",)),
            expected_version=core.permissions.policy_version, actor="fixture")
        before = len(model_requests), len(github_calls)
        await turn(126, 12, "This source is now denied", denied=True)
        assert before == (len(model_requests), len(github_calls))
    finally:
        await pool.close()
        await client.aclose()
        await core.stop()
        core.db.close()
        await github_client.aclose()
