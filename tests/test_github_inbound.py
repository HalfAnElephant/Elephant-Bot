import hashlib
import hmac
import json
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from elephant.adapters.github.inbound import accept_comment
from elephant.app import create_app
from elephant.config import Settings
from elephant.domain import OutboundEnvelope
from elephant.storage.schema import inbox


@pytest.fixture
def github_config(monkeypatch):
    monkeypatch.setenv("TEST_GITHUB_WEBHOOK", "webhook-secret")
    return SimpleNamespace(instance_id="github", bot_id="elephant-bot", host="github.com",
        repositories={"42": "acme/repo"}, sender_ids=("7",), installation_id=None,
        webhook_secret_env="TEST_GITHUB_WEBHOOK")


@pytest.fixture
def comment_payload(clock):
    return {"action": "created", "repository": {"id": 42, "full_name": "acme/repo"},
        "sender": {"id": 7, "type": "User"}, "issue": {"number": 12, "title": "DO NOT INCLUDE"},
        "comment": {"id": 123, "user": {"id": 7, "type": "User"},
            "body": "@elephant-bot please inspect", "created_at": clock.now().isoformat(),
            "html_url": "https://github.com/acme/repo/issues/12#issuecomment-123"}}


def signed(payload):
    body = json.dumps(payload).encode()
    return body, {"x-github-event": "issue_comment", "x-hub-signature-256": "sha256=" + hmac.new(
        b"webhook-secret", body, hashlib.sha256).hexdigest()}


def test_authenticated_comment_is_durable_and_deduplicated(github_config, comment_payload, incoming, clock):
    body, headers = signed(comment_payload)
    first = accept_comment(github_config, "deployment", incoming, clock, body, headers)
    second = accept_comment(github_config, "deployment", incoming, clock, body, headers)
    assert first["accepted"] and not second["accepted"]
    assert first["event_id"] == second["event_id"]
    [event] = incoming.pending()
    assert event.text == "please inspect\n\nhttps://github.com/acme/repo/issues/12#issuecomment-123"
    assert event.conversation.remote_conversation_id == "42#12"
    assert event.principal.remote_user_id == "7"
    assert event.principal.identity_namespace == "github.com"
    assert event.reply_context.permalink == comment_payload["comment"]["html_url"]
    with incoming.db.engine.connect() as conn:
        assert conn.execute(select(inbox.c.state)).scalar_one() == "PENDING"


@pytest.mark.parametrize("text", ["@elephant-bot", "@elephant-bot \n "])
def test_empty_addressed_comment_is_accepted(github_config, comment_payload, incoming, clock, text):
    comment_payload["comment"]["body"] = text
    assert accept_comment(github_config, "deployment", incoming, clock, *signed(comment_payload))["accepted"]
    [event] = incoming.pending()
    assert event.text.strip() == event.reply_context.permalink


@pytest.mark.parametrize("change", ["repository_id", "repository_name", "sender", "bot", "self", "mention", "indented", "quoted", "fenced", "action"])
def test_filters_unapproved_sources(github_config, comment_payload, incoming, clock, change):
    if change == "repository_id":
        comment_payload["repository"]["id"] = 43
    elif change == "repository_name":
        comment_payload["repository"]["full_name"] = "evil/repo"
    elif change == "sender":
        comment_payload["sender"]["id"] = 8
    elif change == "bot":
        comment_payload["sender"]["type"] = "Bot"
    elif change == "self":
        comment_payload["sender"]["login"] = "elephant-bot"
    elif change in {"indented", "quoted", "fenced"}:
        prefix = {"indented": "    ", "quoted": "> ", "fenced": "```\n"}[change]
        comment_payload["comment"]["body"] = prefix + "@elephant-bot please inspect"
    elif change == "mention":
        comment_payload["comment"]["body"] = "hello @elephant-bot please inspect"
    else:
        comment_payload["action"] = "edited"
    assert not accept_comment(github_config, "deployment", incoming, clock, *signed(comment_payload))["accepted"]
    assert incoming.pending() == []


def test_rejects_tampering_and_forged_permalink(github_config, comment_payload, incoming, clock):
    body, headers = signed(comment_payload)
    with pytest.raises(PermissionError):
        accept_comment(github_config, "deployment", incoming, clock, body + b" ", headers)
    comment_payload["comment"]["html_url"] = "https://evil.invalid/"
    with pytest.raises(ValueError):
        accept_comment(github_config, "deployment", incoming, clock, *signed(comment_payload))
    assert incoming.pending() == []


def test_webhook_disabled_by_default(tmp_path, monkeypatch):
    for key in ("ALL_PROXY", "all_proxy", "HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"):
        monkeypatch.delenv(key, raising=False)
    app = create_app(Settings(database=str(tmp_path / "disabled.db")), run_background=False)
    try:
        assert TestClient(app).post("/webhooks/github", content=b"{}").status_code == 404
    finally:
        app.state.db.close()


def test_webhook_http_contract(tmp_path, monkeypatch, github_config, comment_payload):
    for key in ("ALL_PROXY", "all_proxy", "HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"):
        monkeypatch.delenv(key, raising=False)
    from elephant.config import GitHubConfig

    config = GitHubConfig(enabled=True, bot_id=github_config.bot_id, repositories=github_config.repositories,
        sender_ids=github_config.sender_ids, webhook_secret_env=github_config.webhook_secret_env)
    app = create_app(Settings(database=str(tmp_path / "enabled.db"), github=config), run_background=False)
    client = TestClient(app)
    body, headers = signed(comment_payload)
    try:
        assert client.post("/webhooks/github", content=body, headers=headers).status_code == 202
        assert client.post("/webhooks/github", content=body, headers=headers).status_code == 200
        assert client.post("/webhooks/github", content=body + b" ", headers=headers).status_code == 401
        malformed_body, malformed_headers = signed({"action": "created"})
        assert client.post("/webhooks/github", content=malformed_body, headers=malformed_headers).status_code == 400
        comment_payload["action"] = "edited"
        ignored_body, ignored_headers = signed(comment_payload)
        assert client.post("/webhooks/github", content=ignored_body, headers=ignored_headers).status_code == 204
        from sqlalchemy.exc import OperationalError

        from elephant.ingress.service import Inbox

        def unavailable(*args, **kwargs):
            raise OperationalError("insert", {}, Exception("unavailable"))

        monkeypatch.setattr(Inbox, "accept", unavailable)
        assert client.post("/webhooks/github", content=body, headers=headers).status_code == 503
    finally:
        app.state.db.close()


@pytest.mark.parametrize("mode", ["empty", "silent", "disabled", "invalid", "failure"])
async def test_authorized_unprocessed_mentions_receive_one_durable_reply(
        tmp_path, monkeypatch, clock, comment_payload, mode):
    from elephant.config import GitHubConfig
    from elephant.storage.schema import outbox

    for key in ("ALL_PROXY", "all_proxy", "HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("TEST_GITHUB_WEBHOOK", "webhook-secret")
    config = GitHubConfig(enabled=True, bot_id="elephant-bot", repositories={"42": "acme/repo"},
        sender_ids=("7",), owner_user_id="7", webhook_secret_env="TEST_GITHUB_WEBHOOK")
    core = create_app(Settings(database=str(tmp_path / "replies.db"), github=config,
        interactive_execution_enabled=mode != "disabled"), clock=clock, run_background=False).state.core
    try:
        if mode == "empty":
            comment_payload["comment"]["body"] = "@elephant-bot"
        accept_comment(config, core.settings.deployment_id, core.inbox, clock, *signed(comment_payload))
        [event] = core.inbox.pending()
        if mode == "silent":
            core.save_state(event.conversation.key, mode="silent")
        if mode in {"invalid", "failure"}:
            async def broken(*args, **kwargs):
                raise ValueError("invalid") if mode == "invalid" else RuntimeError("failed")
            monkeypatch.setattr(core.knowledge, "prepare", broken)
        await core.process(event)
        await core.process(event)
        with core.db.engine.connect() as conn:
            [row] = conn.execute(select(outbox)).mappings().all()
            envelope = json.loads(row["envelope_json"])
            assert envelope["reply_context"]["permalink"] == comment_payload["comment"]["html_url"]
            assert envelope["text"]
            assert core.pre_send(OutboundEnvelope.model_validate_json(row["envelope_json"]))
        from elephant.permissions import PermissionRule
        core.permissions.upsert(PermissionRule(id="deny-source", effect="deny",
            subject={"kind": "person", "adapter_instance_id": "github", "identity_namespace": "github.com",
                     "user_id": "7"}, actions=("conversation.receive",)),
            expected_version=core.permissions.policy_version, actor="fixture")
        assert not core.pre_send(OutboundEnvelope.model_validate_json(row["envelope_json"]))
    finally:
        await core.stop()
        core.db.close()


async def test_github_control_arguments_exclude_permalink(tmp_path, monkeypatch, clock, comment_payload):
    from elephant.config import GitHubConfig
    for key in ("ALL_PROXY", "all_proxy", "HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("TEST_GITHUB_WEBHOOK", "webhook-secret")
    config = GitHubConfig(enabled=True, bot_id="elephant-bot", repositories={"42": "acme/repo"},
        sender_ids=("7",), owner_user_id="7", webhook_secret_env="TEST_GITHUB_WEBHOOK")
    core = create_app(Settings(database=str(tmp_path / "commands.db"), github=config),
        clock=clock, run_background=False).state.core
    try:
        comment_payload["comment"]["body"] = "@elephant-bot /mode silent"
        accept_comment(config, core.settings.deployment_id, core.inbox, clock, *signed(comment_payload))
        [event] = core.inbox.pending()
        original = event.model_dump_json()
        assert await core.command(event) == "已静默；发送 /resume 可恢复。"
        assert core.state(event.conversation.key)["mode"] == "silent"
        assert event.model_dump_json() == original
    finally:
        await core.stop()
        core.db.close()
