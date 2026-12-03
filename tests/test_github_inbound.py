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
    with incoming.db.engine.connect() as conn:
        assert conn.execute(select(inbox.c.state)).scalar_one() == "PENDING"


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
