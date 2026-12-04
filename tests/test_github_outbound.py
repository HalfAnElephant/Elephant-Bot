from datetime import timedelta
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import select

from elephant.adapters.github.adapter import GitHubAdapter
from elephant.domain import ConversationRef, OutboundEnvelope, PrincipalRef, ReplyContext, Surface
from elephant.outbox.service import Outbox
from elephant.permissions import PermissionPolicy, PermissionService
from elephant.storage.schema import outbox


def delivery(clock):
    return OutboundEnvelope(delivery_id="github-delivery", origin_id="github-input", text="**Done**",
        content_format="markdown", expires_at=clock.now() + timedelta(minutes=5),
        target=ConversationRef(deployment_id="d", adapter_instance_id="github", bot_identity_id="robot",
            surface=Surface.GITHUB_ISSUE, remote_conversation_id="1#12"),
        requester=PrincipalRef(adapter_instance_id="github", identity_namespace="github.com", remote_user_id="42"))


def adapter(clock, monkeypatch, transport):
    monkeypatch.setenv("TEST_GITHUB_BOT_TOKEN", "explicit-bot-token")
    config = SimpleNamespace(kind="github", enabled=True, instance_id="github", bot_id="robot",
        host="github.com", repositories={"1": "owner/repo"}, sender_ids=("42",), token_env="TEST_GITHUB_BOT_TOKEN")
    return GitHubAdapter(config, "d", clock, httpx.AsyncClient(transport=httpx.MockTransport(transport)))


async def test_scoped_comment_uses_verified_explicit_bot(clock, monkeypatch):
    calls = []

    def transport(request):
        calls.append(request)
        assert request.headers["Authorization"] == "Bearer explicit-bot-token"
        if request.url.path == "/user":
            return httpx.Response(200, json={"login": "robot", "type": "User"})
        if request.method == "GET":
            return httpx.Response(200, json={"id": 1, "full_name": "owner/repo"})
        assert request.url.path == "/repos/owner/repo/issues/12/comments"
        assert request.content == b'{"body":"**Done**"}'
        return httpx.Response(201, json={"id": 123})

    outgoing = adapter(clock, monkeypatch, transport)
    receipt = await outgoing.send(delivery(clock))
    assert receipt.state == "SENT" and receipt.platform_message_id == "123"
    assert len(calls) == 3
    await outgoing.client.aclose()


@pytest.mark.parametrize("kind", ["issues", "pull"])
async def test_reply_references_original_comment(clock, monkeypatch, kind):
    posts = []

    def transport(request):
        if request.url.path == "/user":
            return httpx.Response(200, json={"login": "robot"})
        if request.method == "GET":
            return httpx.Response(200, json={"id": 1, "full_name": "owner/repo"})
        posts.append(request)
        return httpx.Response(201, json={"id": 124})

    outgoing = adapter(clock, monkeypatch, transport)
    url = f"https://github.com/Owner/Repo/{kind}/12#issuecomment-123"
    envelope = delivery(clock).model_copy(update={"reply_context": ReplyContext(
        platform_message_id="123", permalink=url, quote_text="@robot Review this.\n\nCheck **tests**.")})
    try:
        assert (await outgoing.send(envelope)).state == "SENT"
        import json
        assert json.loads(posts[0].content)["body"] == "> @robot Review this.\n>\n> Check **tests**.\n\n**Done**"
        assert envelope.text == "**Done**"
        forged = envelope.model_copy(update={"reply_context": ReplyContext(
            platform_message_id="123", permalink="https://evil.invalid/")})
        assert (await outgoing.send(forged)).error_code == "INVALID_REPLY_CONTEXT"
        assert len(posts) == 1
    finally:
        await outgoing.client.aclose()


@pytest.mark.parametrize("change", ["disabled", "repository", "sender", "namespace", "policy", "bot", "credential"])
async def test_comment_fails_closed(clock, monkeypatch, change):
    calls = []

    def transport(request):
        calls.append(request)
        return httpx.Response(200, json={"login": "human"})

    outgoing = adapter(clock, monkeypatch, transport)
    envelope = delivery(clock)
    if change == "disabled":
        outgoing.config.enabled = False
    elif change == "repository":
        envelope = envelope.model_copy(update={"target": envelope.target.model_copy(
            update={"remote_conversation_id": "2#12"})})
    elif change in {"sender", "namespace"}:
        field = "remote_user_id" if change == "sender" else "identity_namespace"
        envelope = envelope.model_copy(update={"requester": envelope.requester.model_copy(update={field: "other"})})
    elif change == "policy":
        outgoing.permissions = PermissionService(policy=PermissionPolicy(preset="custom", default_effect="deny"))
    elif change == "credential":
        monkeypatch.delenv("TEST_GITHUB_BOT_TOKEN")
        monkeypatch.setenv("GH_TOKEN", "inherited-human-token")
    receipt = await outgoing.send(envelope)
    assert receipt.state == "FAILED"
    assert not any(request.method == "POST" for request in calls)
    await outgoing.client.aclose()


@pytest.mark.parametrize("response, expected", [(httpx.Response(503), "UNKNOWN"),
    (httpx.Response(201, json={}), "UNKNOWN"), (httpx.Response(429), "RETRYABLE"),
    (httpx.Response(403), "FAILED"), (None, "UNKNOWN")])
async def test_comment_uncertainty_never_blindly_retries(db, clock, monkeypatch, response, expected):
    posts = []

    def transport(request):
        if request.url.path == "/user":
            return httpx.Response(200, json={"login": "robot"})
        if request.method == "GET":
            return httpx.Response(200, json={"id": 1, "full_name": "owner/repo"})
        posts.append(request)
        if response is None:
            raise httpx.ReadTimeout("response lost", request=request)
        return response

    outgoing = adapter(clock, monkeypatch, transport)
    queue = Outbox(db, clock)
    with db.transaction() as connection:
        queue.enqueue(connection, delivery(clock))
    await queue.dispatch_once({"github": outgoing})
    with db.engine.connect() as connection:
        assert connection.scalar(select(outbox.c.state)) == expected
    if expected == "UNKNOWN":
        clock.advance(60)
        await queue.dispatch_once({"github": outgoing})
        assert len(posts) == 1
    await outgoing.client.aclose()


async def test_authorization_rechecked_after_identity_lookup(db, clock, monkeypatch):
    calls = []
    allowed = True

    def transport(request):
        nonlocal allowed
        calls.append(request)
        allowed = False
        return httpx.Response(200, json={"login": "robot"} if request.url.path == "/user"
                              else {"id": 1, "full_name": "owner/repo"})

    outgoing = adapter(clock, monkeypatch, transport)
    queue = Outbox(db, clock)
    with db.transaction() as connection:
        queue.enqueue(connection, delivery(clock))
    await queue.dispatch_once({"github": outgoing}, pre_send=lambda envelope: allowed)
    with db.engine.connect() as connection:
        assert connection.scalar(select(outbox.c.state)) == "FAILED"
    assert len(calls) == 2 and all(request.method == "GET" for request in calls)
    await outgoing.client.aclose()


async def test_repository_name_reuse_cannot_retarget_delivery(clock, monkeypatch):
    calls = []

    def transport(request):
        calls.append(request)
        if request.url.path == "/user":
            return httpx.Response(200, json={"login": "robot"})
        return httpx.Response(200, json={"id": 999, "full_name": "owner/repo"})

    outgoing = adapter(clock, monkeypatch, transport)
    receipt = await outgoing.send(delivery(clock))
    assert receipt.state == "FAILED" and receipt.error_code == "GITHUB_REPOSITORY_MISMATCH"
    assert all(request.method == "GET" for request in calls)
    await outgoing.client.aclose()


def test_identical_results_for_separate_mentions_are_not_superseded(db, clock):
    queue = Outbox(db, clock)
    envelope = delivery(clock)
    with db.transaction() as connection:
        for comment_id in ("123", "124"):
            queue.enqueue_text(connection, target=envelope.target, text="Done", origin_kind="chat",
                origin_id="turn:session:" + comment_id, requester=envelope.requester, purpose="result",
                reply_context=ReplyContext(platform_message_id=comment_id))
    with db.engine.connect() as connection:
        assert list(connection.scalars(select(outbox.c.state))) == ["PENDING", "PENDING"]


def test_optional_permalink_preserves_existing_serialized_reply_context():
    assert "permalink" not in ReplyContext(platform_message_id="123").model_dump()
