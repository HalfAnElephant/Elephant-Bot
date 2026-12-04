"""Authenticated GitHub issue comments normalized into the durable Inbox."""

import hashlib
import hmac
import json
import re
from datetime import datetime

from elephant.credentials_env import credential_env
from elephant.domain import (
    ConversationRef,
    InboundEvent,
    ObservationMode,
    PrincipalRef,
    ReplyContext,
    Surface,
    TextSegment,
    stable_id,
)


def _id(value):
    if type(value) is not int or value <= 0:
        raise ValueError("invalid GitHub numeric identity")
    return str(value)


def is_comment_event(event: dict) -> bool:
    """Recognize persisted webhook input, excluding scheduled copies of its conversation."""
    ref = event.get("conversation") or {}
    principal = event.get("principal") or {}
    repo, _, number = ref.get("remote_conversation_id", "").partition("#")
    message = event.get("platform_message_id", "")
    return (ref.get("surface") == "github_issue" and principal.get("identity_namespace") == "github.com"
            and event.get("event_type") == "message.created" and repo.isdecimal() and number.isdecimal()
            and message.isdecimal() and event.get("event_id") == stable_id("github-issue-comment",
                ref["deployment_id"], ref["adapter_instance_id"], repo, message))


def accept_comment(config, deployment_id, incoming, clock, body, headers):
    secret = credential_env(config.webhook_secret_env, "")
    signature = headers.get("x-hub-signature-256", "")
    expected = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    if (not secret or not re.fullmatch(r"sha256=[0-9a-f]{64}", signature)
            or not hmac.compare_digest(signature, expected)):
        raise PermissionError("invalid GitHub webhook signature")
    if headers.get("x-github-event") != "issue_comment":
        return {"accepted": False, "reason": "ignored_event"}
    payload = json.loads(body)
    if not isinstance(payload, dict):
        raise TypeError("invalid GitHub payload")
    if payload.get("action") != "created":
        return {"accepted": False, "reason": "ignored_action"}
    repository, sender = payload["repository"], payload["sender"]
    repository_id, sender_id = _id(repository["id"]), _id(sender["id"])
    name = repository["full_name"]
    if (repository_id not in config.repositories or not isinstance(name, str)
            or config.repositories[repository_id].casefold() != name.casefold()
            or sender_id not in config.sender_ids):
        return {"accepted": False, "reason": "not_allowed"}
    if (config.installation_id is not None
            and _id(payload.get("installation", {}).get("id")) != str(config.installation_id)):
        return {"accepted": False, "reason": "not_allowed"}
    issue, comment = payload["issue"], payload["comment"]
    if (sender.get("type") != "User" or comment["user"].get("type") != "User"
            or str(sender.get("login", "")).casefold() == config.bot_id.casefold()):
        return {"accepted": False, "reason": "ignored_bot"}
    if _id(comment["user"]["id"]) != sender_id:
        raise ValueError("GitHub comment sender mismatch")
    text = comment["body"]
    if not isinstance(text, str):
        raise TypeError("invalid GitHub comment body")
    match = re.match(r"^ {0,3}@" + re.escape(config.bot_id) + r"(?:\s+([\s\S]*))?$", text.lstrip("\r\n"), re.IGNORECASE)
    if not match:
        return {"accepted": False, "reason": "not_addressed"}
    number, comment_id = _id(issue["number"]), _id(comment["id"])
    thread_kind = "pull" if "pull_request" in issue else "issues"
    permalink = f"https://{config.host}/{name}/{thread_kind}/{number}#issuecomment-{comment_id}"
    if comment.get("html_url") != permalink:
        raise ValueError("invalid GitHub comment permalink")
    stamp = datetime.fromisoformat(comment["created_at"])
    ref = ConversationRef(deployment_id=deployment_id, adapter_instance_id=config.instance_id,
                          bot_identity_id=config.bot_id, surface=Surface.GITHUB_ISSUE,
                          remote_conversation_id=f"{repository_id}#{number}")
    event_id = stable_id("github-issue-comment", deployment_id, config.instance_id, repository_id, comment_id)
    quote_text = text.strip()
    if len(quote_text) > 4000:
        quote_text = quote_text[:4000].rstrip() + "…"
    event = InboundEvent(event_id=event_id, platform_event_id=comment_id, event_type="message.created",
        conversation=ref, principal=PrincipalRef(adapter_instance_id=config.instance_id,
            identity_namespace=config.host, remote_user_id=sender_id),
        platform_message_id=comment_id, occurred_at=stamp, received_at=clock.now(),
        segments=(TextSegment(text=(match[1] or "").strip() + "\n\n" + permalink),), mentions_bot=True,
        observation_mode=ObservationMode.MENTIONS_ONLY,
        reply_context=ReplyContext(platform_message_id=comment_id, permalink=permalink, quote_text=quote_text),
        trace_id=event_id)
    event, accepted = incoming.accept(event)
    return {"accepted": accepted, "event_id": event.event_id}
