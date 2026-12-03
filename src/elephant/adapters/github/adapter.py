import re

import httpx

from elephant.credentials_env import credential_env
from elephant.domain import AdapterCapabilities, DeliveryCheck, ObservationMode, SendReceipt, Surface
from elephant.permissions import PermissionService, PermissionSubject


class GitHubAdapter:
    gateway = None

    def __init__(self, config, deployment_id, clock, client=None, *, permissions=None):
        self.config, self.deployment_id, self.clock = config, deployment_id, clock
        self.permissions = permissions or PermissionService()
        self._owns_client = client is None
        self.client = client if client is not None else httpx.AsyncClient(timeout=15, follow_redirects=False)
        self._verified_token = None

    async def start(self):
        pass

    async def stop(self):
        if self._owns_client:
            await self.client.aclose()

    async def capabilities(self, target):
        return AdapterCapabilities(can_reply=True, supports_markdown=True,
            observation_mode=ObservationMode.MENTIONS_ONLY,
            delivery_constraints=("configured_repositories_only", "verified_bot_credential"))

    async def validate_delivery(self, envelope):
        target, config = envelope.target, self.config
        if (not config.enabled or target.deployment_id != self.deployment_id
                or target.adapter_instance_id != config.instance_id or target.bot_identity_id != config.bot_id):
            return DeliveryCheck(allowed=False, reason="IDENTITY_MISMATCH")
        if target.surface != Surface.GITHUB_ISSUE:
            return DeliveryCheck(allowed=False, reason="UNSUPPORTED_SURFACE")
        match = re.fullmatch(r"([1-9][0-9]*)#([1-9][0-9]*)", target.remote_conversation_id)
        if (not match or match[1] not in config.repositories
                or not envelope.requester or envelope.requester.adapter_instance_id != config.instance_id
                or envelope.requester.identity_namespace != config.host
                or envelope.requester.remote_user_id not in config.sender_ids):
            return DeliveryCheck(allowed=False, reason="TARGET_DENIED")
        if envelope.official_content is not None:
            return DeliveryCheck(allowed=False, reason="INCOMPATIBLE_CONTENT")
        reply = envelope.reply_context
        if reply and (not re.fullmatch(r"[1-9][0-9]*", reply.platform_message_id)
                or reply.permalink is not None and reply.permalink.casefold() not in {
                    f"https://{config.host}/{config.repositories[match[1]]}/{kind}/{match[2]}#issuecomment-{reply.platform_message_id}".casefold()
                    for kind in ("issues", "pull")}):
            return DeliveryCheck(allowed=False, reason="INVALID_REPLY_CONTEXT")
        subject = PermissionSubject.from_refs(target, envelope.requester)
        if (not self.permissions.check(subject, "notification.send", "conversation:" + target.key).allowed
                or not self.permissions.check(subject, "github.issue.comment",
                    f"issue:{config.host}/{config.repositories[match[1]]}#{match[2]}").allowed):
            return DeliveryCheck(allowed=False, reason="TARGET_DENIED")
        return DeliveryCheck(allowed=True, reason="AUTHORIZED_COMMENT")

    async def send(self, envelope, *, authorize=None):
        check = await self.validate_delivery(envelope)
        if not check.allowed:
            return SendReceipt(state="FAILED", error_code=check.reason)
        token = credential_env(self.config.token_env)
        if not token:
            return SendReceipt(state="FAILED", error_code="GITHUB_CREDENTIAL_UNAVAILABLE")
        headers = {"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json",
                   "X-GitHub-Api-Version": "2022-11-28"}
        identity = (token, self.config.bot_id.casefold())
        if identity != self._verified_token:
            try:
                response = await self.client.get("https://api.github.com/user", headers=headers,
                                                 follow_redirects=False)
                if response.status_code in {429, 500, 502, 503, 504}:
                    return SendReceipt(state="RETRYABLE", error_code="GITHUB_IDENTITY_UNAVAILABLE")
                data = response.json() if response.is_success else {}
                if not isinstance(data, dict) or str(data.get("login", "")).casefold() != self.config.bot_id.casefold():
                    return SendReceipt(state="FAILED", error_code="GITHUB_IDENTITY_MISMATCH")
            except (httpx.HTTPError, ValueError):
                return SendReceipt(state="RETRYABLE", error_code="GITHUB_IDENTITY_UNAVAILABLE")
            self._verified_token = identity
        repository_id, number = envelope.target.remote_conversation_id.rsplit("#", 1)
        repository = self.config.repositories[repository_id]
        try:
            response = await self.client.get(f"https://api.github.com/repos/{repository}", headers=headers,
                                             follow_redirects=False)
            if response.status_code == 429 or response.status_code >= 500:
                return SendReceipt(state="RETRYABLE", error_code="GITHUB_REPOSITORY_UNAVAILABLE")
            data = response.json() if response.is_success else {}
            if (not isinstance(data, dict) or str(data.get("id")) != repository_id
                    or str(data.get("full_name", "")).casefold() != repository.casefold()):
                return SendReceipt(state="FAILED", error_code="GITHUB_REPOSITORY_MISMATCH")
        except (httpx.HTTPError, ValueError):
            return SendReceipt(state="RETRYABLE", error_code="GITHUB_REPOSITORY_UNAVAILABLE")
        check = await self.validate_delivery(envelope)
        if not check.allowed:
            return SendReceipt(state="FAILED", error_code=check.reason)
        if authorize is not None:
            try:
                allowed = bool(authorize())
            except Exception:  # noqa: BLE001 - A failed policy refresh must fail closed.
                allowed = False
            if not allowed:
                return SendReceipt(state="FAILED", error_code="AUTHORIZATION_CHANGED")
        try:
            text = envelope.text
            if envelope.reply_context:
                permalink = envelope.reply_context.permalink or (
                    f"https://{self.config.host}/{repository}/issues/{number}"
                    f"#issuecomment-{envelope.reply_context.platform_message_id}")
                text = f"[回复原评论]({permalink})\n\n{text}"
            response = await self.client.post(
                f"https://api.github.com/repos/{repository}/issues/{number}/comments",
                headers=headers, json={"body": text}, follow_redirects=False)
        except httpx.HTTPError:
            # A transport failure can occur after GitHub committed the comment.
            return SendReceipt(state="UNKNOWN", error_code="GITHUB_SEND_UNCERTAIN")
        if response.status_code == 429:
            return SendReceipt(state="RETRYABLE", error_code="GITHUB_RATE_LIMITED")
        if response.status_code >= 500:
            return SendReceipt(state="UNKNOWN", error_code="GITHUB_SEND_UNCERTAIN")
        if response.status_code != 201:
            return SendReceipt(state="FAILED", error_code=f"GITHUB_HTTP_{response.status_code}")
        try:
            message_id = response.json()["id"]
            if not isinstance(message_id, int) or isinstance(message_id, bool) or message_id <= 0:
                raise ValueError("invalid GitHub comment ID")
        except (ValueError, KeyError, TypeError):
            return SendReceipt(state="UNKNOWN", error_code="GITHUB_SEND_UNCERTAIN")
        return SendReceipt(state="SENT", platform_message_id=str(message_id))
