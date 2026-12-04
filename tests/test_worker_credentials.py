import json
import subprocess
from types import SimpleNamespace

import pytest

from elephant.config import GitHubConfig
from elephant.jobs.worker import configured_github


@pytest.mark.parametrize("host,key", [("github.com", "GH_TOKEN"), ("git.example.com", "GH_ENTERPRISE_TOKEN")])
def test_local_gh_login_precedes_environment(monkeypatch, host, key):
    monkeypatch.setenv("ELEPHANT_GITHUB_TOKEN", "fallback")
    for name in ("GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"):
        monkeypatch.setenv(name, "override")
    monkeypatch.setenv("GH_CONFIG_DIR", "/credential-directory")
    calls = []

    def run(argv, **kwargs):
        calls.append(argv)
        assert kwargs["env"]["GH_CONFIG_DIR"] == "/credential-directory"
        assert all(name not in kwargs["env"] for name in
                   ("GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN"))
        assert kwargs["stderr"] == subprocess.DEVNULL and kwargs["timeout"] == 5
        return SimpleNamespace(returncode=0, stdout="local-login\n")

    monkeypatch.setattr(subprocess, "run", run)
    github = configured_github(SimpleNamespace(github_host=host, gh="/usr/bin/gh"))
    assert github.credentials(SimpleNamespace(host=host)) == {key: "local-login"}
    assert calls == [["/usr/bin/gh", "auth", "token", "--hostname", host]]
    with pytest.raises(PermissionError):
        github.credentials(SimpleNamespace(host="other.example.com"))
    assert len(calls) == 1


@pytest.mark.parametrize("failure", ["missing", "timeout", "failed", "empty"])
@pytest.mark.parametrize("fallback", ["configured-token", ""])
def test_missing_local_login_falls_back(monkeypatch, failure, fallback):
    monkeypatch.setenv("CUSTOM_TOKEN", fallback)

    def run(*args, **kwargs):
        if failure == "missing":
            raise FileNotFoundError()
        if failure == "timeout":
            raise subprocess.TimeoutExpired("gh", 5)
        return SimpleNamespace(returncode=1 if failure == "failed" else 0, stdout="")

    monkeypatch.setattr(subprocess, "run", run)
    github = configured_github(SimpleNamespace(github_token_env="CUSTOM_TOKEN"))
    assert github.credentials(SimpleNamespace(host="github.com")) == ({"GH_TOKEN": fallback} if fallback else {})


@pytest.mark.parametrize("state", ["valid", "missing", "wrong_bot", "disabled", "removed_sender", "no_config"])
async def test_github_origin_never_falls_back_to_local_login(monkeypatch, clock, official_config,
                                                       official_event, incoming, state):
    import httpx

    from elephant.adapters.qq_official.adapter import OfficialAdapter
    from elephant.domain import Surface

    event = OfficialAdapter(official_config, "d", incoming, clock).normalize(official_event)
    event = event.model_copy(update={
        "conversation": event.conversation.model_copy(update={"adapter_instance_id": "github",
            "bot_identity_id": "robot", "surface": Surface.GITHUB_ISSUE, "remote_conversation_id": "1#12"}),
        "principal": event.principal.model_copy(update={"adapter_instance_id": "github",
            "identity_namespace": "github.com", "remote_user_id": "42"})})
    claim = {"event_json": event.model_dump_json(), "role": "worker"}
    config = GitHubConfig(enabled=True, bot_id="robot", repositories={"1": "owner/repo"}, sender_ids=("42",),
                          token_env="DEDICATED_BOT_TOKEN")
    monkeypatch.setenv("ELEPHANT_GITHUB_TOKEN", "human-fallback")
    monkeypatch.setenv("GH_TOKEN", "inherited-human")
    monkeypatch.setenv("DEDICATED_BOT_TOKEN", "" if state == "missing" else "dedicated-token")

    def no_local_login(*args, **kwargs):
        raise AssertionError("GitHub-origin run must never query a local human login")

    monkeypatch.setattr(subprocess, "run", no_local_login)
    identities = []

    async def identity(self, url, **kwargs):
        identities.append(url)
        assert kwargs["headers"]["Authorization"] == "Bearer dedicated-token"
        return httpx.Response(200, json={"login": "human" if state == "wrong_bot" else "robot"},
                              request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx.AsyncClient, "get", identity)
    if state == "disabled":
        config = config.model_copy(update={"enabled": False})
    if state == "removed_sender":
        config = config.model_copy(update={"sender_ids": ("99",)})
    args = SimpleNamespace(github_config=lambda: None if state == "no_config" else config)
    github = configured_github(args, claim=lambda: claim)
    if state == "valid":
        assert await github.credentials(SimpleNamespace(host="github.com")) == {"GH_TOKEN": "dedicated-token"}
        # Claims are rebound for warm leader/worker sessions; authorization remains live.
        claim["event_json"] = json.dumps({**json.loads(claim["event_json"]), "principal": {
            **event.principal.model_dump(), "remote_user_id": "99"}})
        with pytest.raises(PermissionError):
            result = github.credentials(SimpleNamespace(host="github.com"))
            if hasattr(result, "__await__"):
                await result
        assert len(identities) == 1
    else:
        with pytest.raises(PermissionError):
            result = github.credentials(SimpleNamespace(host="github.com"))
            if hasattr(result, "__await__"):
                await result


async def test_github_and_git_await_credential_authorization(tmp_path):
    from elephant.capabilities.git import GitService
    from elephant.capabilities.github import GitHubCLI

    calls = []

    async def credentials(context):
        calls.append(context.host)
        raise PermissionError("credential scope revoked")

    context = SimpleNamespace(host="github.com", repository="owner/repo")
    with pytest.raises(PermissionError, match="scope revoked"):
        await GitHubCLI("unreachable", credentials=credentials)({"argv": ["repo", "view"]}, context)
    with pytest.raises(PermissionError, match="scope revoked"):
        await GitService(credentials, executable="unreachable")._run([], tmp_path, context, authenticate=True)
    assert calls == ["github.com", "github.com"]
