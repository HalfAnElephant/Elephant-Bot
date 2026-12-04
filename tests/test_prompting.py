"""Current Harness prompts carry the public persona across all Leader purposes."""
from unittest.mock import AsyncMock

import httpx
import pytest

from elephant.harness.gateway import RunGateway
from elephant.runtime.prompting import PERSONA, PUBLIC_REPLY, assemble_prompt


@pytest.mark.parametrize("purpose", ["user", "progress", "question", "finalize", "attention"])
async def test_leader_binding_includes_persona_and_public_contract(tmp_path, purpose):
    gateway = RunGateway(tmp_path, "offline", "", "https://model.invalid",
        call=AsyncMock(return_value={"allowed": True}))
    try:
        gateway.bind({"task_id": "task", "run_id": "run", "fencing_token": 1,
            "role": "leader", "purpose": purpose, "goal": "当前请求",
            "permission_snapshot": {"principal": {}}, "context": {"preferences": "请叫我小陈",
                "active_tasks": [{"task_id": "existing", "goal": "整理记录"}]}})
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=gateway.app), base_url="http://test") as client:
            response = await client.post("/binding", json={"binding_id": gateway.binding},
                headers={"Authorization": "Bearer " + gateway.process_token})
        assert response.status_code == 200
        assert response.json()["active_tasks"] == [{"task_id": "existing", "goal": "整理记录"}]
        prompt = response.json()["system_prompt"]
        assert prompt.count(PERSONA) == prompt.count(PUBLIC_REPLY) == 1
        assert "甜美" in prompt and "白米饭" in prompt and "鲸鱼耳朵" in prompt
        assert "请叫我小陈" in prompt and "本轮用途：" + purpose in prompt
        assert "不展示内部任务编号" in prompt and "按需要使用 Markdown" in prompt
        assert "包括天气和 Issue 数量" in prompt and "task_notify" in prompt
        assert "先委派再设计实现" in prompt and "通知时机由你" in prompt
        assert "收到用户请求本身就足以发一句自然的接收确认" in prompt
        assert "接收确认、每条进度通知和最终答复分别构成完整消息" in prompt
        assert "面向用户的任务汇报先说结果" in prompt
        assert "用户要的清单、正文、代码或文件是交付物，按要求完整给出" in prompt
        assert "提交成功后简短说明已接受/排队" not in prompt
        assert "禁止 Markdown" not in PERSONA
    finally:
        gateway.revoke()


@pytest.mark.parametrize("role", ["worker", "skill_review"])
def test_internal_roles_preserve_execution_contract(role):
    prompt = assemble_prompt(role)
    assert PERSONA not in prompt and PUBLIC_REPLY not in prompt
    if role == "worker":
        assert "交给父任务核验，保留必要证据和限制" in prompt
        assert "独立任务的最终答复会用于用户汇报" in prompt


def test_unknown_prompt_role_is_rejected():
    with pytest.raises(ValueError, match="unsupported"):
        assemble_prompt("unknown")


@pytest.mark.parametrize(("source", "role", "purpose", "expected"), [
    ("github", "leader", "user", True), ("github", "worker", "work", True),
    ("github", "leader", "finalize", True), ("github", "leader", "compaction", False),
    ("github", "skill_review", "work", False), ("scheduled-copy", "worker", "work", False),
    ("qq", "leader", "user", False),
])
def test_github_skills_follow_webhook_origin(tmp_path, source, role, purpose, expected):
    import json

    from elephant.domain import stable_id

    surface = "group" if source == "qq" else "github_issue"
    comment_id = "123"
    event_id = stable_id("github-issue-comment", "test", "github", "42", comment_id)
    event = {"event_id": event_id if source != "scheduled-copy" else "scheduled",
             "platform_message_id": comment_id, "event_type": "message.created",
             "principal": {"identity_namespace": "github.com"},
             "conversation": {"surface": surface, "deployment_id": "test", "adapter_instance_id": "github",
                              "remote_conversation_id": "42#1"}}
    gateway = RunGateway(tmp_path, "offline", "", "https://model.invalid", call=AsyncMock())
    claim = {"task_id": "task", "run_id": "run", "fencing_token": 1, "role": role, "purpose": purpose,
             "goal": "review a PR", "context": {}, "permission_snapshot": {"principal": {}}}
    try:
        gateway.bind({**claim, "event_json": json.dumps(event)})
        for skill in ("pr-review", "create-issue"):
            assert (f"name: {skill}" in gateway.system_prompt) == expected
        gateway.revoke()
        gateway.bind(claim)
        assert "name: pr-review" not in gateway.system_prompt
    finally:
        gateway.revoke()
