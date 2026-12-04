"""Scheduled work reports only decisions and settled results to the user."""
import json

import pytest
from sqlalchemy import select, update
from test_agent_runtime import leader_complete, root_goal
from test_agent_runtime import runtime as runtime  # noqa: PLC0414

from elephant.storage.agent_schema import leader_inbox
from elephant.storage.schema import outbox
from elephant.storage.task_schema import notifications, tasks


def scheduled_root(runtime):
    root = root_goal(runtime)
    with runtime.db.transaction() as conn:
        context = json.loads(conn.scalar(select(tasks.c.context_json).where(tasks.c.id == root["task_id"])))
        context["schedule_fire_id"] = "timer-fire"
        conn.execute(update(tasks).where(tasks.c.id == root["task_id"]).values(context_json=json.dumps(context)))
    return root


@pytest.mark.parametrize("purpose", ["progress", "attention"])
async def test_scheduled_progress_is_internal_but_final_is_delivered(runtime, purpose):
    root = scheduled_root(runtime)
    worker = runtime.service.claim("worker")
    identity = (worker["run_id"], worker["fencing_token"], "worker")
    runtime.service.observation(*identity, {"id": "proof", "data": {"checked": 1},
        "sha256": "a" * 64, "retrieved_at": runtime.clock.now().isoformat()})
    runtime.service.task_operation(*identity, {"operation": "tasks.report_progress", "call_id": "progress",
        "arguments": {"phase": "repair", "public_text": "正在自动修复", "evidence_refs": ["proof"]}})
    if purpose == "attention":
        with runtime.db.transaction() as conn:
            conn.execute(update(leader_inbox).values(resume_reason="needs_attention"))
    runtime.clock.advance(4)
    leader = runtime.sessions.claim("leader")
    assert leader["purpose"] == purpose
    notified = await runtime.leader.invoke("notify", (leader["run_id"], leader["fencing_token"], "leader"),
        {"text": "正在自动修复", "importance": "important"})
    assert not notified["accepted"]
    leader_complete(runtime, leader, "正在自动修复")
    with runtime.db.engine.connect() as conn:
        assert not conn.execute(select(outbox)).first()
        assert not conn.execute(select(notifications)).first()
    receipt = {"kind": "turn_finished", "session_id": worker["context"]["session_id"],
        "run_id": worker["run_id"], "session_revision": "leaf",
        "input_ids": worker["context"]["source_input_ids"], "inflight": 0, "tools_paired": True}
    runtime.service.submit(*identity, {"status": "completed", "summary": "已完成修复"}, receipt=receipt)
    finalizer = runtime.sessions.claim("leader")
    assert finalizer["purpose"] == "finalize"
    notified = await runtime.leader.invoke("notify", (finalizer["run_id"], finalizer["fencing_token"], "leader"),
        {"text": "正在核验修复结果", "importance": "important"})
    assert not notified["accepted"]
    leader_complete(runtime, finalizer, "修复已核验完成")
    with runtime.db.engine.connect() as conn:
        assert conn.scalar(select(tasks.c.state).where(tasks.c.id == root["task_id"])) == "SUCCEEDED"
        assert conn.execute(select(notifications.c.purpose)).scalars().all() == ["result"]
        assert len(conn.execute(select(outbox)).all()) == 1


def test_scheduled_user_question_is_still_delivered(runtime):
    scheduled_root(runtime)
    worker = runtime.service.claim("worker")
    runtime.service.ask(worker["run_id"], worker["fencing_token"], "worker",
        {"question_id": "confirm", "text": "是否批准修复？", "checkpoint": "等待批准"})
    leader = runtime.sessions.claim("leader")
    assert leader["purpose"] == "question"
    leader_complete(runtime, leader, "是否批准修复？")
    with runtime.db.engine.connect() as conn:
        assert conn.execute(select(notifications.c.purpose)).scalars().all() == ["question"]
        assert len(conn.execute(select(outbox)).all()) == 1
