"""Task tree rules on the existing task/attempt/operation repositories."""
import json
from uuid import uuid4

from sqlalchemy import and_, func, insert, or_, select, update

from elephant.domain import InboundEvent, stable_id
from elephant.domain.agents import ChildSpec, GoalSpec, ProgressSpec, WaitSpec
from elephant.domain.execution import ExecutionPlan, TaskGoal
from elephant.harness.artifacts import artifact_path
from elephant.storage.action_schema import operations
from elephant.storage.agent_schema import agent_events, leader_events, leader_inbox
from elephant.storage.job_schema import jobs
from elephant.storage.schema import outbox
from elephant.storage.task_schema import inputs, notifications, observations, runs, tasks, waits

TERMINAL = frozenset({"SUCCEEDED", "PARTIAL", "BLOCKED", "FAILED", "CANCELLED", "EXPIRED"})
UNSETTLED = frozenset({"PREPARED", "DISPATCHED", "UNKNOWN", "PARTIAL", "RECONCILIATION"})


class TaskGraph:
    def __init__(self, service, settings):
        self.service, self.db, self.clock, self.settings = service, service.db, service.clock, settings

    @staticmethod
    def incomplete_work(descendants):
        work = {child["id"]: child for child in descendants if child["kind"] == "work"}
        reworked = set()
        for child in work.values():
            if child["state"] == "SUCCEEDED":
                previous = child["rework_of_task_id"]
                while previous in work and previous not in reworked:
                    reworked.add(previous)
                    previous = work[previous]["rework_of_task_id"]
        return [child for task_id, child in work.items()
                if task_id not in reworked and child["state"] != "SUCCEEDED"]

    def event(self, conn, task, kind, payload, *, attempt_id=None, event_id=None, wake=False):
        event_id = event_id or str(uuid4())
        previous = conn.execute(select(agent_events).where(agent_events.c.id == event_id)).mappings().first()
        if previous:
            if (previous["task_id"] != task["id"] or previous["kind"] != kind
                    or previous["attempt_id"] != attempt_id or json.loads(previous["payload_json"]) != payload):
                raise ValueError("conflicting task event replay")
            return event_id
        seq = (conn.execute(select(func.max(agent_events.c.seq)).where(
            agent_events.c.task_id == task["id"])).scalar_one() or 0) + 1
        now = self.clock.now().isoformat()
        conn.execute(insert(agent_events).values(id=event_id, task_id=task["id"], attempt_id=attempt_id,
            seq=seq, generation=task["fencing"], kind=kind, source_revision=task["goal_revision"],
            payload_json=json.dumps(payload, ensure_ascii=False), created_at=now))
        if kind == "finished" and task["kind"] == "goal":
            self.service.outbox.retire_chat_for_finished_task(conn, InboundEvent.model_validate_json(task["event_json"]))
        if wake:
            root = self.root(conn, task)
            if (task["id"] == root["id"] or task["parent_task_id"] == root["id"]
                    or kind in {"needs_attention", "needs_input"}) and root["state"] not in TERMINAL | {"CANCEL_REQUESTED"}:
                source_id = stable_id(root["id"], event_id)
                conn.execute(insert(leader_inbox).values(id=source_id,
                    target_session_id=root["coordinator_session_id"], root_task_id=root["id"],
                    event_id=event_id, resume_reason=kind, source_revision=root["goal_revision"], created_at=now))
                if root["origin_dialogue_id"]:
                    conn.execute(insert(leader_events).values(
                        dialogue_id=root["origin_dialogue_id"], source_kind="worker", source_id=source_id))
        return event_id

    def root(self, conn, task):
        return conn.execute(select(tasks).where(tasks.c.id == (task["root_task_id"] or task["id"]))).mappings().one()

    def dispatch_receipt(self, conn, owner_id, dispatch_key):
        task = conn.execute(select(tasks).where(tasks.c.owner_id == owner_id,
            tasks.c.dispatch_key == dispatch_key)).mappings().first()
        if task:
            return task, json.loads(task["context_json"]).get("dispatch_spec")
        receipt = conn.execute(select(agent_events).where(
            agent_events.c.id == stable_id("dispatch-reuse", owner_id, dispatch_key),
            agent_events.c.kind == "dispatch_reused")).mappings().first()
        if not receipt:
            return None, None
        task = conn.execute(select(tasks).where(tasks.c.id == receipt["task_id"],
            tasks.c.owner_id == owner_id)).mappings().one()
        return task, json.loads(receipt["payload_json"])["dispatch_spec"]

    @staticmethod
    def _request_context(context):
        return {
            **{key: context.get(key) for key in ("scope", "principal", "preferences", "memory_scope", "memory_epoch", "retrieved_data",
                    "workspace_id", "schedule_fire_id", "synthetic_mail_schedule_id", "mail_receipt_id", "structured_request", "files", "task_sources")},
            "images": [{key: value for key, value in image.items() if key not in {"source", "message_id"}}
                       for image in context.get("images", ())],
            "references": [source for source in context.get("source_manifest", ()) if source.get("kind") != "inbox"],
        }

    @staticmethod
    def _goal_intent(intent):
        intent = GoalSpec.model_validate(intent).model_dump(mode="json")
        return {**intent, "children": [{key: value for key, value in child.items() if key != "delegation_key"}
                                      for child in intent["children"]]}

    def submit(self, conn, dialogue, event, access, spec, dispatch_key, binding, context, *, viewer=None):
        def receipt(task, *, created=False):
            if viewer is None:
                return self.status(conn, task)
            if not created and not self.may_read(task["id"], access, viewer):
                raise PermissionError("task unavailable")
            # The HTTP endpoint projects details only after the task and its source commit.
            return {"public_id": task["public_id"]}

        spec = GoalSpec.model_validate_json(json.dumps(spec))
        for path in spec.requested_outputs:
            artifact_path(path)
        self.service.permissions.require(access, "task.create", "conversation:" + access.conversation.key)
        old, previous_intent = self.dispatch_receipt(conn, dialogue["owner_id"], dispatch_key)
        intent = spec.model_dump(mode="json")
        if old:
            if GoalSpec.model_validate(previous_intent).model_dump(mode="json") != intent:
                raise ValueError("dispatch key reused for another goal")
            status = receipt(old)
            return {**status, "reused": True} if old["dispatch_key"] != dispatch_key else status
        candidates = conn.execute(select(tasks).where(tasks.c.owner_id == dialogue["owner_id"],
            tasks.c.kind == "goal", tasks.c.origin_dialogue_id == dialogue["id"],
            tasks.c.conversation == event.conversation.key, tasks.c.requester == event.principal.key,
            tasks.c.state.not_in(TERMINAL | {"CANCEL_REQUESTED", "NEEDS_RECONCILIATION"}),
            tasks.c.goal_revision == 0).order_by(tasks.c.created_at, tasks.c.id)).mappings()
        for candidate in candidates:
            previous_context = json.loads(candidate["context_json"])
            previous_spec = previous_context.get("dispatch_spec")
            original = InboundEvent.model_validate_json(candidate["event_json"])
            same_source = (event.event_id != original.event_id and bool(event.text.strip())
                           and original.text == event.text and original.segments == event.segments)
            same_goal = (original.text == event.text and previous_spec
                         and self._goal_intent(previous_spec) == self._goal_intent(intent))
            if (not (same_source or same_goal) or original.reply_to != event.reply_to
                    or tuple(segment for segment in original.segments if segment.type != "text")
                        != tuple(segment for segment in event.segments if segment.type != "text")
                    or json.loads(candidate["binding_json"]) != binding
                    or self._request_context(previous_context) != self._request_context(context)):
                continue
            validator = self.service.context_validator
            if validator and not validator(access, previous_context):
                continue
            self.service.permissions.require(access, "task.read", "task:" + candidate["id"])
            self.event(conn, candidate, "dispatch_reused", {"dispatch_spec": intent},
                event_id=stable_id("dispatch-reuse", dialogue["owner_id"], dispatch_key))
            return {**receipt(candidate), "reused": True}
        root_id = str(uuid4())
        plan = ExecutionPlan(initial_delivery="DETACHED", foreground_wait_ms=0,
                             budget=self.settings.execution.budget,
                             environment=context.get("environment", self.settings.execution.leader_environment))
        task_context = {key: value for key, value in context.items()
                        if key in {"images", "limits", "timezone", "model_context_window", "source_manifest", "task_sources",
                            "scope", "principal", "preferences", "memory_scope", "memory_epoch",
                            "memory_status", "retrieved_data", "files", "workspace_id", "schedule_fire_id", "synthetic_mail_schedule_id", "mail_receipt_id", "structured_request", "schedule_silent"}}
        task_context.update(dispatch_spec=intent, owner_id=dialogue["owner_id"], role="worker")
        root = self.service.new_task(root_id, event, access,
            TaskGoal(text=spec.goal, requested_actions=spec.requested_actions,
                success_checks=spec.success_checks, requested_outputs=spec.requested_outputs),
            plan, context=task_context)
        root.update(source="dispatch:" + dispatch_key, kind="goal", root_task_id=root_id,
            owner_id=dialogue["owner_id"], origin_dialogue_id=dialogue["id"],
            coordinator_session_id=dialogue["session_id"], goal_revision=0,
            state="WAITING_CHILDREN", dispatch_key=dispatch_key, binding_json=json.dumps(binding))
        conn.execute(insert(tasks).values(**root))
        root = conn.execute(select(tasks).where(tasks.c.id == root_id)).mappings().one()
        for child in spec.children:
            self.spawn(conn, root, child, access)
        self.event(conn, root, "accepted", {"public_summary": "已接受，等待 Worker 执行"})
        self.service.wakeup.set()
        return receipt(root, created=True)

    def spawn(self, conn, parent, spec, access):
        spec = spec if isinstance(spec, ChildSpec) else ChildSpec.model_validate_json(json.dumps(spec))
        for path in spec.requested_outputs:
            artifact_path(path)
        root = self.root(conn, parent)
        root_context = json.loads(root["context_json"])
        if root_context.get("memory_replan_pending"):
            raise PermissionError("memory replan awaits verified execution stop")
        if parent["kind"] == "goal" and root_context.get("memory_replan") and not spec.rework_of_task_id:
            raise PermissionError("memory replanning requires linked rework")
        if root["state"] in TERMINAL | {"CANCEL_REQUESTED"} or parent["state"] in TERMINAL:
            raise PermissionError("task tree is closed")
        if parent["kind"] == "consult" and spec.mode != "consult":
            raise PermissionError("consult cannot delegate business writes")
        old = conn.execute(select(tasks).where(tasks.c.parent_task_id == parent["id"],
            tasks.c.delegation_key == spec.delegation_key)).mappings().first()
        intent = spec.model_dump(mode="json")
        if old:
            previous_intent = json.loads(old["context_json"]).get("child_spec")
            if ChildSpec.model_validate(previous_intent).model_dump(mode="json") != intent:
                raise ValueError("delegation key reused for another child")
            return {"task_id": old["id"], "public_id": old["public_id"], "state": old["state"],
                    "environment": ExecutionPlan.model_validate_json(old["plan_json"]).environment}
        environment = spec.environment or self.settings.execution.worker_environment
        parent_plan = ExecutionPlan.model_validate_json(parent["plan_json"])
        if parent["kind"] != "goal" and parent_plan.environment == "sandbox" and environment == "host":
            raise PermissionError("sandbox Worker cannot delegate host execution")
        previous = None
        if spec.rework_of_task_id:
            previous = conn.execute(select(tasks).where(tasks.c.id == spec.rework_of_task_id,
                tasks.c.root_task_id == root["id"], tasks.c.state.in_(TERMINAL))).mappings().first()
            if not previous:
                raise PermissionError("rework must reference a settled child in this tree")
        allowed_refs = {root["id"], parent["id"]} | set(conn.execute(select(tasks.c.id).where(
            tasks.c.root_task_id == root["id"])).scalars())
        if set(spec.input_refs) - allowed_refs:
            raise PermissionError("input references outside this task tree")
        event = InboundEvent.model_validate_json(parent["event_json"])
        context = json.loads(root["context_json"])
        context.pop("dispatch_spec", None)
        context.update(child_spec=intent, root_task_id=root["id"], role="worker", environment=environment)
        # Workers receive only the task handoff, never the Leader transcript.
        context["key"] = str(uuid4())
        task_id = str(uuid4())
        plan = ExecutionPlan.model_validate_json(root["plan_json"]).model_copy(update={"environment": environment})
        previous_goal = (json.loads(previous["goal_json"]) if previous and root_context.get("schedule_fire_id")
                         and not root_context.get("memory_replan") else {})
        child = self.service.new_task(task_id, event, access,
            TaskGoal(text=spec.goal, requested_actions=tuple(root_context.get("dispatch_spec", {}).get("requested_actions", ())),
                success_checks=tuple(dict.fromkeys((*previous_goal.get("success_checks", ()), *spec.success_checks))),
                requested_outputs=tuple(dict.fromkeys((*previous_goal.get("requested_outputs", ()), *spec.requested_outputs)))),
            plan, context=context)
        child.update(source="child:" + stable_id(parent["id"], spec.delegation_key), kind=spec.mode,
            owner_id=root["owner_id"], root_task_id=root["id"], parent_task_id=parent["id"],
            origin_dialogue_id=root["origin_dialogue_id"], coordinator_session_id=root["coordinator_session_id"],
            session_id=str(uuid4()), delegation_key=spec.delegation_key,
            rework_of_task_id=spec.rework_of_task_id, goal_revision=root["goal_revision"],
            deadline=root["deadline"], binding_json=root["binding_json"])
        conn.execute(insert(tasks).values(**child))
        self.event(conn, child, "queued", {"public_summary": "已排队"})
        self.service.wakeup.set()
        return {"task_id": task_id, "public_id": child["public_id"], "state": "QUEUED", "environment": environment}

    def input_handoff(self, conn, task):
        context = json.loads(task["context_json"])
        references = list(context.get("child_spec", {}).get("input_refs", ()))
        if task["rework_of_task_id"] and task["rework_of_task_id"] not in references:
            references.append(task["rework_of_task_id"])
        handoff, source_ids, manifest = [], set(), []
        for reference in references:
            source = conn.execute(select(tasks).where(tasks.c.id == reference,
                tasks.c.root_task_id == task["root_task_id"], tasks.c.owner_id == task["owner_id"],
                tasks.c.conversation == task["conversation"], tasks.c.requester == task["requester"])).mappings().one_or_none()
            if source is None:
                raise PermissionError("input reference is no longer in the authorized task tree")
            access = self.service._access_for(task)
            self.service.permissions.require(access, "task.read", "task:" + source["id"])
            snapshot = self.status(conn, source)
            snapshot = {key: snapshot[key] for key in ("task_id", "public_id", "kind", "state", "goal", "goal_revision", "result")}
            source_context = json.loads(source["context_json"])
            validator = self.service.context_validator
            if validator and not validator(access, source_context):
                snapshot.update(goal=None, result=None)
                snapshot["rework_required"] = True
            elif snapshot["goal"] is not None or snapshot["result"] is not None:
                source_ids.update((source["id"], *source_context.get("task_sources", ())))
                manifest.extend(source_context.get("source_manifest", ()))
            handoff.append(snapshot)
        if source_ids:
            for target in (task, self.root(conn, task)):
                target_context = json.loads(target["context_json"])
                self.merge_source_dependencies(target_context, source_ids, manifest)
                conn.execute(update(tasks).where(tasks.c.id == target["id"]).values(
                    context_json=json.dumps(target_context, ensure_ascii=False)))
            from elephant.storage.task_schema import sessions
            session = conn.execute(select(sessions).where(
                sessions.c.id == task["coordinator_session_id"])).mappings().first()
            if session:
                history = json.loads(session["manifest_json"])
                self.merge_source_dependencies(history, source_ids, manifest)
                conn.execute(update(sessions).where(sessions.c.id == session["id"]).values(
                    manifest_json=json.dumps(history, ensure_ascii=False)))
        return handoff

    @staticmethod
    def merge_source_dependencies(context, source_ids, manifest):
        context["task_sources"] = sorted(set(context.get("task_sources", ())) | set(source_ids))
        context["source_manifest"] = list({json.dumps(source, sort_keys=True): source for source in (
            *context.get("source_manifest", ()), *manifest)}.values())

    def merge_snapshot_dependencies(self, context, task, snapshot):
        if snapshot.get("context_revoked") or snapshot.get("goal") is None and snapshot.get("result") is None:
            return False
        source = json.loads(task["context_json"])
        self.merge_source_dependencies(context, (task["id"], *source.get("task_sources", ())),
            source.get("source_manifest", ()))
        return True

    def handoff_valid(self, task):
        validator = self.service.context_validator
        if not validator:
            return True
        context = json.loads(task["context_json"])
        if context.get("task_sources") or context.get("mail_receipt_id"):
            return validator(self.service._access_for(task), context)
        manifest = context.get("source_manifest")
        if not manifest:
            return True
        scoped = (inputs.c.task_id.in_(select(tasks.c.id).where(tasks.c.root_task_id == task["id"]))
                  if task["kind"] == "goal" else inputs.c.task_id == task["id"])
        with self.db.engine.connect() as conn:
            sources = {event_id or source_id.removesuffix(":" + task_id) for event_id, source_id, task_id in
                       conn.execute(select(inputs.c.source_event_id, inputs.c.source_id, inputs.c.task_id).where(scoped))}
        task_input_manifest = [source for source in manifest if source.get("id") in sources
                               or source.get("selects_input_event") in sources]
        return not task_input_manifest or validator(self.service._access_for(task),
            {**context, "source_manifest": task_input_manifest})

    def _projection_context(self, conn, task, access):
        root = self.root(conn, task)
        context = json.loads(root["context_json"])
        replanning = bool(context.get("memory_replan_pending") or context.get("memory_replan"))
        validator = self.service.context_validator if access is not None else None
        revoked_handoff = (not self.handoff_valid(root) or not self.handoff_valid(task)
            or bool(validator and (not validator(access, context)
                or not validator(access, json.loads(task["context_json"])))))
        stale_task = bool(revoked_handoff or context.get("memory_replan_pending") or replanning and
            json.loads(task["context_json"]).get("memory_epoch") != context.get("memory_epoch"))
        return root, context, replanning, revoked_handoff, stale_task

    def event_scope_revision(self, conn, task, access):
        root, _, _, _, stale = self._projection_context(conn, task, access)
        return None if stale else root["goal_revision"]

    def may_read(self, task_id, *subjects):
        return all(self.service.permissions.check(subject, "task.read", "task:" + task_id).allowed
                   for subject in subjects if subject is not None)

    def status(self, conn, task, *, access=None, viewer=None, source_tasks=None):
        root, context, replanning, revoked_handoff, stale_task = self._projection_context(conn, task, access)
        validator = self.service.context_validator if access is not None else None

        def may_read(task_id):
            return self.may_read(task_id, access, viewer)

        children = conn.execute(select(tasks.c.id, tasks.c.public_id, tasks.c.kind, tasks.c.state,
            tasks.c.goal, tasks.c.result_json, tasks.c.context_json, tasks.c.plan_json).where(tasks.c.parent_task_id == task["id"])
            .order_by(tasks.c.created_at, tasks.c.id)).mappings().all()
        child_status = []
        for row in children:
            if not may_read(row["id"]):
                continue
            old_context = json.loads(row["context_json"])
            environment = ExecutionPlan.model_validate_json(row["plan_json"]).environment
            stale = (revoked_handoff or bool(validator and not validator(access, old_context))
                or replanning and (context.get("memory_replan_pending") or
                    old_context.get("memory_epoch") != context.get("memory_epoch")))
            if stale:
                operation_ids = list(conn.execute(select(operations.c.id).where(operations.c.task_id == row["id"])).scalars())
                child_status.append({key: row[key] for key in ("id", "public_id", "kind", "state")} | {
                    "rework_required": True, "operation_ids": operation_ids, "environment": environment})
            else:
                child_status.append({key: row[key] for key in ("id", "public_id", "kind", "state", "goal")} | {
                    "environment": environment, "result_json": row["result_json"],
                    "result": json.loads(row["result_json"]) if row["result_json"] else None})
        last = conn.execute(select(agent_events.c.kind, agent_events.c.payload_json, agent_events.c.created_at)
            .where(agent_events.c.task_id == task["id"]).order_by(agent_events.c.seq.desc()).limit(1)).mappings().first()
        result_deliveries = conn.execute(select(notifications.c.id, notifications.c.state, outbox.c.state).outerjoin(outbox,
            and_(outbox.c.origin_kind == "task", outbox.c.origin_id == notifications.c.id)).where(
                notifications.c.task_id == task["id"], notifications.c.purpose == "result")
            .order_by(notifications.c.sequence, outbox.c.part_no)).all()
        delivery = list({notice_id: state for notice_id, state, _ in result_deliveries}.values())
        notices = []
        if not stale_task and task["goal_revision"] == root["goal_revision"]:
            notices = [dict(row) for row in conn.execute(select(
                notifications.c.id, notifications.c.sequence, notifications.c.purpose,
                notifications.c.importance, func.substr(notifications.c.body, 1, 10000).label("body"),
                notifications.c.created_at, notifications.c.state)
                .outerjoin(runs, runs.c.id == notifications.c.run_id).where(
                    notifications.c.task_id == task["id"], notifications.c.state.not_in(["CANCELLED", "SUPERSEDED"]),
                    or_(notifications.c.run_id.is_(None), runs.c.basis_goal_revision == root["goal_revision"]))
                .order_by(notifications.c.sequence.desc()).limit(20)).mappings()]
            notices.reverse()
        from .progress import task_progress
        projection = task_progress(self, conn, task, root, access=access, may_read=may_read, stale=stale_task,
                                   delivery_states=delivery, source_tasks=source_tasks)
        projection["delivery"]["outbox_states"] = [state for _, _, state in result_deliveries if state is not None]
        return {"task_id": task["id"], "public_id": task["public_id"], "kind": task["kind"],
            "environment": ExecutionPlan.model_validate_json(task["plan_json"]).environment,
            "progress": projection,
            "state": task["state"], "goal": None if stale_task else task["goal"],
            "goal_revision": task["goal_revision"], "children": child_status,
            "result": json.loads(task["result_json"]) if task["result_json"] and not stale_task else None,
            "last_progress": dict(last) if last and not replanning and not revoked_handoff else None,
            "notifications": notices, "delivery_states": delivery, **({"context_revoked": True} if revoked_handoff else {})}

    def check_authority(self, conn, task, payload):
        if not task["root_task_id"]:
            return
        root = self.root(conn, task)
        if root["state"] in TERMINAL | {"CANCEL_REQUESTED"}:
            raise PermissionError("root task authority revoked")
        write = payload.get("effect") not in {None, "read"}
        personal = payload.get("action", "").startswith(("skills.", "memory."))
        if task["kind"] == "consult" and write and not personal:
            raise PermissionError("consult is business read-only")
        if write and not personal:
            pending = conn.execute(select(inputs.c.id).where(inputs.c.task_id == task["id"],
                inputs.c.kind.in_(["followup", "answer"]), inputs.c.consumed_at.is_(None))).first()
            if pending or task["goal_revision"] != root["goal_revision"]:
                raise PermissionError("unconsumed revision blocks new writes")
            if payload.get("action") != "workspace.job.cancel" and conn.execute(select(jobs.c.id).where(
                    jobs.c.task_id == task["id"], jobs.c.cancel_requested_at.is_not(None),
                    jobs.c.state.not_in({"EXITED", "FAILED", "CANCELLED"}))).first():
                raise PermissionError("revoked Jobs have not been proven stopped")

    def settled(self, conn, task, run_id, result):
        if task["state"] == "CANCELLED":
            self.settle_cancelled(conn, task, task["stop_reason"], wake=True)
            return
        self.event(conn, task, "child_result", {"result": result}, attempt_id=run_id,
                   event_id="result:" + run_id, wake=True)
        attention = task["state"] in {"FAILED", "BLOCKED", "EXPIRED", "PARTIAL"}
        if attention:
            self.event(conn, task, "needs_attention", {"result": result, "state": task["state"]},
                attempt_id=run_id, event_id="attention:" + run_id, wake=True)
        parent_id = task["parent_task_id"]
        if parent_id:
            parent = conn.execute(select(tasks).where(tasks.c.id == parent_id)).mappings().one()
            if not attention or parent["kind"] == "goal":
                self.wake_parent(conn, parent)

    def wait(self, conn, task, spec, run_id):
        spec = WaitSpec.model_validate_json(json.dumps(spec))
        children = conn.execute(select(tasks).where(tasks.c.parent_task_id == task["id"],
            or_(tasks.c.id.in_(spec.children), tasks.c.public_id.in_(spec.children)))).mappings().all()
        if len(children) != len(set(spec.children)):
            raise PermissionError("wait accepts this task's direct children only")
        condition = {"children": [child["id"] for child in children], "predicate": spec.predicate,
                     "attempt_id": run_id, "yielded": False, "revision": task["continuation_revision"] + 1}
        conn.execute(update(tasks).where(tasks.c.id == task["id"]).values(wait_json=json.dumps(condition),
            continuation_revision=condition["revision"]))
        return {"accepted": True, "waiting": True, "wait_revision": condition["revision"]}

    def yield_children(self, conn, parent):
        condition = json.loads(parent["wait_json"])
        condition["yielded"] = True
        wait_json = json.dumps(condition)
        conn.execute(update(tasks).where(tasks.c.id == parent["id"]).values(
            state="WAITING_CHILDREN", wait_json=wait_json))
        return self.wake_parent(conn, {**dict(parent), "state": "WAITING_CHILDREN", "wait_json": wait_json})

    def wake_parent(self, conn, parent):
        if parent["state"] != "WAITING_CHILDREN" or not parent["wait_json"]:
            return False
        condition = json.loads(parent["wait_json"])
        if not condition["yielded"]:
            return False
        children = conn.execute(select(tasks).where(tasks.c.id.in_(condition["children"]))).mappings().all()
        settled = [child["state"] in TERMINAL for child in children]
        ready = all(settled) if condition["predicate"] == "all" else any(settled)
        if not ready:
            return False
        changed = conn.execute(update(tasks).where(tasks.c.id == parent["id"],
            tasks.c.state == "WAITING_CHILDREN", tasks.c.wait_json == parent["wait_json"]).values(state="QUEUED"))
        if not changed.rowcount:
            return False
        if parent["kind"] != "goal":
            conn.execute(update(inputs).where(inputs.c.task_id == parent["id"],
                inputs.c.question_id.is_(None), inputs.c.consumed_at.is_(None)).values(state="READY"))
        if condition["predicate"] == "any":
            for child in children:
                if child["state"] not in TERMINAL:
                    self.cancel_tree(conn, child)
        self.event(conn, parent, "children_ready", {"wait_revision": condition["revision"]},
            event_id=stable_id(parent["id"], "wait", str(condition["revision"])), wake=parent["kind"] == "goal")
        self.service.wakeup.set()
        return True

    def finalize_ready(self, conn, root, *, allow_pending_inputs=False, allow_running_jobs=False,
                       allow_unsettled_operations=False):
        if json.loads(root["context_json"]).get("memory_replan_pending"):
            return False
        children = conn.execute(select(tasks.c.state).where(tasks.c.root_task_id == root["id"], tasks.c.id != root["id"])).scalars().all()
        active = conn.execute(select(runs.c.id).where(runs.c.slot_reserved == 1, runs.c.task_id.in_(
            select(tasks.c.id).where(tasks.c.root_task_id == root["id"])), runs.c.role == "worker")).first()
        uncertain = conn.execute(select(operations.c.id).where(operations.c.task_id.in_(
            select(tasks.c.id).where(tasks.c.root_task_id == root["id"])), operations.c.state.in_(UNSETTLED))).first()
        pending = conn.execute(select(inputs.c.id).where(inputs.c.task_id == root["id"],
            inputs.c.kind != "notify", inputs.c.consumed_at.is_(None))).first()
        job_query = select(jobs.c.id).where(jobs.c.root_task_id == root["id"],
            jobs.c.state.not_in({"EXITED", "FAILED", "CANCELLED"}))
        if allow_running_jobs:
            job_query = job_query.where(jobs.c.cancel_requested_at.is_not(None))
        stopping = conn.execute(job_query).first()
        return bool(children and all(state in TERMINAL for state in children) and not active
                    and (allow_unsettled_operations or not uncertain)
                    and not stopping and (allow_pending_inputs or not pending))

    def verify_final_result(self, conn, root, result, checks=None):
        if checks is None:
            checks = json.loads(root["goal_json"]).get("success_checks", [])
        tree = select(tasks.c.id).where(tasks.c.root_task_id == root["id"])
        for check in checks:
            if check == "artifact" and result.artifacts:
                continue
            if check == "observation" and result.observation_refs:
                found = set(conn.execute(select(observations.c.id).where(
                    observations.c.task_id.in_(tree), observations.c.id.in_(result.observation_refs))).scalars())
                if found == set(result.observation_refs):
                    continue
            if check == "effect" and result.effect_refs:
                found = set(conn.execute(select(operations.c.id).where(operations.c.task_id.in_(tree),
                    operations.c.id.in_(result.effect_refs), operations.c.state == "VERIFIED")).scalars())
                if found == set(result.effect_refs):
                    continue
            raise ValueError("root success check not verified: " + check)

    def settle_cancelled(self, conn, task, reason, *, wake):
        conn.execute(update(waits).where(waits.c.task_id == task["id"],
            waits.c.state.in_(["INTENT", "WAITING"])).values(state="CANCELLED"))
        notify_parent = wake and bool(task["parent_task_id"])
        self.event(conn, task, "cancelled", {"reason": reason},
            event_id=stable_id(task["id"], "cancelled"), wake=notify_parent)
        if notify_parent:
            parent = conn.execute(select(tasks).where(tasks.c.id == task["parent_task_id"])).mappings().one()
            self.wake_parent(conn, parent)

    def cancel_tree(self, conn, task, reason="user_cancel"):
        ids, frontier = {task["id"]}, {task["id"]}
        while frontier:
            frontier = set(conn.execute(select(tasks.c.id).where(tasks.c.parent_task_id.in_(frontier))).scalars()) - ids
            ids |= frontier
        rows = {row["id"]: row for row in conn.execute(select(tasks).where(tasks.c.id.in_(ids))).mappings()}
        active = set(conn.execute(select(runs.c.task_id).where(runs.c.task_id.in_(ids), runs.c.slot_reserved == 1)).scalars())
        for task_id in tuple(active):
            parent_id = rows[task_id]["parent_task_id"]
            while parent_id in rows and parent_id not in active:
                active.add(parent_id)
                parent_id = rows[parent_id]["parent_task_id"]
        cancelled = []
        for row in rows.values():
            if row["state"] in TERMINAL:
                continue
            jobs_quiescent = getattr(self.service, "job_tree_quiescent", lambda _task: True)(row)
            state = "CANCEL_REQUESTED" if row["id"] in active or not jobs_quiescent else "CANCELLED"
            conn.execute(update(tasks).where(tasks.c.id == row["id"]).values(state=state, stop_reason=reason))
            if state == "CANCELLED":
                cancelled.append(row)
        for row in cancelled:
            self.settle_cancelled(conn, row, reason, wake=row["id"] == task["id"])
        conn.execute(update(leader_inbox).where(leader_inbox.c.root_task_id.in_(ids),
            leader_inbox.c.handled_at.is_(None)).values(handled_at=self.clock.now().isoformat(), output_ref="SUPERSEDED"))
        self.service.wakeup.set()

    def progress(self, conn, task, run_id, payload, call_id):
        from .progress import milestone_spec, registered_artifacts
        spec = ProgressSpec.model_validate_json(json.dumps(payload))
        root = self.root(conn, task)
        if task["goal_revision"] != root["goal_revision"] or not self.handoff_valid(task):
            raise PermissionError("progress source is no longer current")
        verified = set(conn.execute(select(observations.c.id).where(observations.c.task_id == task["id"],
            observations.c.id.in_(spec.evidence_refs))).scalars())
        verified |= set(conn.execute(select(operations.c.id).where(operations.c.task_id == task["id"],
            operations.c.id.in_(spec.evidence_refs), operations.c.state == "VERIFIED")).scalars())
        artifacts = registered_artifacts(conn, [task["id"]])
        verified |= {reference for reference in spec.evidence_refs
                     if reference.removeprefix("artifact:") in artifacts}
        if set(spec.evidence_refs) - verified:
            raise PermissionError("milestone references unverified evidence")
        if not verified:
            return {"accepted": False, "reason": "no_verified_evidence"}
        previous = conn.execute(select(agent_events).where(agent_events.c.task_id == task["id"],
            agent_events.c.kind == "milestone", agent_events.c.source_revision == task["goal_revision"])
            .order_by(agent_events.c.seq.desc())).mappings().all()
        phase_events = []
        for event in previous:
            previous_spec = milestone_spec(event["payload_json"])
            if previous_spec is not None and previous_spec.phase == spec.phase:
                phase_events.append(event)
        evidence = {reference.removeprefix("artifact:") for reference in spec.evidence_refs}
        known = {reference.removeprefix("artifact:") for event in phase_events
                 for reference in json.loads(event["payload_json"])["evidence_refs"]}
        if evidence <= known:
            return {"accepted": False, "reason": "coalesced"}
        pending = conn.execute(select(leader_inbox).where(leader_inbox.c.event_id.in_([
            event["id"] for event in phase_events]), leader_inbox.c.handled_at.is_(None),
            leader_inbox.c.claimed_attempt_id.is_(None))).mappings().all()
        if pending:
            pending_ids = {item["event_id"] for item in pending}
            merged = set(spec.evidence_refs)
            for event in phase_events:
                if event["id"] in pending_ids:
                    merged.update(json.loads(event["payload_json"])["evidence_refs"])
            spec = spec.model_copy(update={"evidence_refs": tuple(dict.fromkeys((*spec.evidence_refs, *sorted(merged))))[:20]})
            conn.execute(update(leader_inbox).where(leader_inbox.c.id.in_([item["id"] for item in pending]))
                .values(handled_at=self.clock.now().isoformat(), output_ref="SUPERSEDED"))
        self.event(conn, task, "milestone", spec.model_dump(mode="json"), attempt_id=run_id,
                   event_id=call_id, wake=True)
        return {"accepted": True}
