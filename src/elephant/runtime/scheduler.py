"""One daemon owns admission, Pi processes, event replay and task recovery."""
import asyncio
import base64
import logging
from functools import partial
from pathlib import Path
from sqlite3 import SQLITE_BUSY, SQLITE_LOCKED
from types import SimpleNamespace

import httpx
from sqlalchemy import select, update
from sqlalchemy.exc import OperationalError

from elephant.adapters.deepseek import DeepSeekAPI
from elephant.capabilities.gateway import standard_registry
from elephant.contracts.harness import resolve_harness
from elephant.credentials_env import credential_env
from elephant.harness.pool import SessionPool
from elephant.jobs.protocol import WorkerRequest
from elephant.jobs.waiters import ExternalWaiters
from elephant.jobs.worker import Spool, Worker, configured_github
from elephant.pi_installation import runtime_pi_path
from elephant.providers import ModelCapacity
from elephant.storage.agent_schema import dialogues, focus
from elephant.storage.task_schema import runs, tasks

logger = logging.getLogger(__name__)


class RuntimeClient:
    """Direct-call transport for the existing reliable runner; no Worker HTTP listener."""
    def __init__(self, core, leader):
        self.core, self.service, self.leader = core, core.tasks, leader
        self.last_role = "worker"
        self.expression_tasks = {}

    async def _express_result(self, run_id):
        for render in (self.core.knowledge.express_committed_mutation,
                       getattr(self.leader, "express_scheduled_blocked", None)):
            if render is None:
                continue
            try:
                await render(run_id)
            except Exception:
                logger.exception("Host expression failed for run %s", run_id)

    async def post(self, path, *, json=None, content=None, headers=None, timeout=None):
        request = httpx.Request("POST", "http://runtime.local" + path)
        try:
            if path.endswith("/qq-file-upload"):
                metadata = __import__("json").loads(base64.urlsafe_b64decode(headers["X-QQ-Upload"]))
                body = WorkerRequest.model_validate(metadata)
                from elephant.jobs.rich_delivery import local_file_upload
                identity = (body.run_id, body.fencing_token, body.worker_id)
                with self.service.db.engine.connect() as conn:
                    role = conn.scalar(select(runs.c.role).where(runs.c.id == body.run_id))
                if role in {"leader", "skill_review"}:
                    with self.leader.defer_blocked_operation(identity):
                        result = await local_file_upload(self.service, identity, body.payload, content,
                            leader_scope=partial(self.leader.file_delivery_scope, identity))
                else:
                    result = await local_file_upload(self.service, identity, body.payload, content)
            else:
                body = WorkerRequest.model_validate(json)
                result = await self.invoke(path.rsplit("/", 1)[-1], body)
            if result is None:
                return httpx.Response(200, content=b"null", headers={"content-type": "application/json"}, request=request)
            return httpx.Response(200, json=result, request=request)
        except PermissionError as error:
            if path.endswith("/session-receipt"):
                payload = body.payload or {}
                logger.warning("Session receipt rejected run_id=%s kind=%s inflight=%s tools_paired=%s detail=%s",
                    body.run_id, payload.get("kind"), payload.get("inflight"), payload.get("tools_paired"), error)
            return httpx.Response(409, json={"detail": str(error)}, request=request)
        except OperationalError as error:
            code = getattr(error.orig, "sqlite_errorcode", None)
            # SQLite extended result codes carry the primary code in the low byte.
            if path != "/internal/tasks/renew" or not isinstance(code, int) or code & 0xFF not in {SQLITE_BUSY, SQLITE_LOCKED}:
                raise
            return httpx.Response(503, json={"detail": "lease store busy"}, request=request)
        except (ValueError, LookupError, TypeError) as error:
            return httpx.Response(422, json={"detail": str(error)}, request=request)

    async def invoke(self, operation, body):
        result = await self._invoke(operation, body)
        if body.run_id and operation != "recovery-status":
            if operation == "result":
                await self._disk(self.leader.observe_operation,
                    (body.run_id, body.fencing_token, body.worker_id), operation, body.payload or {}, result)
            else:
                self.leader.observe_operation((body.run_id, body.fencing_token, body.worker_id), operation, body.payload or {}, result)
        return result

    async def _disk(self, function, *args, **kwargs):
        pending = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
        try:
            return await asyncio.shield(pending)
        except asyncio.CancelledError:
            # Cancellation must drain disk work before shutdown can close the database.
            while not pending.done():
                try:
                    await asyncio.shield(pending)
                except asyncio.CancelledError:
                    pass
                except Exception:  # noqa: BLE001 — preserve cancellation after draining the transaction.
                    break
            if not pending.cancelled():
                pending.exception()
            raise

    def _renew(self, identity):
        with self.service.db.engine.connect() as conn:
            role = conn.execute(select(runs.c.role).where(runs.c.id == identity[0])).scalar_one_or_none()
        method = self.leader.renew if role in {"leader", "skill_review"} else self.service.renew
        return method(*identity)

    def _authorize_model(self, identity, payload):
        with self.service.db.engine.connect() as conn:
            role = conn.scalar(select(runs.c.role).where(runs.c.id == identity[0]))
        if role in {"leader", "skill_review"}:
            return self.leader.authorize_call(identity, payload)
        return self.service.authorize(*identity, payload)

    async def _invoke(self, operation, body):
        if operation == "claim":
            self.core.knowledge.recover_mutations()
            self.leader.sessions.publish_worker_deliveries()
            functions = ((self.leader.sessions.claim, self.service.claim) if self.last_role == "worker"
                         else (self.service.claim, self.leader.sessions.claim))
            functions = (*functions, self.leader.claim_review)
            maintenance = getattr(self.leader, "compaction", None)
            if maintenance is not None:
                functions = (*functions, maintenance.claim)
            for claim in functions:
                result = claim(body.worker_id)
                if result:
                    self.last_role = result.get("role", "worker")
                    result["host_epoch"] = self.core.recovery.epoch
                    model_settings = self.core.settings.model
                    if self.last_role == "leader":
                        result["reasoning_effort"] = model_settings.leader_reasoning_effort
                    elif self.last_role == "worker":
                        result["reasoning_effort"] = model_settings.worker_reasoning_effort
                    with self.service.db.transaction() as conn:
                        conn.execute(update(runs).where(runs.c.id == result["run_id"]).values(request_json=__import__("json").dumps(result)))
                    return result
            return None
        if operation == "process-stopped":
            return self.service.process_stopped(body.worker_id, body.payload)
        if operation == "waiters":
            return self.service.external_waiters()
        if operation == "wait-authorize":
            return self.service.authorize_waiter(body.payload)
        if operation == "wait-job-inspect":
            return await self.core.job_runtime.inspect_waiter(body.payload)
        if operation == "wait-observed":
            return self.service.observe_waiter(body.payload)
        identity = (body.run_id, body.fencing_token, body.worker_id)
        if operation == "bind-process":
            body.payload["identity"] = {**body.payload.get("identity", {}), "host_epoch": self.core.recovery.epoch}
        if operation == "memory":
            return await self.core.knowledge.invoke(identity, body.payload)
        if operation == "schedules":
            return await self.leader.invoke(operation, identity, body.payload)
        if operation in {"mail", "jobs"}:
            runtime = self.core.mail if operation == "mail" else self.core.job_runtime
            with self.leader.defer_blocked_operation(identity):
                return await runtime.invoke(identity, body.payload)
        if operation == "renew":
            return await self._disk(self._renew, identity)
        if (operation == "authorize" and (body.payload or {}).get("action") == "model.request"
                and body.payload.get("effect", "read") == "read"):
            return await self._disk(self._authorize_model, identity, body.payload)
        with self.service.db.engine.connect() as conn:
            role = conn.execute(select(runs.c.role).where(runs.c.id == body.run_id)).scalar_one_or_none()
        values = body.model_dump(exclude_none=True)
        for key in ("worker_id", "run_id", "fencing_token", "payload"):
            values.pop(key, None)
        if role in {"leader", "skill_review"} and operation == "result":
            result = await self._disk(self.leader.complete, *identity, values["result"],
                stopped=values.get("stopped", False), quiescent=values.get("quiescent", False),
                process=values.get("process"), receipt=values.get("receipt"))
            if role == "leader" and result.get("state") == "FINISHED" and body.run_id not in self.expression_tasks:
                task = asyncio.create_task(self._express_result(body.run_id))
                self.expression_tasks[body.run_id] = task
                task.add_done_callback(lambda done, key=body.run_id: self.expression_tasks.pop(key, None))
            return result
        if role in {"leader", "skill_review"} and operation == "qq-status":
            from elephant.jobs.rich_delivery import rich_status
            return rich_status(self.service, identity, body.payload,
                leader_scope=partial(self.leader.file_delivery_scope, identity))
        if role in {"leader", "skill_review"}:
            return await self.leader.invoke(operation, identity, body.payload, **values)
        if operation == "result":
            return self.service.submit(*identity, body.result.model_dump(mode="json"), stopped=body.stopped,
                quiescent=body.quiescent, process=body.process, receipt=body.receipt)
        if operation == "event":
            return self.service.append_event(*identity, body.event_id, body.seq, body.payload)
        if operation == "ledger":
            return await self.service.ledger(*identity, body.payload)
        if operation == "skills":
            from elephant.skills import skill_operation
            return await asyncio.to_thread(skill_operation, self.service, identity, body.payload)
        if operation in {"qq-send", "qq-status", "qq-buttons", "qq-file-send"}:
            from elephant.jobs.rich_delivery import local_file_send, rich_buttons, rich_send, rich_status
            function = {"qq-send": rich_send, "qq-status": rich_status, "qq-buttons": rich_buttons,
                        "qq-file-send": local_file_send}[operation]
            result = function(self.service, identity, body.payload)
            return await result if hasattr(result, "__await__") else result
        methods = {"session-receipt": "session_receipt", "validate-result-refs": "validate_result_refs",
            "tasks": "task_operation", "inputs": "take_inputs",
            "input-ack": "acknowledge_input", "extend-budget": "extend_budget", "bind-process": "bind_process",
            "reserve-budget": "reserve_budget", "usage": "record_usage", "recovery-status": "recovery_status"}
        method = getattr(self.service, methods.get(operation, operation.replace("-", "_")))
        if operation in {"control", "renew", "inputs", "stopped", "uncertain", "recovery-status"}:
            return method(*identity) if operation != "inputs" else self.service.take_inputs(*identity)
        return method(*identity, body.payload)


class Scheduler:
    def __init__(self, core, leader):
        self.core, self.leader, self.settings = core, leader, core.settings
        data = Path(core.db.path).resolve().parent
        self.client = RuntimeClient(core, leader)
        model_limit = self.settings.orchestration.model_request_limit
        self.capacity = ModelCapacity(total=model_limit, reserved=int(model_limit > 1))
        self.client.maintenance_capacity = self.capacity
        self.leader.maintenance_capacity = self.capacity
        from elephant.adapters.execution.world import LocalExecution
        self.execution = getattr(core, "execution", None) or LocalExecution()
        core.job_runtime = self.execution.create_job_runtime(core, data)
        self.job_maintenance = None
        self.jobs_recovered = False
        self.next_job_maintenance = 0.0
        self.args = SimpleNamespace(pi=runtime_pi_path(self.settings.orchestration.pi_executable),
            workspace=str(data / "pi"), archive=str(data / "artifacts"), spool=str(data / "spool"),
            worker_id="daemon", github_host=self.settings.orchestration.github_host,
            gh="gh", github_token_env="ELEPHANT_GITHUB_TOKEN", workspace_binding=[],
            github_config=lambda: core.settings.github)

        def github_claim(context):
            with core.db.engine.connect() as conn:
                event = conn.scalar(select(tasks.c.event_json).where(tasks.c.id == context.task_id))
            if event is None:
                raise PermissionError("external waiter source task is unavailable")
            return {"event_json": event}

        self.args.github_claim = github_claim

        async def media_headers(claim, attachment):
            from elephant.adapters.qq_official.media_download import inbound_media_headers
            return await inbound_media_headers(core, claim, attachment)

        def factory(claim, process_id, session_id):
            binding = claim.get("binding") or leader.sessions.binding()
            adapter = resolve_harness(core, binding)
            if binding.get("execution_world", "local") != self.execution.world_id:
                raise ValueError("persisted task requires an unavailable execution world")
            args = SimpleNamespace(**{**vars(self.args), "model": binding.get("model"),
                "model_endpoint": binding.get("endpoint"), "model_key_env": binding.get("credential_env", "ELEPHANT_MODEL_KEY"),
                "model_context_window": binding.get("context_window", 32768),
                "workspace_binding": [key + "=" + value for key, value in binding.get("workspace_bindings", {}).items()],
                "execution": self.execution, "media_headers": media_headers})
            if not args.model or not args.model_endpoint:
                raise ValueError("persisted session has no configured model binding")
            runner = adapter.create(args, claim, self.client, process_id, session_id, self.capacity)
            runner.archive = Path(args.archive)
            return runner

        def focused(session_id):
            with core.db.engine.connect() as conn:
                return conn.execute(select(focus.c.key).join(dialogues, dialogues.c.id == focus.c.dialogue_id)
                    .where(dialogues.c.session_id == session_id, dialogues.c.state == "ACTIVE").limit(1)).first() is not None

        self.pool = SessionPool(factory, focused=focused,
            max_idle=self.settings.execution.warm_idle_max if self.settings.execution.warm_max else 0,
            ttl=self.settings.execution.warm_ttl_seconds)
        self.worker = Worker(self.client, "daemon", Spool(self.args.spool), factory, pool=self.pool)
        async def waiter_call(operation, payload):
            return await self.worker.call(operation, payload=payload)
        deepseek = DeepSeekAPI.from_model(self.settings.model.endpoint,
            credential_env(self.settings.model.api_key_env, ""))
        self.waiters = ExternalWaiters(waiter_call, standard_registry(github=configured_github(self.args),
                                                                    execution=self.execution, deepseek=deepseek))
        self.active = set()

    async def step(self):
        loop = asyncio.get_running_loop()
        if self.job_maintenance is not None and self.job_maintenance.done():
            self.job_maintenance.result()
            self.job_maintenance = None
            self.jobs_recovered = True
            self.next_job_maintenance = loop.time() + 1
        if self.job_maintenance is None and loop.time() >= self.next_job_maintenance:
            self.job_maintenance = asyncio.create_task(self.core.job_runtime.maintain())
        if not self.jobs_recovered:
            return False
        completed = False
        failure = None
        for task in list(self.active):
            if task.done():
                self.active.remove(task)
                # A failed runner leaves its persisted spool for the next bounded replay.
                try:
                    task.result()
                except asyncio.CancelledError:
                    failure = failure or RuntimeError("Worker cycle was cancelled unexpectedly")
                except Exception as error:  # noqa: BLE001 — drain the completed batch, then re-raise its failure.
                    failure = failure or error
                else:
                    completed = True
        if failure is not None:
            raise failure
        async with self.worker.replay_lock:
            await self.worker.replay()
        while claim := await self.worker.call("claim", protocol_version=2, wait_ms=0):
            self.active.add(asyncio.create_task(self.worker.once(claim)))
            await asyncio.sleep(0)
        await self.pool.sweep()
        # A decoded empty claim confirms idle health without starting a Worker cycle.
        return completed or not self.active

    async def close(self):
        self.worker.begin_shutdown()
        expressions = tuple(getattr(getattr(self, "client", None), "expression_tasks", {}).values())
        for task in expressions:
            task.cancel()
        await asyncio.gather(*expressions, return_exceptions=True)
        if self.job_maintenance is not None:
            self.job_maintenance.cancel()
            await asyncio.gather(self.job_maintenance, return_exceptions=True)
        for task in self.active:
            task.cancel()
        await asyncio.gather(*self.active, return_exceptions=True)
        await self.pool.close()
