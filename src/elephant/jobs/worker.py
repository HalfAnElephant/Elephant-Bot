"""Independent HTTP-only supervisor. No database handle is imported here."""

import asyncio
import inspect
import json
import logging
import os
import re
import socket
import subprocess
import time
from contextlib import contextmanager
from errno import EEXIST, ENOENT, ENOTDIR, ENOTEMPTY
from pathlib import Path
from stat import S_ISREG
from uuid import uuid4
from weakref import WeakValueDictionary

import httpx
import uvicorn

from elephant.credentials_env import credential_env
from elephant.harness.artifacts import export_artifacts
from elephant.harness.gateway import RunGateway
from elephant.harness.launcher import (
    LAUNCHER,
    MANIFESTS,
    WORKSPACES,
    production_policy,
    validate_manifest,
    verify_stop_marker,
)
from elephant.harness.pi import MAX_EVENT, PiHarness, compaction_settings
from elephant.harness.pool import PoolAcquisitionError, SessionPool
from elephant.observability.timing import record_timing

logger = logging.getLogger(__name__)
LEASE_HEARTBEAT_SECONDS = 5


class CapabilityServer(uvicorn.Server):
    @contextmanager
    def capture_signals(self):
        # The supervisor owns shutdown. An embedded per-run server cannot replace it.
        yield


class _ResultLock(asyncio.Lock):
    """Share a successful Core acknowledgment with current waiters only."""
    settled = False


class Spool:
    def __init__(self, directory, max_bytes=20 * 1024 * 1024):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.max_bytes = max_bytes
        self._result_locks = WeakValueDictionary()
        for event_dir in (self.directory / "events").glob("*"):
            self.prune_event_dir(event_dir)

    @staticmethod
    def prune_event_dir(directory):
        try:
            directory.rmdir()
        except OSError as error:
            if error.errno not in {ENOENT, ENOTDIR, ENOTEMPTY, EEXIST}:
                raise

    def result_lock(self, path):
        # Replay and the active runner share ownership of each persisted record.
        # Weak values release idle locks instead of retaining every completed run.
        key = Path(path).absolute()
        lock = self._result_locks.get(key)
        if lock is None:
            lock = self._result_locks[key] = _ResultLock()
        return lock

    def save(self, payload, *, run_id=None, seq=None):
        data = json.dumps(payload, ensure_ascii=False).encode()
        # Only files replayed by the Worker belong to its event/result quota.
        pending = (*self.directory.glob("*.json"), *self.directory.glob("events/*/*.json"))
        total = 0
        for path in pending:
            try:
                entry = path.stat()
            except FileNotFoundError:
                continue  # A concurrent acknowledged delivery removed this entry.
            if S_ISREG(entry.st_mode):
                total += entry.st_size
        if total + len(data) > self.max_bytes:
            raise RuntimeError("spool full")
        if run_id is None:
            destination = self.directory / f"{uuid4()}.json"
        else:
            if seq is None or not 1 <= seq <= 5000:
                raise RuntimeError("event spool limit exceeded")
            directory = self.directory / "events" / run_id
            destination = directory / f"{seq:08d}.json"
        temporary = destination.with_suffix(".tmp")
        for attempt in range(3):
            if run_id is not None:
                destination.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            try:
                directory_fd = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
            except FileNotFoundError:
                if run_id is None or attempt == 2:
                    raise
                continue  # Acknowledgment pruned the empty directory.
            try:
                try:
                    output_fd = os.open(temporary.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600,
                                        dir_fd=directory_fd)
                except FileNotFoundError:
                    if run_id is None or attempt == 2:
                        raise
                    continue
                with os.fdopen(output_fd, "wb") as output:
                    output.write(data)
                    output.flush()
                    os.fsync(output.fileno())
                os.replace(temporary.name, destination.name, src_dir_fd=directory_fd, dst_dir_fd=directory_fd)
                os.fsync(directory_fd)
                break
            finally:
                os.close(directory_fd)
        return destination

    def archive(self, path):
        archive = self.directory.with_name(self.directory.name + "-reconciled")
        archive.mkdir(mode=0o700, exist_ok=True)
        destination = archive / path.relative_to(self.directory)
        destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if destination.exists():
            destination = destination.with_name(f"{destination.stem}-{uuid4()}{destination.suffix}")
        path.replace(destination)
        return destination


class Worker:
    def __init__(self, client, worker_id, spool, harness_factory, *, pool=None):
        self.client, self.worker_id, self.spool, self.harness_factory = (
            client,
            worker_id,
            spool,
            harness_factory,
        )
        self.pool = pool
        self.replay_lock = asyncio.Lock()
        self.event_lock = asyncio.Lock()
        self.shutting_down = False

    def begin_shutdown(self):
        self.shutting_down = True

    async def call(self, operation, **payload):
        response = await self.client.post(
            "/internal/tasks/" + operation, json={"worker_id": self.worker_id, **payload}
        )
        response.raise_for_status()
        return response.json()

    async def save_result(self, payload):
        try:
            return self.spool.save(payload)
        except (OSError, RuntimeError):
            logger.exception("Result persistence failed worker_id=%s run_id=%s", self.worker_id, payload["run_id"])
            try:
                await self.call("uncertain", **{key: payload[key] for key in ("run_id", "fencing_token")})
            except Exception:
                logger.exception("Run uncertainty report failed worker_id=%s run_id=%s", self.worker_id, payload["run_id"])
            raise

    async def resolve_spooled(self, path, identity):
        status = await self.call("recovery-status", **identity)
        if status.get("archive_spool"):
            destination = self.spool.archive(path)
            logger.info("Reconciled replay evidence archived run_id=%s spool=%s", identity["run_id"], destination)
        elif status["discard_spool"]:
            path.unlink(missing_ok=True)
        else:
            return False
        return True

    async def deliver_result(self, payload, path):
        lock = self.spool.result_lock(path)
        async with lock:
            if lock.settled:
                return True  # A concurrent owner already received the durable Core acknowledgment.
            lock.settled = await self._deliver_result(payload, path)
            return lock.settled

    async def _deliver_result(self, payload, path):
        if not payload.get("stopped") and not payload.get("quiescent"):
            identity = {key: payload[key] for key in ("run_id", "fencing_token")}
            if await self.resolve_spooled(path, identity):
                return True
            await self.call("uncertain", **identity)
            return False
        process = payload.get("process")
        if payload.get("stopped") and process:
            await self.call("process-stopped", payload={"process_id": process["id"], "epoch": process["epoch"],
                "generation": process["generation"], "stopped": True})
        try:
            outcome = await self.call("result", **payload)
            if isinstance(outcome, dict) and outcome.get("state") == "NEEDS_RECONCILIATION":
                # HTTP success acknowledges receipt, not a durable final settlement.
                return False
        except httpx.HTTPStatusError as error:
            if error.response.status_code != 409 or not payload.get("stopped"):
                raise
            identity = {key: payload[key] for key in ("run_id", "fencing_token")}
            lease = await self.call("renew", **identity)
            if lease["state"] != "CANCEL_REQUESTED":
                raise
            await self.call("stopped", **identity)
        path.unlink(missing_ok=True)
        return True

    async def flush_events(self, run_id=None):
        async with self.event_lock:
            await self._flush_events(run_id)

    async def _flush_events(self, run_id=None):
        root = self.spool.directory / "events"
        if run_id:
            root = root / run_id
        awaiting_recovery = set()
        paths = []
        try:
            async with asyncio.timeout(2):
                paths = sorted(root.rglob("*.json"))
                for path in paths:
                    if path.parent in awaiting_recovery:
                        continue
                    payload = json.loads(path.read_text())
                    try:
                        await self.call("event", **payload)
                    except httpx.HTTPStatusError as error:
                        if error.response.status_code != 409:
                            raise
                        identity = {key: payload[key] for key in ("run_id", "fencing_token")}
                        if not await self.resolve_spooled(path, identity):
                            awaiting_recovery.add(path.parent)
                        continue
                    path.unlink(missing_ok=True)
        finally:
            for directory in {path.parent for path in paths}:
                if directory != self.spool.directory / "events":
                    self.spool.prune_event_dir(directory)

    def event_sink(self, identity):
        seq = 0

        def save(event):
            nonlocal seq
            original = event.get("type")
            kinds = {
                "host_accepted": "accepted",
                "agent_start": "progress",
                "agent_end": "progress",
                "message_start": "progress",
                "message_end": "progress",
                "agent_settled": "result_ready",
                "tool_execution_start": "tool_started",
                "tool_execution_end": "tool_finished",
                "source_retrieved": "source",
                "host_error": "failed",
                "public_answer_start": "public_answer_start",
                "public_answer_delta": "public_answer_delta",
                "public_answer_end": "public_answer_end",
                "public_answer_final": "public_answer_final",
            }
            if original == "response":
                if event.get("command") != "prompt":
                    return
                kind = "accepted" if event.get("success") else "failed"
            else:
                kind = kinds.get(original)
            if not kind:
                return
            payload = {"kind": kind, "pi_type": original}
            if original.startswith("public_answer_"):
                payload.update({key: event[key] for key in ("message_id", "text", "error") if key in event})
            for key in ("toolName", "toolCallId", "isError", "durationMs", "source"):
                if key in event:
                    payload[key] = event[key]
            message = event.get("message", {})
            if original == "message_end":
                payload["role"] = message.get("role")
                if message.get("errorMessage"):
                    payload["error"] = str(message["errorMessage"])[:1000]
                if message.get("usage"):
                    payload["usage"] = message["usage"]
            if original == "host_error":
                payload["error"] = str(event.get("error", ""))[-1000:]
            seq += 1
            self.spool.save(
                {**identity, "event_id": str(uuid4()), "seq": seq, "payload": payload},
                run_id=identity["run_id"],
                seq=seq,
            )

        return save

    def quarantine_result(self, path, error):
        rejected = self.spool.directory / "rejected"
        rejected.mkdir(mode=0o700, exist_ok=True)
        destination = rejected / path.name
        path.replace(destination)
        detail = self.rejection_detail(error)
        logger.error("Core rejected result evidence preserved worker_id=%s spool=%s detail=%s",
                     self.worker_id, destination, detail)
        return detail

    @staticmethod
    def rejection_detail(error):
        try:
            detail = str(error.response.json().get("detail", error.response.reason_phrase))
        except (ValueError, AttributeError):
            detail = error.response.reason_phrase
        return re.sub(r"(?i)(Bearer\s+)[A-Za-z0-9._~+/-]+=*", r"\1[REDACTED]", detail)[:1000]

    async def lease_heartbeat(self, identity):
        # Renewal preserves supervisor ownership only. It never updates runner authority or deadlines.
        due = time.monotonic()
        last_success = next_debug = next_warning = None
        while True:
            started = time.monotonic()
            if started - due >= 0.1:
                record_timing("lease.heartbeat_lag", run_id=identity["run_id"],
                              due_ns=round(due * 1_000_000_000), started_ns=round(started * 1_000_000_000),
                              lag_ms=(started - due) * 1000)
            failure = None
            try:
                await self.call("renew", **identity)
            except httpx.HTTPStatusError as error:
                failure = error.response.status_code
            except httpx.TransportError as error:
                failure = type(error).__name__
            except Exception:
                logger.exception("Lease heartbeat stopped unexpectedly run_id=%s", identity["run_id"])
                raise
            finished = time.monotonic()
            timing = (identity["run_id"], finished - started,
                "n/a" if last_success is None else f"{finished - last_success:.3f}", max(0, started - due))
            diagnostics = "run_id=%s elapsed_s=%.3f since_success_s=%s lag_s=%.3f"
            if failure == 409:
                logger.warning("Lease ownership lost; preserving recovery evidence " + diagnostics, *timing)
                return
            if failure is None:
                last_success = finished
                if next_debug is None or finished >= next_debug:
                    logger.debug("Lease renewed " + diagnostics, *timing)
                    next_debug = finished + 30
            elif next_warning is None or finished >= next_warning:
                logger.warning("Lease heartbeat failed status=%s " + diagnostics, failure, *timing)
                next_warning = finished + 30
            due = finished + LEASE_HEARTBEAT_SECONDS
            await asyncio.sleep(LEASE_HEARTBEAT_SECONDS)

    async def replay(self):
        await self.flush_events()
        for path in sorted(self.spool.directory.glob("*.json")):
            lock = self.spool.result_lock(path)
            async with lock:
                try:
                    payload = json.loads(path.read_text())
                except FileNotFoundError:
                    continue  # Enumeration is a snapshot; another delivery owns cleanup.
                # A stale result remains recovery evidence. It never re-launches the model.
                try:
                    lock.settled = await self._deliver_result(payload, path)
                except httpx.HTTPStatusError as error:
                    if error.response.status_code == 409:
                        identity = {key: payload[key] for key in ("run_id", "fencing_token")}
                        lock.settled = await self.resolve_spooled(path, identity)
                        continue
                    if error.response.status_code == 422:
                        detail = self.quarantine_result(path, error)
                        recovery = {**payload, "stopped": False, "quiescent": False,
                            "result": {"status": "failed", "agent_authored": False,
                                "summary": "Core rejected persisted result: " + detail +
                                    ". Original evidence quarantined for recovery."}}
                        recovery_path = await self.save_result(recovery)
                        try:
                            await self.deliver_result(recovery, recovery_path)
                        except httpx.HTTPStatusError as recovery_error:
                            if recovery_error.response.status_code != 409:
                                raise
                        continue
                    raise

    def failure_result(self, claim, error, harness=None):
        summary = f"Runner failed with {type(error).__name__}."
        if isinstance(error, httpx.HTTPStatusError):
            summary += " " + self.rejection_detail(error)
        if harness is not None and hasattr(harness, "failure_summary"):
            try:
                summary = harness.failure_summary(error)
            except Exception:  # noqa: BLE001 -- Diagnostics must preserve the original failure.
                logger.error("Failure diagnostic unavailable run_id=%s", claim["run_id"])
        logger.error("Worker run failed worker_id=%s task_id=%s run_id=%s fence=%s error=%s",
                     self.worker_id, claim["task_id"], claim["run_id"], claim["fencing_token"], summary)
        if getattr(harness, "protocol_recovery_attempted", False):
            return harness.protocol_failure_result().model_dump(mode="json")
        return {"status": "failed", "agent_authored": False, "summary": summary}

    async def stop_execution(self, harness, execution):
        if execution is not None:
            if not execution.done():
                execution.cancel()
            await asyncio.gather(execution, return_exceptions=True)
        if harness is None:
            return False
        if not harness.stopped_verified:
            try:
                await harness.stop()
            except Exception:
                harness.stopped_verified = False
                logger.exception("Runner stop failed worker_id=%s process_id=%s",
                                 self.worker_id, getattr(harness, "process_id", None))
        return harness.stopped_verified

    async def once(self, claim=None):
        if self.shutting_down:
            return False
        if claim is None:
            async with self.replay_lock:
                await self.replay()
            claim = await self.call("claim", protocol_version=2, wait_ms=2000 if self.pool else 0)
        if not claim:
            return False
        identity = {key: claim[key] for key in ("run_id", "fencing_token")}
        asyncio.current_task().set_name("elephant-run:" + claim["task_id"] + ":" + claim["run_id"])
        use_pool = self.pool is not None and claim.get("protocol_version", 1) >= 2
        harness = execution = path = None
        committed = False
        heartbeat = asyncio.create_task(self.lease_heartbeat(identity), name="elephant-lease:" + claim["run_id"])
        try:
            harness = await self.pool.acquire(claim) if use_pool else self.harness_factory(claim)
            if inspect.isawaitable(harness):
                harness = await harness
            harness.event_sink = self.event_sink(identity)
            harness.public_event_sink = harness.event_sink if claim.get("public_answer_events") is True else None
            gateway = getattr(harness, "gateway", None)
            if gateway:
                gateway.event_sink = harness.event_sink
            harness.event_sink({"type": "host_accepted"})
            execution = asyncio.create_task(harness.run(claim["goal"], keep_alive=True) if use_pool else harness.run(claim["goal"]))
            while not execution.done():
                done, _ = await asyncio.wait({execution}, timeout=0.15)
                if done:
                    break
                lease = await self.call("control", **identity)
                if execution.done():
                    break
                if getattr(harness, "gateway", None):
                    harness.gateway.provider.background = (claim.get("role", "worker") != "leader"
                                                           or claim.get("purpose") == "compaction")
                    if "budget" in lease:
                        harness.gateway.tools.max_calls = lease["budget"].get("tool_calls", 60)
                    deadline = getattr(harness, "run_timeout", None)
                    if "active_seconds_remaining" in lease and deadline is not None:
                        deadline.reschedule(None if lease["active_seconds_remaining"] is None else
                            asyncio.get_running_loop().time() + lease["active_seconds_remaining"])
                if hasattr(harness, "renewed"):
                    harness.renewed()
                if lease["state"] != "RUNNING":
                    await self.stop_execution(harness, execution)
                    payload = {**identity, "result": {"status": "failed", "agent_authored": False,
                        "summary": "Execution stopped after run authority changed."},
                        "stopped": harness.stopped_verified, "quiescent": False}
                    if hasattr(harness, "process_identity"):
                        payload["process"] = harness.process_identity()
                    path = await self.save_result(payload)
                    await self.flush_events(claim["run_id"])
                    committed = await self.deliver_result(payload, path)
                    return committed
                await self.flush_events(claim["run_id"])
                if getattr(harness, "gateway", None) and not harness.gateway.waiting and getattr(harness, "accepting_input", True):
                    pending_inputs = await self.call("inputs", **identity)
                    if pending_inputs and claim.get("steer_until") and hasattr(harness, "append_inputs"):
                        try:
                            await harness.append_inputs(pending_inputs)
                        except RuntimeError:
                            if not execution.done() and getattr(harness, "accepting_input", True):
                                raise
                        pending_inputs = []
                    for extra in pending_inputs:
                        try:
                            context = harness.gateway.claim.setdefault("context", {})
                            for key in ("images", "files", "source_manifest"):
                                known = context.setdefault(key, [])
                                for source in extra.get(key, ()):
                                    if source not in known:
                                        known.append(source)
                                        if key == "images":
                                            harness.gateway.image_content = None
                                        elif key == "files":
                                            harness.gateway.file_content = None
                            await harness.append_input(extra["id"], extra["text"])
                        except RuntimeError:
                            if not execution.done() and getattr(harness, "accepting_input", True):
                                raise
                            break
            result = execution.result().model_dump(mode="json")
            if gateway:
                result["evidence"] = gateway.evidence
                paths = list(gateway.artifacts)
                if result["status"] == "completed" and claim.get("role", "worker") == "worker":
                    paths.extend(claim.get("goal_spec", {}).get("requested_outputs", []))
                execution_world = getattr(gateway, "execution", None)
                export = execution_world.export_artifacts if execution_world else export_artifacts
                exporting = asyncio.create_task(asyncio.to_thread(
                    export, gateway.workspace, harness.archive, list(dict.fromkeys(paths))))
                try:
                    result["artifacts"] = await asyncio.shield(exporting)
                except asyncio.CancelledError:
                    draining = asyncio.gather(exporting, return_exceptions=True)
                    while not draining.done():
                        try:
                            await asyncio.shield(draining)
                        except asyncio.CancelledError:
                            pass
                    raise
            if not harness.stopped_verified and not getattr(harness, "quiescent_verified", False):
                raise RuntimeError("runner returned without verified stop or quiescence")
            payload = {**identity, "result": result, "stopped": harness.stopped_verified,
                       "quiescent": getattr(harness, "quiescent_verified", False),
                       "receipt": getattr(harness, "last_receipt", None)}
            if hasattr(harness, "process_identity"):
                payload["process"] = harness.process_identity()
            path = await self.save_result(payload)
            await self.flush_events(claim["run_id"])
            committed = await self.deliver_result(payload, path)
            return committed
        except asyncio.CancelledError:
            if self.shutting_down:
                # The next daemon recovers the original run from durable evidence.
                await self.stop_execution(harness, execution)
                raise
            stopped = await self.stop_execution(harness, execution)
            if path is None:
                payload = {**identity, "result": {"status": "failed", "agent_authored": False,
                    "summary": "Supervisor stopped before task completion."}, "stopped": stopped, "quiescent": False}
                if harness is not None and hasattr(harness, "process_identity"):
                    payload["process"] = harness.process_identity()
                try:
                    path = await self.save_result(payload)
                    await self.flush_events(claim["run_id"])
                    committed = await self.deliver_result(payload, path)
                except Exception:
                    logger.exception("Cancelled run needs recovery worker_id=%s run_id=%s spool=%s",
                                     self.worker_id, claim["run_id"], path)
            raise
        except Exception as error:
            if path is not None and isinstance(error, httpx.HTTPStatusError) and error.response.status_code == 422:
                self.quarantine_result(path, error)
                path = None
            if path is not None:
                logger.error("Result delivery pending worker_id=%s task_id=%s run_id=%s spool=%s error_type=%s",
                             self.worker_id, claim["task_id"], claim["run_id"], path, type(error).__name__)
                raise
            if isinstance(error, PoolAcquisitionError):
                harness = error.runner
            stopped = await self.stop_execution(harness, execution)
            if harness is None and use_pool and isinstance(self.pool, SessionPool):
                stopped = True  # Pool acquisition failed before binding a runner for this run.
            result = self.failure_result(claim, error, harness)
            payload = {**identity, "result": result, "stopped": stopped, "quiescent": False}
            if harness is not None and hasattr(harness, "process_identity"):
                payload["process"] = harness.process_identity()
            path = await self.save_result(payload)
            try:
                if harness is not None and harness.event_sink is not None:
                    harness.event_sink({"type": "host_error", "error": result["summary"]})
                await self.flush_events(claim["run_id"])
            except Exception:
                logger.exception("Failure events pending worker_id=%s run_id=%s spool=%s",
                                 self.worker_id, claim["run_id"], path)
            committed = await self.deliver_result(payload, path)
            return committed
        finally:
            try:
                if harness is not None:
                    if use_pool:
                        await self.pool.release(harness, committed)
                    elif not harness.stopped_verified:
                        await self.stop_execution(harness, execution)
                if execution is not None:
                    if not execution.done():
                        execution.cancel()
                    await asyncio.gather(execution, return_exceptions=True)
            finally:
                heartbeat.cancel()
                await asyncio.gather(heartbeat, return_exceptions=True)


def configured_github(args, claim=None):
    from elephant.capabilities.github import GitHubCLI
    host = getattr(args, "github_host", "github.com")
    executable = getattr(args, "gh", "gh")
    verified_bot = None
    def credentials(context):
        if context.host != host:
            raise PermissionError("credential host differs from requested host")
        source = claim() if callable(claim) else claim
        if source is None and getattr(args, "github_claim", None):
            source = args.github_claim(context)
        event = json.loads(source["event_json"]) if source and source.get("event_json") else {}
        if event.get("conversation", {}).get("surface") == "github_issue":
            config = getattr(args, "github_config", None)
            config = config() if callable(config) else config
            if config is None or config.host != host:
                raise PermissionError("GitHub-origin run has no dedicated bot configuration")
            from elephant.domain import InboundEvent
            if not config.admits(InboundEvent.model_validate_json(source["event_json"])):
                raise PermissionError("GitHub-origin run is no longer authorized")
            token = credential_env(config.token_env)
            if not token:
                raise PermissionError("dedicated GitHub bot credential is unavailable")
            async def bot_credentials():
                nonlocal verified_bot
                identity = (token, config.bot_id.casefold())
                if identity != verified_bot:
                    try:
                        async with httpx.AsyncClient(timeout=5, follow_redirects=False) as client:
                            response = await client.get("https://api.github.com/user", headers={
                                "Authorization": "Bearer " + token, "Accept": "application/vnd.github+json"})
                        response.raise_for_status()
                        user = response.json()
                    except (httpx.HTTPError, ValueError) as exc:
                        raise PermissionError("dedicated GitHub bot identity is unavailable") from exc
                    if not isinstance(user, dict) or str(user.get("login", "")).casefold() != config.bot_id.casefold():
                        raise PermissionError("dedicated GitHub bot identity mismatch")
                    verified_bot = identity
                return {"GH_TOKEN": token}
            return bot_credentials()
        # Ignore gh's environment overrides so the local login really takes precedence.
        environment = {key: value for key, value in os.environ.items() if key not in {
            "GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN", "GH_DEBUG"}}
        token = ""
        try:
            result = subprocess.run(
                [executable, "auth", "token", "--hostname", host], env=environment,
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                text=True, timeout=5, check=False,
            )
            if result.returncode == 0:
                token = result.stdout.strip()
        except (OSError, subprocess.SubprocessError):
            pass
        token = token or credential_env(getattr(args, "github_token_env", "ELEPHANT_GITHUB_TOKEN"), "")
        return {"GH_TOKEN" if host == "github.com" else "GH_ENTERPRISE_TOKEN": token} if token else {}
    return GitHubCLI(executable=executable, credentials=credentials)


class GeneralRun(PiHarness):
    def __init__(self, args, claim, client, process_id, session_id, capacity):
        self.args, self.claim, self.core_client = args, claim, client
        self.worker_id, self.process_id, self.session_id = args.worker_id, process_id, session_id
        self.process_epoch, self.registered = 1, False
        workspace = Path(args.workspace) / session_id
        self.prepare_workspace(workspace)
        self.archive = Path(args.archive)
        self.server = self.server_task = self.listener = None
        github = configured_github(args, claim=lambda: self.claim)
        gateway = RunGateway(workspace, args.model, credential_env(getattr(args, "model_key_env", "ELEPHANT_RUNNER_OPENAI_KEY"), ""),
            args.model_endpoint, call=self.gateway_call, upload=self.gateway_upload, capacity=capacity, github=github,
            github_host=getattr(args, "github_host", "github.com"),
            content_root=Path(getattr(args, "spool", str(Path(args.archive).parent / "spool"))) / "content",
            model_window=getattr(args, "model_context_window", 32768), execution=getattr(args, "execution", None),
            media_headers=getattr(args, "media_headers", None))
        super().__init__(args.pi, workspace, provider="qqbot", model=args.model, gateway=gateway, session_id=session_id)

    def prepare_workspace(self, workspace):
        workspace.mkdir(parents=True, exist_ok=True, mode=0o700)
        (workspace / "outputs").mkdir(exist_ok=True, mode=0o700)

    async def gateway_upload(self, metadata, content):
        import base64
        header = base64.urlsafe_b64encode(json.dumps({
            "worker_id": self.worker_id, "run_id": self.claim["run_id"],
            "fencing_token": self.claim["fencing_token"], "payload": metadata},
            ensure_ascii=True).encode()).decode()
        response = await self.core_client.post("/internal/tasks/qq-file-upload", content=content,
            headers={"Content-Type": "application/octet-stream", "Content-Length": str(metadata["size"]),
                     "X-QQ-Upload": header}, timeout=600)
        response.raise_for_status()
        return response.json()

    async def gateway_call(self, operation, payload):
        response = await self.core_client.post("/internal/tasks/" + operation, json={
            "worker_id": self.worker_id, "run_id": self.claim["run_id"],
            "fencing_token": self.claim["fencing_token"], "payload": payload})
        response.raise_for_status()
        return response.json()

    async def bind(self, claim):
        if self.busy:
            raise RuntimeError("cannot bind active session")
        self.claim = claim
        if not claim.get("repository") and getattr(self.args, "repository", None):
            claim["repository"] = self.args.repository
        if claim.get("binding", {}).get("execution_world", "local") != self.gateway.execution.world_id:
            raise ValueError("persisted task requires an unavailable execution world")
        bindings = dict(value.split("=", 1) for value in getattr(self.args, "workspace_binding", []))
        data_root = Path(getattr(self.args, "spool", str(Path(self.args.archive).parent / "spool"))).parent
        execution_workspace = self.gateway.execution.workspace(data_root, claim["task_id"],
            claim.get("plan", {}).get("workspace_ref"), bindings, create=True)
        self.gateway.workspace = Path(execution_workspace)
        self.gateway.bind(claim)
        self.timeout = claim.get("active_seconds_remaining", claim.get("plan", {}).get("budget", {}).get("active_seconds", 1800))
        if self.timeout is not None and self.timeout <= 0:
            raise ValueError("task active execution budget exhausted")
        await self.gateway_call("bind-process", {"process_id": self.process_id, "session_id": self.session_id,
            "epoch": self.process_epoch, "generation": self.gateway.generation,
            "scope_key": claim.get("context", {}).get("key", "task:" + claim["task_id"]),
            "session_file": str(self.session_path), "identity": {"pid": self.process.pid if self.process else None,
                "launch_task_id": getattr(self, "launch_task_id", claim["task_id"])}})
        self.registered = True

    def process_identity(self):
        return {"id": self.process_id, "epoch": self.process_epoch, "generation": self.gateway.generation,
                "actual_session_id": getattr(self, "actual_session_id", None),
                "actual_session_file": getattr(self, "actual_session_file", None)}

    async def start(self):
        self.listener = socket.socket()
        self.bind_listener()
        self.listener.listen(16)
        self.gateway_url = f"http://{self.listener.getsockname()[0]}:{self.listener.getsockname()[1]}"
        self.server = CapabilityServer(uvicorn.Config(self.gateway.app, log_level="warning", access_log=False))
        self.server_task = asyncio.create_task(self.server.serve(sockets=[self.listener]))
        for _ in range(100):
            if self.server.started:
                break
            if self.server_task.done():
                await self.server_task
            await asyncio.sleep(0.01)
        if not self.server.started:
            raise RuntimeError("capability gateway failed to start")
        await self.start_runner()

    def bind_listener(self):
        self.listener.bind(("127.0.0.1", 0))

    async def start_runner(self):
        await PiHarness.start(self)

    async def stop_runner(self):
        return await PiHarness.stop(self)

    async def stop(self):
        stopped = False
        try:
            if not self.process and not self.server_task and not getattr(self, "manifest_path", None):
                self.gateway.revoke()
                stopped = True
                return stopped
            drained = await self.gateway.stop_requests()
            runner_stopped = await self.stop_runner()
            if self.server:
                self.server.should_exit = True
            if self.server_task:
                try:
                    await asyncio.wait_for(asyncio.shield(self.server_task), 2)
                except TimeoutError:
                    self.server_task.cancel()
                    await asyncio.gather(self.server_task, return_exceptions=True)
            if self.listener:
                self.listener.close()
            pending = {task for task in self.server.server_state.tasks if not task.done()} if self.server else set()
            for task in pending:
                task.cancel()
            if pending:
                _, pending = await asyncio.wait(pending, timeout=10)
            stopped = runner_stopped and drained and not pending
            return stopped
        finally:
            self.stopped_verified = stopped
            if self.registered:
                try:
                    await self.gateway_call("process-stopped", {"process_id": self.process_id,
                        "epoch": self.process_epoch, "generation": self.gateway.generation, "stopped": stopped})
                except httpx.HTTPError:
                    logger.exception("Process stop report pending worker_id=%s process_id=%s run_id=%s",
                                     self.worker_id, self.process_id, self.claim["run_id"])


class SystemdGeneralRun(GeneralRun):
    def __init__(self, args, claim, client, process_id, session_id, capacity):
        self.policy = production_policy()
        if Path(args.pi).resolve() != Path("/opt/elephant/node_modules/.bin/pi").resolve(strict=True):
            raise ValueError("production pi runtime path is fixed")
        if Path(args.workspace).resolve() != WORKSPACES:
            raise ValueError("production workspace root is fixed")
        self.launch_task_id = claim["task_id"]
        self.manifest_path = None
        super().__init__(args, claim, client, process_id, session_id, capacity)

    def prepare_workspace(self, workspace):
        # Only the root launcher creates production workspace directories.
        return

    def bind_listener(self):
        for port in range(self.policy["proxy_port_min"], self.policy["proxy_port_max"] + 1):
            try:
                self.listener.bind((self.policy["proxy_host"], port))
                return
            except OSError:
                continue
        raise RuntimeError("no available approved proxy port")

    async def start_runner(self):
        from datetime import UTC, datetime, timedelta
        output = max(self.gateway.provider.output_tokens or 0, self.gateway.provider.compaction_output)
        compaction = compaction_settings(self.gateway.model_window, self.claim.get("context", {}).get("limits", {}), output)
        manifest = {"schema_version": 2, "task_id": self.launch_task_id, "run_id": self.claim["run_id"],
            "session_id": self.session_id, "process_id": self.process_id, "process_epoch": self.process_epoch,
            "profile": "pi", "model": self.model, "proxy_url": self.gateway_url,
            "process_token": self.gateway.process_token, "model_context_window": self.gateway.model_window,
            "output_tokens": output,
            "soft_input_tokens": self.gateway.model_window - compaction["reserveTokens"],
            "keep_recent_tokens": compaction["keepRecentTokens"],
            "expires_at": (datetime.now(UTC) + timedelta(hours=23)).isoformat()}
        validate_manifest(manifest, self.launch_task_id, self.process_id, self.policy)
        MANIFESTS.mkdir(parents=True, mode=0o700, exist_ok=True)
        self.manifest_path = MANIFESTS / (self.process_id + ".json")
        with self.manifest_path.open("x") as output:
            os.chmod(self.manifest_path, 0o600)
            json.dump(manifest, output)
            output.flush()
            os.fsync(output.fileno())
        self.process = await asyncio.create_subprocess_exec("/usr/bin/sudo", "-n", LAUNCHER,
            "start", self.launch_task_id, self.process_id,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            limit=MAX_EVENT + 1, env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}, start_new_session=True)
        self.readers = [asyncio.create_task(self._stdout()), asyncio.create_task(self._stderr())]

    async def stop_runner(self):
        self.gateway.revoke()
        await self.gateway.processes.close_run(self.gateway.context)
        if not self.process and not self.manifest_path:
            self.stopped_verified = True
            return True
        if self.process and self.process.returncode is None:
            for operation in ("clear_queue", "abort"):
                try:
                    await asyncio.wait_for(self.command(operation), 1)
                except (OSError, RuntimeError, TimeoutError):
                    pass
        if not verify_stop_marker(self.launch_task_id, self.process_id):
            stop = await asyncio.create_subprocess_exec("/usr/bin/sudo", "-n", LAUNCHER, "stop",
                self.launch_task_id, self.process_id, stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL, env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"})
            try:
                await asyncio.wait_for(stop.wait(), 25)
            except TimeoutError:
                self.stopped_verified = False
                return False
        if self.process:
            try:
                await asyncio.wait_for(self.process.wait(), 5)
            except TimeoutError:
                self.stopped_verified = False
                return False
        for reader in self.readers:
            reader.cancel()
        await asyncio.gather(*self.readers, return_exceptions=True)
        self.stopped_verified = verify_stop_marker(self.launch_task_id, self.process_id)
        return self.stopped_verified
