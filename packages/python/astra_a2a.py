"""A2A 1.0 JSON-RPC bridge. One protected launcher, grant and outbox per principal."""

import argparse
import asyncio
import base64
import fcntl
import hashlib
import hmac
import json
import math
import os
import re
import stat
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, nullcontext
from decimal import Decimal, InvalidOperation
from pathlib import Path
from weakref import WeakValueDictionary

from a2a.server.request_handlers.request_handler import RequestHandler
from a2a.server.request_handlers.response_helpers import build_error_response
from a2a.server.routes.agent_card_routes import create_agent_card_routes
from a2a.server.routes.jsonrpc_routes import create_jsonrpc_routes
from a2a.server.tasks.inmemory_task_store import InMemoryTaskStore
from a2a.types import a2a_pb2 as t
from a2a.utils.errors import (
    ContentTypeNotSupportedError,
    InternalError,
    InvalidParamsError,
    PushNotificationNotSupportedError,
    TaskNotCancelableError,
    TaskNotFoundError,
    UnsupportedOperationError,
)
from a2a.utils.proto_utils import validate_proto_required_fields
from astra_stdio import LIMIT, Client, Rejected, _finish_owned
from google.protobuf.json_format import MessageToDict, ParseDict
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response

HTTP_LIMIT = 64
CONTROL_RESERVE = 16
IDENTITY_CHECK_LIMIT = 4
MAX_SAFE_INTEGER = 2**53 - 1  # Protobuf Struct stores numbers as doubles.
STOP_WAIT = 10  # HTTP confirmation window, not a cancellation deadline.
STOP_ATTEMPT = 60  # Yield the detached pipe to other actions on a stalled lookup.

IMAGES = ("image/png", "image/jpeg", "image/webp", "image/gif")
STATES = {
    "completed": t.TASK_STATE_COMPLETED,
    "delegated": t.TASK_STATE_COMPLETED,
    "failed": t.TASK_STATE_FAILED,
    "cancelled": t.TASK_STATE_CANCELED,
    "paused": t.TASK_STATE_INPUT_REQUIRED,
    "interrupted": t.TASK_STATE_INPUT_REQUIRED,
    "rejected": t.TASK_STATE_REJECTED,
}
TERMINAL = {
    t.TASK_STATE_COMPLETED,
    t.TASK_STATE_FAILED,
    t.TASK_STATE_CANCELED,
    t.TASK_STATE_REJECTED,
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def agent_card(url, caps):
    inputs = ["text/plain"]
    if "image" in caps["inputTypes"]:
        inputs.extend(IMAGES)
    if "artifactRef" in caps["inputTypes"]:
        inputs.append("application/vnd.astra.report+json")
    outputs = ["text/plain"]
    if caps.get("outputSchema"):
        outputs.append("application/json")
    card = t.AgentCard(
        name="Astra",
        description="Run a task in an authorized Astra session.",
        version="1.0.0",
        default_input_modes=inputs,
        default_output_modes=outputs,
        supported_interfaces=[
            t.AgentInterface(
                url=url, protocol_binding="JSONRPC", protocol_version="1.0"
            )
        ],
        capabilities=t.AgentCapabilities(streaming=True),
        security_schemes={
            "bearer": t.SecurityScheme(
                http_auth_security_scheme=t.HTTPAuthSecurityScheme(scheme="Bearer")
            )
        },
        security_requirements=[t.SecurityRequirement(schemes={"bearer": {}})],
        skills=[
            t.AgentSkill(
                id="astra",
                name="Astra chat",
                description="Send a message and receive recorded Run output.",
                tags=["chat", caps["executionMode"]],
            )
        ],
    )
    validate_proto_required_fields(card)
    return card


def normalize_numbers(value):
    if isinstance(value, float):
        if not math.isfinite(value) or abs(value) > MAX_SAFE_INTEGER:
            raise InvalidParamsError()
        return int(value) if value.is_integer() else value
    if isinstance(value, dict):
        return {k: normalize_numbers(v) for k, v in value.items()}
    if isinstance(value, list):
        return [normalize_numbers(v) for v in value]
    return value


def turn_request(params, caps):
    msg, config = params.message, params.configuration
    if msg.role != t.ROLE_USER or not msg.message_id.strip() or not msg.parts:
        raise InvalidParamsError()
    if config.HasField("task_push_notification_config"):
        raise PushNotificationNotSupportedError()
    if msg.reference_task_ids or msg.extensions:
        raise UnsupportedOperationError()
    parts = []
    for part in msg.parts:
        kind = part.WhichOneof("content")
        if kind == "text" and part.media_type in ("", "text/plain"):
            if not part.text.strip() or (parts and parts[-1]["type"] != "text"):
                raise InvalidParamsError()
            if parts:
                parts[0]["text"] += "\n" + part.text
            else:
                parts.append({"type": "text", "text": part.text})
        elif (
            kind == "raw"
            and part.media_type in IMAGES
            and "image" in caps["inputTypes"]
        ):
            parts.append(
                {
                    "type": "image",
                    "mediaType": part.media_type,
                    "dataBase64": base64.b64encode(part.raw).decode("ascii"),
                }
            )
        elif (
            kind == "url"
            and "artifactRef" in caps["inputTypes"]
            and re.fullmatch(
                r"artifact://session/explain-analyze/[a-f0-9]{64}", part.url
            )
        ):
            parts.append({"type": "artifactRef", "handle": part.url})
        else:
            raise ContentTypeNotSupportedError()
    request = {"input": parts, "permissionMode": "deny"}
    options = normalize_numbers(MessageToDict(params.metadata).get("astra", {}))
    if not isinstance(options, dict) or set(options) - {
        "outputSchema",
        "budget",
        "allowTools",
    }:
        raise InvalidParamsError()
    if "outputSchema" in options and not caps.get("outputSchema"):
        raise UnsupportedOperationError()
    budget = options.get("budget", {})
    minimum = {"timeoutSeconds": 2, "hardTurnLimit": 1}
    if not isinstance(budget, dict) or any(
        k not in minimum or type(v) is not int or not minimum[k] <= v < 2**32
        for k, v in budget.items()
    ):
        raise InvalidParamsError()
    request.update(options)
    mode = "application/json" if "outputSchema" in options else "text/plain"
    if config.accepted_output_modes and mode not in config.accepted_output_modes:
        raise ContentTypeNotSupportedError()
    if len(json.dumps(request, ensure_ascii=False).encode()) > LIMIT - 2048:
        raise InvalidParamsError()
    return request


class Outbox:
    """Host delivery records only. A task is always projected from its action and receipt."""

    def __init__(self, directory):
        # The initialization marker proves durability only for this direct
        # directory chain. Never follow an alias, even on a marked reopen.
        self.root = Path(directory).absolute()
        if ".." in self.root.parts:
            raise ValueError("use a direct outbox path without '..'")
        chain = []
        for path in (*reversed(self.root.parents), self.root):
            try:
                info = path.lstat()
            except FileNotFoundError:
                if not chain:
                    raise
                parent, expected = chain[-1]
                fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    if not os.path.samestat(expected, os.fstat(fd)):
                        raise OSError("outbox directory changed")
                    self._check_chain(chain)
                    try:
                        os.mkdir(path.name, mode=0o700, dir_fd=fd)
                    except FileExistsError:
                        pass
                    info = os.stat(path.name, dir_fd=fd, follow_symlinks=False)
                finally:
                    os.close(fd)
            if stat.S_ISLNK(info.st_mode):
                raise ValueError("use the real outbox path without symlinks")
            chain.append((path, info))
        self.chain = tuple(chain)
        self.marker = ".astra-a2a-initialized"
        self.binding = json.dumps(
            [str(self.root), [[info.st_dev, info.st_ino] for _, info in self.chain]],
            ensure_ascii=True,
            separators=(",", ":"),
        ).encode()
        self.uncertain = False
        self.lock = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            info = os.fstat(self.lock)
            self.identity = info
            if not os.path.samestat(self.chain[-1][1], info):
                raise OSError("outbox directory changed")
            if info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise PermissionError("outbox must be private to the launcher")
            if info.st_mode & 0o700 != 0o700:
                raise PermissionError(
                    "outbox must be readable, writable and searchable by its owner"
                )
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.check_identity()
            self._initialize()
            # Persist initialization and reconcile uncertain renames.
            os.fsync(self.lock)
            self.check_identity()
        except BaseException:
            os.close(self.lock)
            raise

    @staticmethod
    def _check_chain(chain):
        for path, expected in reversed(chain):
            current = path.lstat()
            if stat.S_ISLNK(current.st_mode) or not os.path.samestat(expected, current):
                raise OSError("outbox directory changed")

    def _initialize(self):
        # Keep only the proof for the current chain. A previously used chain
        # can have new, unsynced directory entries if the path is restored.
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        try:
            fd = os.open(self.marker, flags, dir_fd=self.lock)
        except FileNotFoundError:
            pass
        else:
            with os.fdopen(fd, "rb") as proof:
                if not stat.S_ISREG(os.fstat(proof.fileno()).st_mode):
                    raise ValueError("invalid outbox initialization marker")
                if proof.read(len(self.binding) + 1) == self.binding:
                    return
            self._forget_marker()

        for parent, expected in reversed(self.chain[:-1]):
            fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                if not os.path.samestat(expected, os.fstat(fd)):
                    raise OSError("outbox directory changed")
                os.fsync(fd)
            finally:
                os.close(fd)
        self.check_identity()
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        fd = os.open(self.marker, flags, 0o600, dir_fd=self.lock)
        try:
            with os.fdopen(fd, "wb") as proof:
                os.fchmod(proof.fileno(), 0o600)
                proof.write(self.binding)
                proof.flush()
                os.fsync(proof.fileno())
        except BaseException:
            self._forget_marker()
            raise

    def _forget_marker(self):
        try:
            os.unlink(self.marker, dir_fd=self.lock)
        except FileNotFoundError:
            return
        os.fsync(self.lock)

    def check_identity(self):
        if self.uncertain:
            raise OSError("outbox must be reopened")
        try:
            self._check_chain(self.chain)
            if not os.path.samestat(self.identity, os.fstat(self.lock)):
                raise OSError("outbox directory changed")
            if self.uncertain:
                raise OSError("outbox must be reopened")
        except OSError:
            self.uncertain = True
            # A restored path can have the same inodes but new unsynced entries.
            # Do not let a later open reuse proof from before the change.
            self._forget_marker()
            raise

    def records(self):
        for name in os.listdir(self.lock):
            if name.endswith(".json"):
                fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=self.lock)
                with os.fdopen(fd, "rb") as record:
                    data = json.load(record)
                yield data
        self.check_identity()

    def write(self, name, record):
        self.check_identity()
        if "/" in name:
            raise ValueError("invalid outbox record name")
        tmp = f".{uuid.uuid4().hex}.tmp"
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        fd = os.open(tmp, flags, 0o600, dir_fd=self.lock)
        try:
            with os.fdopen(fd, "wb") as file:
                os.fchmod(file.fileno(), 0o600)
                file.write(
                    json.dumps(record, ensure_ascii=False, allow_nan=False).encode()
                )
                file.flush()
                os.fsync(file.fileno())
            os.replace(tmp, name + ".json", src_dir_fd=self.lock, dst_dir_fd=self.lock)
        except BaseException:
            os.unlink(tmp, dir_fd=self.lock)
            raise
        try:
            os.fsync(self.lock)
            self.check_identity()
        except OSError:
            # The rename may be durable. Never retry from a stale message index.
            self.uncertain = True
            raise

    def close(self):
        os.close(self.lock)


class Delivery:
    def __init__(self, data):
        self.data = data
        self.write_lock = asyncio.Lock()
        self.intents = {
            str(uuid.uuid5(uuid.UUID(self.key["actionId"]), mid)): mid
            for mid in data.get("guidance", {})
        }
        self.changed = asyncio.Event()
        self.worker = self.client = None
        self.progress = None
        self.pending_reason = None
        self.subscribers = set()
        self.stop_commit = None
        self.retry_stop = None
        self.stop_delay = 1
        self.ready = asyncio.Event()
        self.unsaved_stop_error = None
        if "pending" in data:
            self.ready.set()

    def cancel_stop_retry(self):
        if self.retry_stop:
            self.retry_stop.cancel()
            self.retry_stop = None

    async def stop_decision(self):
        # The new pipe takes over delivery after pending writes settle.
        async with self.write_lock:
            self.cancel_stop_retry()
            return self.stopping()

    def finish(self, worker):
        # A worker exiting is not a Task update. Wake idle subscribers only.
        if self.worker is worker:
            self._wake_waiters()
            for queue in self.subscribers:
                if queue.empty():
                    queue.put_nowait(None)

    def notify(self, progress=None):
        self.progress = progress
        if self.subscribers:
            # Share a snapshot, never the mutable "latest" slot. A lagging
            # stream must reconnect rather than silently skip updates.
            update = self.task(0)
            for queue in tuple(self.subscribers):
                if queue.full():
                    self.subscribers.remove(queue)
                else:
                    queue.put_nowait(update)
        self._wake_waiters()

    def _wake_waiters(self):
        self.changed.set()
        self.changed = asyncio.Event()

    @property
    def key(self):
        return self.data["pending"]["key"]

    def state(self):
        receipt = self.data.get("receipt", {})
        pending = self.data["pending"]
        state = STATES.get(
            receipt.get("status"),
            t.TASK_STATE_WORKING
            if pending.get("admitted") or pending.get("runId")
            else t.TASK_STATE_SUBMITTED,
        )
        if receipt.get("basis") == "attempt_rejected":
            state = t.TASK_STATE_REJECTED
        return state

    @property
    def stop_error(self):
        return self.unsaved_stop_error or self.data.get("stopError")

    def stopping(self):
        return (
            self.data.get("pending", {}).get("stopPending", False)
            and not self.stop_error
            and self.state() not in TERMINAL
        )

    def task(self, history=None, artifacts=True):
        key = self.key
        state = self.state()
        receipt = self.data.get("receipt", {})
        pending = self.data["pending"]
        task = t.Task(
            id=key["actionId"],
            context_id=key["threadId"],
            status=t.TaskStatus(state=state),
        )
        task.status.timestamp.FromNanoseconds(self.data["updated"])
        info = {"stopPending": self.stopping()}
        if receipt.get("status") == "delegated":
            # The root Run settled. This says nothing about downstream work.
            info["runStatus"] = "delegated"
        if self.stop_error:
            info["stopError"] = self.stop_error
            if self.unsaved_stop_error:
                info["stopErrorPersisted"] = False
        if pending.get("runId"):
            info["runId"] = pending["runId"]
        if self.data.get("guidance"):
            info["guidance"] = {
                mid: fact.get("disposition")
                or ("acknowledged" if fact["acknowledged"] else "pending")
                for mid, fact in self.data["guidance"].items()
            }
        if self.pending_reason and state not in TERMINAL:
            info["pendingReason"] = self.pending_reason
        if self.progress:
            info["event"] = self.progress
        for k in ("basis", "toolOutcomesConfirmed", "usage", "outputError"):
            if receipt.get(k) is not None:
                info[k] = receipt[k]
        if receipt.get("error"):
            info["errorCode"] = receipt["error"].get("code", "run_failed")
        task.metadata.update({"astra": info})
        if history is None or history > 0:
            messages = [self.data["message"]]
            messages.extend(
                fact["message"]
                for fact in self.data.get("guidance", {}).values()
                if fact["acknowledged"] and "message" in fact
            )
            for raw in messages[-history:] if history else messages:
                message = ParseDict(raw, t.Message())
                message.context_id, message.task_id = task.context_id, task.id
                task.history.append(message)
        if receipt and receipt.get("artifacts"):
            # Preserve unavailable/unrecorded outcomes without publishing a link.
            info["publications"] = [
                {
                    k: pub[k]
                    for k in ("artifact_type", "recorded", "status", "reason_code")
                    if k in pub
                }
                for pub in receipt["artifacts"]
            ]
            task.metadata.update({"astra": info})
        if artifacts:
            for i, part in enumerate(receipt.get("output") or []):
                if part["type"] == "json":
                    # JSON bytes preserve integers that a protobuf Value would round.
                    output = t.Part(
                        raw=json.dumps(part["value"], ensure_ascii=False).encode(),
                        media_type="application/json",
                    )
                else:
                    output = t.Part(text=part["text"], media_type="text/plain")
                task.artifacts.add(
                    artifact_id=f"{task.id}-answer-{i}", name="Answer", parts=[output]
                )
            for i, pub in enumerate(receipt.get("artifacts") or []):
                if (
                    pub.get("recorded") is True
                    and pub.get("status") == "published"
                    and pub.get("run_id") == pending.get("runId")
                    and pub.get("handle", "").startswith(
                        "artifact://session/explain-analyze/"
                    )
                ):
                    task.artifacts.add(
                        artifact_id=f"{task.id}-report-{i}",
                        name="Report",
                        parts=[
                            t.Part(
                                url=pub["handle"],
                                media_type="application/vnd.astra.report+json",
                            )
                        ],
                    )
        return task


def history_length(params):
    if params.HasField("history_length"):
        if params.history_length < 0:
            raise InvalidParamsError()
        return params.history_length
    return None


class Bridge(RequestHandler):
    def __init__(self, profile, executable, outbox, identity, discovery):
        self.profile, self.executable = profile, executable
        self.outbox = outbox
        self.caps = discovery["capabilities"]
        self.scope = discovery["scope"]
        self.revision = discovery["revision"]
        self.identity = identity
        self.items = {}
        self.contexts = {}
        self.messages = {}
        self.guidance = {}
        self.locks = WeakValueDictionary()
        self.view = InMemoryTaskStore(
            owner_resolver=lambda _: self.identity, use_copying=False
        )
        self.dirty = set()
        self.workers = set()
        self.controls = set()
        self.stop_slot = asyncio.Lock()
        self.identity_slots = asyncio.Semaphore(IDENTITY_CHECK_LIMIT)
        self.stop_identity_slot = asyncio.Semaphore(1)
        self.operations = set()
        self.shutdown = None
        for data in outbox.records():
            if data["identity"] != identity:
                raise PermissionError(
                    "outbox belongs to a different principal or grant"
                )
            entry = Delivery(data)
            self.index(entry)
            for message_id in (data["message"]["messageId"], *data.get("guidance", {})):
                if message_id in self.messages or message_id in self.guidance:
                    raise ValueError("duplicate message identity in outbox")
            self.messages[data["message"]["messageId"]] = entry
            for message_id in data.get("guidance", {}):
                self.guidance[message_id] = entry
        self.identity_executor = ThreadPoolExecutor(
            max_workers=IDENTITY_CHECK_LIMIT + 1, thread_name_prefix="a2a-identity"
        )

    def index(self, item):
        key = item.key["actionId"]
        self.items[key] = item
        self.dirty.add(key)
        active = self.contexts.setdefault(item.key["threadId"], set())
        if item.state() in TERMINAL:
            active.discard(key)
        else:
            active.add(key)

    async def store(self, item, *, stop=False, guidance=None, **changes):
        # Merge concurrent controls with the last committed record. Only this
        # action waits on its fsync, and cancellation cannot overtake the write.
        async with item.write_lock:
            old = item.data
            if item.unsaved_stop_error:
                changes.setdefault("stopError", item.unsaved_stop_error)
            if stop:
                if item.state() in TERMINAL:
                    raise TaskNotCancelableError()
                changes["pending"] = dict(old["pending"], stopPending=True)
                changes["stopError"] = None
            if "pending" in changes and "pending" in old:
                changes["pending"]["stopPending"] |= old["pending"]["stopPending"]
            if guidance:
                mid, patch = guidance
                facts = old.get("guidance", {})
                previous = facts.get(mid, {})
                fact = {**previous, **patch}
                # Persist history in first-confirmation order, including retries.
                ordered = facts.copy()
                if fact["acknowledged"] and not previous.get("acknowledged"):
                    ordered.pop(mid, None)
                ordered[mid] = fact
                changes["guidance"] = ordered
            if not item.unsaved_stop_error and all(
                old.get(k) == v for k, v in changes.items()
            ):
                return False
            data = dict(old, **changes, updated=time.time_ns())
            if data.get("receipt") is None:
                data.pop("receipt", None)
            key = data["pending"]["key"]["actionId"]
            # A timeout and shutdown can both cancel the owner. The executor
            # cannot cancel a running rename, so retain both locks until it ends.
            write = asyncio.get_running_loop().run_in_executor(
                None, self.outbox.write, key, data
            )
            _, cancelled = await _finish_owned(write)
            item.unsaved_stop_error = None
            item.data = data
            if "receipt" in changes:
                item.pending_reason = None
            self.index(item)
            if guidance:
                self.guidance[mid] = item
                item.intents[str(uuid.uuid5(uuid.UUID(key), mid))] = mid
            item.notify()
            if cancelled:
                raise cancelled
            return True

    async def check_open(self, *, stop=False):
        if self.shutdown is not None or self.outbox.uncertain:
            raise InternalError(message="Delivery store unavailable")
        # Reserve an independent bounded lane for Stop so a stalled ordinary
        # check cannot prevent an interrupt from reaching the outbox.
        slot = self.stop_identity_slot if stop else self.identity_slots
        await slot.acquire()
        try:
            if self.shutdown is not None or self.outbox.uncertain:
                raise InternalError(message="Delivery store unavailable")
            check = self._track(self._check_identity())
        except BaseException:
            slot.release()
            raise
        # The check owns the slot until its thread completes, even when the
        # HTTP waiter is cancelled. Waiters that cancel cannot queue threads.
        check.add_done_callback(lambda _: slot.release())
        try:
            await asyncio.shield(check)
        except OSError:
            raise InternalError(message="Delivery store unavailable") from None
        if self.shutdown is not None or self.outbox.uncertain:
            raise InternalError(message="Delivery store unavailable")

    async def _check_identity(self):
        await asyncio.get_running_loop().run_in_executor(
            self.identity_executor, self.outbox.check_identity
        )

    async def owned(self, operation, *args):
        # Disconnecting cancels only the HTTP waiter, never the submission.
        await self.check_open()
        return await asyncio.shield(self._track(operation(*args)))

    def _track(self, operation):
        task = asyncio.create_task(operation)
        self.operations.add(task)

        def finished(done):
            self.operations.discard(done)
            if not done.cancelled():
                done.exception()  # Observe failures even after HTTP disconnect.

        task.add_done_callback(finished)
        return task

    async def lookup(self, params, *, stop=False):
        await self.check_open(stop=stop)
        if params.tenant or params.id not in self.items:
            raise TaskNotFoundError()
        return self.items[params.id]

    def follow(self, item, request=None, thread=None, *, best_effort=False):
        if item.worker and not item.worker.done():
            return
        if "receipt" in item.data and item.state() in TERMINAL:
            return
        if item.stopping():
            pool = self.controls
            item.worker = asyncio.create_task(self._stop_detached(item))
        else:
            if len(self.workers) >= 16:
                if best_effort:
                    return
                raise InternalError(message="Too many active sessions")
            pool = self.workers
            item.worker = asyncio.create_task(self._drive(item, request, thread))
            item.worker.add_done_callback(lambda _: self._recover_stop(item))
        pool.add(item.worker)
        item.worker.add_done_callback(pool.discard)
        item.worker.add_done_callback(item.finish)

    def _recover_stop(self, item):
        # Never replay a start, or cancel work for which no Stop was committed.
        if self.shutdown is None and not self.outbox.uncertain and item.stopping():
            self.follow(item)

    async def _stop_detached(self, item):
        # Bound time holding the shared control pipe. Back off outside the lock
        # so a slow Server cannot indefinitely block other cancellations.
        delay = 1
        while item.stopping() and self.shutdown is None and not self.outbox.uncertain:
            async with self.stop_slot:
                try:
                    async with asyncio.timeout(STOP_ATTEMPT):
                        await self._drive(item, None, None)
                except TimeoutError:
                    pass
            if not item.stopping():
                return
            await asyncio.sleep(delay)
            delay = min(30, delay * 2)

    async def _drive(self, item, request, thread):
        async def save(pending):
            if (
                pending["key"]["actionScope"] != self.scope
                or pending["revision"] != self.revision
            ):
                raise PermissionError("grant changed")
            await self.store(item, pending=pending)
            item.ready.set()

        async def event(frame):
            method = frame["method"]
            params = frame["params"]
            if method == "turn/status" and params.get("status") == "resumed":
                # Observation can replay earlier pause/resume cycles of this Run.
                receipt = item.data.get("receipt", {})
                index = params.get("eventIndex")
                if (
                    receipt.get("status") == "paused"
                    and params.get("runId")
                    and params["runId"] == receipt.get("runId")
                    and type(index) is int
                    and index > receipt.get("eventIndex", -1)
                ):
                    await self.store(item, receipt=None)
                return
            if method in ("turn/userIntentApplied", "turn/userIntentReturned"):
                mid = item.intents.get(frame["params"]["intentId"])
                if mid is not None:
                    disposition = (
                        "applied" if method == "turn/userIntentApplied" else "returned"
                    )
                    await self.store(
                        item,
                        guidance=(
                            mid,
                            {"acknowledged": True, "disposition": disposition},
                        ),
                    )
            elif method in (
                "turn/admitted",
                "turn/runBound",
                "turn/status",
                "item/started",
                "item/completed",
                "turn/artifactPublication",
            ):
                item.notify(frame["method"])

        client = item.client = Client(self.profile, save, executable=self.executable)
        try:
            result = await client.run(
                request,
                pending=item.data.get("pending"),
                thread=thread,
                event=event,
                _stop_decision=item.stop_decision,
            )
            if "pending" in result:
                # Observation diagnostics do not change the durable action.
                item.pending_reason = result["reason"]
                item.notify()
            else:
                await self.store(item, receipt=result)
        except Rejected as exc:
            if item.stopping() and exc.method in ("initialize", "turn/interrupt"):
                await self._stop_rejected(item, exc)
                return
            # Only a definite rejection of the initial RPC can close this attempt.
            code = exc.error.get("data", {}).get("code")
            if (
                exc.method == "turn/start"
                and request is not None
                and "pending" in item.data
                and not item.data["pending"]["admitted"]
                and code
                in {
                    "invalid_params",
                    "scope_denied",
                    "unsupported_input",
                    "artifact_unavailable",
                    "artifact_too_large",
                    "unsupported_output_schema",
                    "turn_conflict",
                    "credentials_busy",
                    "credentials_unavailable",
                }
            ):
                receipt = {
                    "status": "rejected",
                    "basis": "attempt_rejected",
                    "error": {"code": code},
                }
                try:
                    await self.store(item, receipt=receipt)
                except OSError:
                    pass
        except (OSError, ValueError, KeyError, TimeoutError):
            # Lost transports must leave the original key available for observation.
            pass
        finally:
            item.cancel_stop_retry()
            item.client = None
            item.ready.set()

    async def submit(self, params):
        if params.tenant:
            raise InvalidParamsError()
        validate_proto_required_fields(params)
        message = params.message
        request = turn_request(params, self.caps)
        history_length(params.configuration)
        fingerprint = digest(
            hashlib.sha256(message.SerializeToString(deterministic=True)).digest()
            + params.metadata.SerializeToString(deterministic=True)
        )

        # Serialize duplicates and continuations only. Independent sessions
        # can bind while another subprocess is waiting on the Server.
        def lock(key):
            return self.locks.setdefault(key, asyncio.Lock())

        target = nullcontext()
        if message.task_id:
            target = lock(("task", message.task_id))
        elif message.context_id:
            target = lock(("context", message.context_id))
        async with lock(("message", message.message_id)), target:
            old = self.messages.get(message.message_id)
            if old:
                if old.data["fingerprint"] != fingerprint:
                    raise InvalidParamsError(
                        message="messageId conflicts with a previous request"
                    )
                # Keep the original ID available even when observation is full.
                self.follow(old, best_effort=True)
                return old
            prior = self.guidance.get(message.message_id)
            if prior:
                entry = prior
                fact = entry.data["guidance"][message.message_id]
                if fact["fingerprint"] != fingerprint:
                    raise InvalidParamsError(message="Conflicting guidance identity")
                if fact["acknowledged"]:
                    return entry
            if message.task_id:
                item = self.items.get(message.task_id)
                if not item or (
                    message.context_id and message.context_id != item.key["threadId"]
                ):
                    raise TaskNotFoundError()
                if (
                    not item.client
                    or not item.client.current
                    or "turn/guide" not in self.caps["methods"]
                    or len(request["input"]) != 1
                    or request["input"][0]["type"] != "text"
                    or set(request) != {"input", "permissionMode"}
                ):
                    raise UnsupportedOperationError()
                mid = message.message_id
                intent = str(uuid.uuid5(uuid.UUID(message.task_id), mid))
                if not prior:
                    await self.store(
                        item,
                        guidance=(
                            mid,
                            {
                                "fingerprint": fingerprint,
                                "acknowledged": False,
                                "message": MessageToDict(message),
                            },
                        ),
                    )
                client = item.client
                if not client or not client.current:
                    raise UnsupportedOperationError()
                try:
                    reply = await client.guide(request["input"][0]["text"], intent)
                    if reply.get("intentId") != intent:
                        raise InvalidParamsError(message="Guidance identity mismatch")
                except (Rejected, OSError, TimeoutError) as exc:
                    if item.data["guidance"][mid].get("disposition"):
                        return item
                    raise InvalidParamsError(
                        message="Guidance was not confirmed"
                    ) from exc
                await self.store(item, guidance=(mid, {"acknowledged": True}))
                return item
            if message.context_id:
                active = self.contexts.get(message.context_id)
                if active is None:
                    raise TaskNotFoundError()
                if active:
                    raise InvalidParamsError(message="A task already owns this context")
            item = Delivery(
                {
                    "identity": self.identity,
                    "message": MessageToDict(message),
                    "fingerprint": fingerprint,
                }
            )
            self.follow(item, request, message.context_id or None)
            self.messages[message.message_id] = item
            await item.ready.wait()
            if "pending" not in item.data:
                self.messages.pop(message.message_id, None)
                raise InternalError(message="Unable to bind a session")
            return item

    async def on_message_send(self, params, context):
        item = await self.owned(self.submit, params)
        if not params.configuration.return_immediately:
            if item.worker:
                try:
                    await asyncio.shield(item.worker)
                except asyncio.CancelledError:
                    if self.shutdown is None:
                        raise
            if item.state() in (t.TASK_STATE_SUBMITTED, t.TASK_STATE_WORKING):
                detail = {"taskId": item.key["actionId"], "retryable": "true"}
                if item.pending_reason:
                    detail["pendingReason"] = item.pending_reason
                raise InternalError(
                    message="Observation ended before completion. Resume with GetTask.",
                    data=detail,
                )
        return item.task(history_length(params.configuration))

    async def on_get_task(self, params, context):
        item = await self.lookup(params)
        length = history_length(params)
        self.follow(item, best_effort=True)
        return item.task(length)

    async def on_list_tasks(self, params, context):
        await self.check_open()
        if params.tenant or (
            params.HasField("page_size") and not 1 <= params.page_size <= 100
        ):
            raise InvalidParamsError()
        length = history_length(params)
        # Keep SDK cursor/filter semantics, projecting payloads only for this page.
        for key in tuple(self.dirty):
            item = self.items[key]
            summary = item.task(0, False)
            summary.ClearField("metadata")
            await self.view.save(summary, context)
            self.dirty.discard(key)
        page = await self.view.list(params, context)
        for task in page.tasks:
            task.CopyFrom(
                self.items[task.id].task(length or 0, params.include_artifacts)
            )
        return page

    async def on_cancel_task(self, params, context):
        committed = False
        try:
            async with asyncio.timeout(STOP_WAIT):
                item = await self.lookup(params, stop=True)
                if (
                    "turn/interrupt" not in self.caps["methods"]
                    or item.state() in TERMINAL
                ):
                    raise TaskNotCancelableError()
                committed = item.stopping()
                if not committed:
                    # HTTP timeouts detach waiters, not the shared commit.
                    if item.stop_commit is None:
                        item.stop_commit = self._track(self.deliver_stop(item))
                    await asyncio.shield(item.stop_commit)
                    committed = True
                elif item.retry_stop:
                    self._retry_interrupt(item)
                else:
                    self.follow(item)
                while item.stopping() and item.worker and not item.worker.done():
                    await item.changed.wait()
        except TimeoutError:
            if not committed:
                raise InternalError(
                    message="Stop commit unconfirmed. Check GetTask before retrying.",
                    data={"taskId": params.id, "retryable": "true"},
                ) from None
        result = item.task()
        if (
            result.status.state in TERMINAL
            and result.status.state != t.TASK_STATE_CANCELED
        ):
            raise TaskNotCancelableError(message="Stop was not confirmed")
        return result

    async def deliver_stop(self, item):
        try:
            committed = await self.store(item, stop=True)
        except OSError:
            uncertain = self.outbox.uncertain
            raise InternalError(
                message=(
                    "Stop commit uncertain. Reopen the delivery store before retrying."
                    if uncertain
                    else "Unable to save Stop. Retry after restoring storage."
                ),
                data={
                    "taskId": item.key["actionId"],
                    "retryable": "false" if uncertain else "true",
                },
            ) from None
        finally:
            item.stop_commit = None
        if not committed or item.worker in self.controls:
            return
        if item.client and item.client.current and item.client.proc:
            # The HTTP confirmation window must not wait on an RPC timeout.
            self._track(self._interrupt(item, item.client.proc))
        else:
            self.follow(item)

    def _retry_interrupt(self, item):
        item.cancel_stop_retry()
        if (
            item.stopping()
            and item.client
            and self.shutdown is None
            and not self.outbox.uncertain
        ):
            self._track(self._interrupt(item, item.client.proc))

    async def _stop_rejected(self, item, exc):
        detail = exc.error.get("data", {})
        code = detail.get("code") or "control_rejected"
        if detail.get("retryable") is True or code == "credentials_unavailable":
            return False
        # Preserve the committed intent, but only an explicit CancelTask
        # may rearm it. Observation remains available after restart.
        if item.stopping():
            try:
                await self.store(item, stopError=code)
            except OSError:
                # Block replay before yielding to reconnecting readers. The
                # next commit or orderly shutdown retries only the local write.
                item.unsaved_stop_error = code
                item.notify()
        return True

    async def _interrupt(self, item, pipe):
        # A Client survives reconnects. A live retry belongs to one pipe only.
        client = item.client
        if not pipe or not client or client.proc is not pipe or not client.current:
            return
        try:
            await client.interrupt()
        except (Rejected, OSError, TimeoutError) as exc:
            if isinstance(exc, Rejected) and await self._stop_rejected(item, exc):
                return
            # Only the live pipe retries here. Detachment transfers ownership
            # to the existing durable Stop recovery path.
            if (
                client.proc is pipe
                and item.client is client
                and item.stopping()
                and self.shutdown is None
            ):
                item.retry_stop = asyncio.get_running_loop().call_later(
                    item.stop_delay, self._retry_interrupt, item
                )
                item.stop_delay = min(30, item.stop_delay * 2)

    async def stream(self, item, length):
        current = item.task(length)
        if current.status.state in TERMINAL or not item.worker or item.worker.done():
            yield current
            return
        queue = asyncio.Queue(maxsize=64)
        item.subscribers.add(queue)
        try:
            yield current
            while not queue.empty() or (item.worker and not item.worker.done()):
                if queue not in item.subscribers:
                    raise InternalError(message="Stream fell behind. Subscribe again.")
                task = await queue.get()
                if task is None:
                    return
                for artifact in task.artifacts:
                    yield t.TaskArtifactUpdateEvent(
                        task_id=task.id,
                        context_id=task.context_id,
                        artifact=artifact,
                        last_chunk=True,
                    )
                yield t.TaskStatusUpdateEvent(
                    task_id=task.id,
                    context_id=task.context_id,
                    status=task.status,
                    metadata=task.metadata,
                )
                if task.status.state in TERMINAL:
                    return
        finally:
            item.subscribers.discard(queue)

    async def on_message_send_stream(self, params, context):
        item = await self.owned(self.submit, params)
        async for event in self.stream(item, history_length(params.configuration)):
            yield event

    async def on_subscribe_to_task(self, params, context):
        item = await self.lookup(params)
        if item.state() in TERMINAL:
            raise UnsupportedOperationError(message="Task already finished")
        self.follow(item)
        async for event in self.stream(item, None):
            yield event

    async def on_get_extended_agent_card(self, params, context):
        raise UnsupportedOperationError()

    async def on_create_task_push_notification_config(self, params, context):
        raise PushNotificationNotSupportedError()

    on_get_task_push_notification_config = on_create_task_push_notification_config
    on_delete_task_push_notification_config = on_create_task_push_notification_config
    on_list_task_push_notification_configs = on_create_task_push_notification_config

    def begin_shutdown(self):
        if self.shutdown is None:
            self.shutdown = asyncio.create_task(self._drain())

    async def close(self):
        self.begin_shutdown()
        _, cancelled = await _finish_owned(self.shutdown)
        if cancelled:
            raise cancelled

    async def _drain(self):
        # No new operations can enter. Existing ones may still launch a worker.
        while self.operations:
            await asyncio.gather(*self.operations, return_exceptions=True)
        workers = tuple(self.workers | self.controls)
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        failures = []
        try:
            for item in self.items.values():
                if item.unsaved_stop_error:
                    try:
                        await self.store(item)
                    except OSError as exc:
                        failures.append(exc)
        finally:
            try:
                self.outbox.close()
            finally:
                self.identity_executor.shutdown(wait=False)
        if failures:
            raise ExceptionGroup("Failed to persist Stop rejections", failures)


def rpc_decimal(token):
    try:
        return Decimal(token)
    except InvalidOperation:
        # An exponent outside Decimal's range still needs the original RPC ID.
        return Decimal("NaN")


def exact_rpc_numbers(value):
    """Check the original JSON before protobuf Struct rounds message metadata."""
    if isinstance(value, dict):
        return all(map(exact_rpc_numbers, value.values()))
    if isinstance(value, list):
        return all(map(exact_rpc_numbers, value))
    if isinstance(value, Decimal):
        number = float(value)
        return abs(number) <= MAX_SAFE_INTEGER and Decimal(str(number)) == value
    return type(value) is not int or abs(value) <= MAX_SAFE_INTEGER


def inspect_rpc(body):
    # Leave malformed envelopes to the SDK. Never retain a second copy of
    # message content for the lifetime of an SSE subscription.
    try:
        envelope = json.loads(body, parse_float=rpc_decimal, parse_constant=Decimal)
    except (ValueError, RecursionError):
        return None, None
    if not isinstance(envelope, dict):
        return None, None
    method = envelope.get("method")
    if method not in ("SendMessage", "SendStreamingMessage"):
        return method, None
    try:
        if exact_rpc_numbers(envelope.get("params")):
            return method, None
    except RecursionError:
        pass
    request_id = envelope.get("id")
    error = InvalidParamsError(message="Invalid or imprecise numeric parameters")
    return method, build_error_response(
        request_id if type(request_id) in (int, str) else None, error
    )


class AuthenticatedRPC:
    """Only discovery is public. Bound the body before SDK JSON decoding."""

    def __init__(self, app, token):
        self.app = app
        self.authorization = b"Bearer " + token.encode("ascii")
        self.active = 0

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] == "/.well-known/agent-card.json":
            return await self.app(scope, receive, send)
        auth = [v for k, v in scope["headers"] if k.lower() == b"authorization"]
        if len(auth) != 1 or not hmac.compare_digest(auth[0], self.authorization):
            return await Response(
                status_code=401, headers={"WWW-Authenticate": "Bearer"}
            )(scope, receive, send)
        body = bytearray()
        while True:
            frame = await receive()
            if frame["type"] == "http.disconnect":
                return
            body.extend(frame.get("body", b""))
            if len(body) > LIMIT:
                return await Response(status_code=413)(scope, receive, send)
            if not frame.get("more_body"):
                break
        method, error = inspect_rpc(body)
        if self.active >= HTTP_LIMIT - CONTROL_RESERVE and method not in (
            "CancelTask",
            "GetTask",
            "ListTasks",
        ):
            return await Response(
                status_code=503, headers={"Retry-After": "1", "Connection": "close"}
            )(scope, receive, send)
        if error is not None:
            return await JSONResponse(error)(scope, receive, send)
        first = True

        async def replay():
            nonlocal first
            if first:
                first = False
                return {"type": "http.request", "body": bytes(body), "more_body": False}
            return await receive()

        self.active += 1
        try:
            await self.app(scope, replay, send)
        finally:
            self.active -= 1


async def build_app(profile, directory, token, *, executable="astra", port=8765):
    if not 1 <= port <= 65535:
        raise ValueError("invalid listen port")
    if (
        len(token) < 32
        or not token.isascii()
        or not token.isprintable()
        or any(c.isspace() for c in token)
    ):
        raise ValueError(
            "set ASTRA_A2A_TOKEN to a private random bearer of at least 32 characters"
        )
    probe = Client(profile, None, executable=executable)
    discovery = await probe.discover()
    caps = discovery["capabilities"]
    if not {"thread/start", "turn/start", "turn/observe", "turn/interrupt"}.issubset(
        caps["methods"]
    ):
        raise ValueError(
            "the A2A grant must support creation, observation and interrupt"
        )
    card = agent_card(f"http://127.0.0.1:{port}/a2a", caps)
    identity = digest(
        json.dumps(
            [profile, discovery, digest(token.encode())], sort_keys=True
        ).encode()
    )
    outbox = Outbox(directory)
    try:
        handler = Bridge(profile, executable, outbox, identity, discovery)
    except Exception:
        outbox.close()
        raise

    @asynccontextmanager
    async def lifespan(app):
        try:
            for item in handler.items.values():
                handler._recover_stop(item)
            yield
        finally:
            await handler.close()

    app = Starlette(
        routes=[
            *create_agent_card_routes(card),
            *create_jsonrpc_routes(handler, "/a2a"),
        ],
        lifespan=lifespan,
    )
    app.add_middleware(AuthenticatedRPC, token=token)
    app.state.bridge = handler
    return app


def build_server(app, port):
    import uvicorn

    class BridgeServer(uvicorn.Server):
        async def shutdown(self, sockets=None):
            # Uvicorn waits for HTTP handlers before lifespan shutdown.
            # Release blocking waiters now. Lifespan awaits the same drain.
            app.state.bridge.begin_shutdown()
            await super().shutdown(sockets)

    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=port,
        access_log=False,
        proxy_headers=False,
        ws="none",
        limit_concurrency=HTTP_LIMIT,
        timeout_graceful_shutdown=10,
    )
    return BridgeServer(config)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--caller-profile", required=True)
    parser.add_argument("--outbox", required=True, type=Path)
    parser.add_argument("--executable", default="astra")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    token = os.environ.pop("ASTRA_A2A_TOKEN", "")
    app = await build_app(
        args.caller_profile,
        args.outbox,
        token,
        executable=args.executable,
        port=args.port,
    )
    await build_server(app, args.port).serve()


if __name__ == "__main__":
    asyncio.run(main())
