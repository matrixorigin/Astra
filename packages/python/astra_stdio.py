"""Async Astra stdio v1 client. Python 3.11+, no third-party dependencies."""

import asyncio
import json
import uuid
from collections import deque
from copy import deepcopy

LIMIT = 8 * 1024 * 1024
# The CLI drains native refresh settlement for up to 20s after stdin EOF.
_SHUTDOWN_GRACE_SECONDS = 22


async def _finish_owned(future):
    """Take ownership of the result before propagating any caller cancellation."""
    cancelled = None
    while not future.done():
        try:
            await asyncio.shield(future)
        except asyncio.CancelledError as exc:
            cancelled = exc
    return future.result(), cancelled


class _PipeLoss(ConnectionError):
    """Only subprocess transport failures are eligible for reattachment."""


def _replaces_preview(frame):
    return frame["method"] == "item/agentMessage/snapshot" or (
        frame["method"] == "item/completed"
        and frame["params"].get("item", {}).get("type") == "agentMessage"
    )


def _validate_receipt(record, receipt):
    basis, status, run = (receipt.get(k) for k in ("basis", "status", "runId"))
    if basis == "run":
        if (
            isinstance(run, str)
            and run.strip()
            and record.get("runId", run) == run
            and status in ("completed", "failed", "cancelled", "delegated", "paused")
        ):
            return
    elif not record["admitted"] and not record.get("runId") and "runId" not in receipt:
        if (basis, status) in (
            ("attempt_rejected", "failed"),
            ("stopped_before_admission", "cancelled"),
        ):
            return
    raise ValueError("contradictory receipt")


class Rejected(Exception):
    def __init__(self, method, error):
        self.method = method
        self.error = error
        super().__init__(error["message"])


class Client:
    """One attachment per instance. save(record) must durably commit before returning."""

    def __init__(self, profile, save, *, executable="astra", approve=None):
        self.profile, self.save = profile, save
        self.executable, self.approve = executable, approve
        self.proc = self.reader = self.current = None
        self._saving = asyncio.Lock()
        self.replies = {}

    async def _save(self, record, **changes):
        async with self._saving:
            await self.save(deepcopy({**record, **changes}))
            record.update(changes)

    async def close(self):
        if not self.proc:
            return
        # A cancellation during shutdown must not abandon the child or a
        # concurrent Stop commit when this client is reused.
        _, cancelled = await _finish_owned(asyncio.create_task(self._reap()))
        if cancelled:
            raise cancelled

    async def _reap(self):
        self.closing = True
        for prompt in self.prompts.values():
            prompt.cancel()
        self.prompts.clear()
        self.space.set()
        self.proc.stdin.close()
        try:
            await asyncio.wait_for(self.proc.wait(), _SHUTDOWN_GRACE_SECONDS)
        except TimeoutError:
            if self.proc.returncode is None:
                self.proc.kill()
            await self.proc.wait()
        await self.reader
        async with self._saving:
            self.proc = None

    async def _enqueue(self, frame, size):
        method = frame["method"]
        tail = self.queue[-1] if self.queue else None
        if method == "item/agentMessage/delta":
            if self.preview_gap or self.queued_bytes + size > LIMIT:
                self.preview_gap = True
                return
            if tail and tail[0]["method"] == method and tail[1] + size <= 65536:
                prev = tail[0]["params"]
                if all(
                    prev.get(k) == frame["params"].get(k)
                    for k in (
                        "requestId",
                        "threadId",
                        "actionId",
                        "runId",
                        "model_item_id",
                    )
                ):
                    prev["delta"] += frame["params"]["delta"]
                    tail[1] += size
                    self.queued_bytes += size
                    return
            if len(self.queue) >= 24:
                self.preview_gap = True
                return
        elif method == "turn/status" and tail and tail[0] == frame:
            return

        # Evict queued previews before pausing the single producer. Required
        # notifications stay ordered, even when the burst exceeds the queue.
        if len(self.queue) >= 32 or self.queued_bytes + size > 2 * LIMIT:
            if self.previews:
                # A retained snapshot repairs only deltas preceding it.
                for queued, _ in reversed(self.queue):
                    if _replaces_preview(queued):
                        break
                    if queued["method"] == "item/agentMessage/delta":
                        self.preview_gap = True
                        break
                self.queue = deque(
                    entry
                    for entry in self.queue
                    if entry[0]["method"] != "item/agentMessage/delta"
                )
                self.previews = 0
                self.queued_bytes = sum(entry[1] for entry in self.queue)
            while len(self.queue) >= 32 or self.queued_bytes + size > 2 * LIMIT:
                # A callback may be waiting for a reply behind this burst.
                # Read ahead only within hard limits, then recover by key.
                if self.replies:
                    if len(self.queue) >= 2048 or self.queued_bytes + size > 2 * LIMIT:
                        raise _PipeLoss("control backlog exceeded")
                    break
                self.space.clear()
                await self.space.wait()
                if self.closing:
                    return
        if _replaces_preview(frame):
            self.preview_gap = False
        if method == "item/agentMessage/delta":
            self.previews += 1
        self.queue.append([frame, size])
        self.queued_bytes += size
        self.available.set()

    def _prompt(self, approval):
        aid = approval["id"]
        if aid in self.prompts or len(self.prompts) >= 32:
            raise _PipeLoss("invalid approval backlog")

        async def decide():
            return self.approve and await self.approve(deepcopy(approval))

        task = asyncio.create_task(decide())
        self.prompts[aid] = task
        available = self.available

        def finished(done):
            if not done.cancelled():
                done.exception()  # Retrieve late failures even after closure.
            available.set()

        task.add_done_callback(finished)

    async def _respond(self, aid, allow):
        params = dict(
            self.current["key"],
            approvalId=aid,
            decision="allow_once" if allow is True else "deny",
        )
        await self._control("approval/respond", params)

    async def _control(self, method, params):
        # Retry only explicit pre-delivery contention on this exact pipe.
        proc = self.proc
        for attempt in range(3):
            if self.proc is not proc:
                raise _PipeLoss("attachment closed during control")
            try:
                return await self._rpc(method, params)
            except Rejected as exc:
                data = exc.error.get("data", {})
                if (
                    method == "approval/respond"
                    and data.get("code") == "approval_closed"
                ):
                    return
                if (
                    data.get("code") != "credentials_busy"
                    or data.get("retryable") is not True
                    or attempt == 2
                ):
                    raise
                await asyncio.sleep(0.1 * 2**attempt)

    async def _next(self):
        # Only user decisions run concurrently. Keep RPCs on the consumer.
        while True:
            ready = next(
                (aid for aid, task in self.prompts.items() if task.done()), None
            )
            if ready is not None:
                await self._respond(ready, self.prompts.pop(ready).result())
                continue
            if self.queue:
                break
            if self.reader.done():
                raise _PipeLoss("stdio closed")
            self.available.clear()
            await self.available.wait()
        frame, size = self.queue.popleft()
        if frame["method"] == "item/agentMessage/delta":
            self.previews -= 1
        self.queued_bytes -= size
        self.space.set()
        return frame

    async def _read(self):
        try:
            while raw := await self.proc.stdout.readline():
                if len(raw) > LIMIT + 1 or not raw.endswith(b"\n"):
                    break
                frame = json.loads(raw.decode("utf8"))
                if frame["jsonrpc"] != "2.0":
                    break
                if "id" in frame:
                    reply = self.replies.pop(frame["id"])
                    if not reply.done():
                        reply.set_result(frame)
                elif not self.closing and frame["method"] != "thread/started":
                    await self._enqueue(frame, len(raw) - 1)
        except (ValueError, KeyError, OSError, TypeError):
            pass
        finally:
            for reply in self.replies.values():
                if not reply.done():
                    reply.set_exception(_PipeLoss("stdio closed"))
            self.replies.clear()
            if not self.closing and self.proc.returncode is None:
                self.proc.kill()
            self.available.set()

    @staticmethod
    def _encode(method, params, rid):
        data = json.dumps(
            {"jsonrpc": "2.0", "id": rid, "method": method, "params": params},
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
        if len(data) > LIMIT:
            raise ValueError("frame too large")
        return data

    async def _rpc(self, method, params):
        rid = str(uuid.uuid4())
        return await self._send(method, rid, self._encode(method, params, rid))

    async def _send(self, method, rid, data):
        if self.reader.done():
            raise _PipeLoss("stdio closed")
        reply = asyncio.get_running_loop().create_future()
        self.replies[rid] = reply
        self.space.set()
        try:
            async with asyncio.timeout(30):
                self.proc.stdin.write(data + b"\n")
                await self.proc.stdin.drain()
                frame = await reply
        except (ConnectionError, TimeoutError) as exc:
            raise _PipeLoss("stdio request interrupted") from exc
        finally:
            self.replies.pop(rid, None)
        if "error" in frame:
            raise Rejected(method, frame["error"])
        return frame["result"]

    async def _open(self, thread=None):
        args = ["serve", "stdio", "--caller-profile", self.profile]
        if thread:
            args += ["--bound-thread", thread]
        self.queue = deque()
        self.prompts = {}
        self.queued_bytes = 0
        self.previews = 0
        self.space = asyncio.Event()
        self.available = asyncio.Event()
        self.closing = False
        self.preview_gap = False
        # If cancelled during spawn, first acquire the child so the caller's
        # finally block can close and reap it.
        spawn = asyncio.create_task(
            asyncio.create_subprocess_exec(
                self.executable,
                *args,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                limit=LIMIT,
            )
        )
        self.proc, cancelled = await _finish_owned(spawn)
        self.reader = asyncio.create_task(self._read())
        if cancelled:
            raise cancelled
        hello = await self._rpc(
            "initialize", {"protocolVersion": "1", "approvals": bool(self.approve)}
        )
        if hello["protocolVersion"] != "1" or not hello["actionScope"]:
            raise ValueError("unexpected protocol or scope")
        self.revision = hello["callerRevision"]
        self.capabilities = hello["capabilities"]
        if "turn/observe" not in self.capabilities["methods"]:
            raise ValueError("observation unavailable")
        return hello["actionScope"]

    async def discover(self):
        """Read negotiated capabilities without creating a Session."""
        if self.current is not None or self.proc:
            raise ValueError("busy")
        self.current = {}
        try:
            scope = await self._open()
            return {
                "scope": scope,
                "revision": self.revision,
                "capabilities": self.capabilities,
            }
        finally:
            try:
                await self.close()
            finally:
                self.current = None

    async def interrupt(self):
        record = self.current
        if not record:
            raise ValueError("no attachment")
        proc = self.proc
        await self._save(record, stopPending=True)
        if self.proc is not proc or self.current is not record:
            raise _PipeLoss("attachment closed during Stop")
        return await self._control("turn/interrupt", record["key"])

    async def guide(self, text, intent_id, run_id=None):
        params = dict(self.current["key"], text=text, intentId=intent_id)
        if run_id is not None:
            params["runId"] = run_id
        return await self._rpc("turn/guide", params)

    async def run(
        self,
        request=None,
        *,
        pending=None,
        thread=None,
        event=None,
        retries=2,
        stop_requested=None,
        _stop_decision=None,
    ):
        """Submit once or recover a saved record. Run as a task to guide or interrupt."""
        if self.current is not None or (request is None) == (pending is None):
            raise ValueError(
                "expected one new request or pending record on an idle client"
            )
        if not 0 <= retries <= 6:
            raise ValueError("expected 0 to 6 retries")
        request = deepcopy(request)
        record = deepcopy(pending)
        self.current = {}
        reason = "pipe_lost"

        async def capture_stop():
            if (
                stop_requested is not None
                and stop_requested.is_set()
                and not record["stopPending"]
            ):
                await self._save(record, stopPending=True)

        try:
            for attempt in range(retries + 1):
                try:
                    if record is None:
                        scope = await self._open(thread)
                        if "turn/start" not in self.capabilities["methods"]:
                            raise ValueError("execution unavailable")
                        args = {"actionScope": scope}
                        if thread:
                            args["threadId"] = thread
                        bound = await self._rpc(
                            "thread/resume" if thread else "thread/start", args
                        )
                        key = {
                            "actionScope": scope,
                            "threadId": bound["threadId"],
                            "actionId": str(uuid.uuid4()),
                        }
                        if thread and bound["threadId"] != thread:
                            raise ValueError("thread changed")
                        initial = {
                            "profile": self.profile,
                            "revision": self.revision,
                            "key": key,
                            "request": request,
                            "admitted": False,
                            "stopPending": False,
                        }
                        method, params = "turn/start", {**initial["request"], **key}
                    else:
                        key = record["key"]
                        if record["profile"] != self.profile:
                            raise ValueError("authority changed")
                        try:
                            scope = await self._open(key["threadId"])
                        except _PipeLoss:
                            raise
                        except (ConnectionError, TimeoutError) as exc:
                            raise _PipeLoss("reattachment interrupted") from exc
                        finally:
                            await capture_stop()
                        if (
                            scope != key["actionScope"]
                            or self.revision != record["revision"]
                        ):
                            raise ValueError("authority changed")
                        async with self._saving:
                            # The bridge reconciles rejected Stops in its outbox.
                            if _stop_decision is not None:
                                record["stopPending"] = await _stop_decision()
                            method = (
                                "turn/interrupt"
                                if record["stopPending"]
                                else "turn/observe"
                            )
                        params = key.copy()
                        if "outputSchema" in record["request"]:
                            params["outputSchema"] = record["request"]["outputSchema"]
                    rid = str(uuid.uuid4())
                    data = self._encode(method, params, rid)
                    if record is None:
                        await self._save(initial)
                        record = initial
                    self.current = record
                    receipt = await self._send(method, rid, data)
                    del data
                    if (
                        receipt["requestId"],
                        receipt["threadId"],
                        receipt["actionId"],
                    ) != (rid, key["threadId"], key["actionId"]):
                        raise ValueError("attachment changed")
                    while True:
                        frame = await self._next()
                        p = frame["params"]
                        if (p["requestId"], p["threadId"], p["actionId"]) != (
                            rid,
                            key["threadId"],
                            key["actionId"],
                        ):
                            raise ValueError("attachment changed")
                        if frame["method"] == "turn/completed":
                            _validate_receipt(record, p)
                        if frame["method"] == "approval/closed":
                            prompt = self.prompts.pop(p["approvalId"], None)
                            if prompt:
                                prompt.cancel()
                        if frame["method"] == "turn/admitted" and not record.get(
                            "admitted"
                        ):
                            await self._save(record, admitted=True)
                        if p.get("runId") and record.get("runId") != p["runId"]:
                            if record.get("runId"):
                                raise ValueError("run changed")
                            await self._save(record, runId=p["runId"])
                        if event:
                            await event(deepcopy(frame))
                        if frame["method"] == "approval/requested":
                            self._prompt(p["approval"])
                        if frame["method"] == "turn/completed":
                            return p
                        if frame["method"] == "turn/deferred":
                            reason = p.get("reason")
                            if not isinstance(reason, str) or not reason:
                                reason = "observation_unavailable"
                            break
                except Rejected as exc:
                    data = exc.error.get("data", {})
                    code = data.get("code")
                    if not record or code not in (
                        "credentials_busy",
                        "credentials_unavailable",
                    ):
                        raise
                    if exc.method == "approval/respond":
                        reason = code
                        break
                    if exc.method not in (
                        "initialize",
                        "turn/observe",
                        "turn/interrupt",
                    ):
                        raise
                    if code != "credentials_busy" or data.get("retryable") is not True:
                        reason = code
                        break
                    reason = code
                except _PipeLoss as exc:
                    reason = (
                        "rpc_timeout"
                        if isinstance(exc.__cause__, TimeoutError)
                        else "pipe_lost"
                    )
                    # Only the durable action key permits a retry, including when
                    # initialize fails before a new attachment becomes current.
                    if record is None:
                        raise
                finally:
                    self.current = {}
                    await self.close()
                if attempt < retries:
                    await asyncio.sleep(0.1 * 2**attempt)
            # Closing the child can itself take seconds. Commit any signal
            # received during teardown before handing the pending record back.
            await capture_stop()
            return {"pending": record, "reason": reason}
        finally:
            self.current = None
