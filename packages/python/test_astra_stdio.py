import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from astra_stdio import LIMIT, Client, Rejected

FIXTURE = str(Path(__file__).resolve().with_name("fixture_stdio.py"))


class StdioTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.peer = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, ASTRA_STDIO_FIXTURE_DIR=self.peer))

    async def test_discovery_owns_the_client_until_cleanup(self):
        client = Client("bridge", None, executable=FIXTURE)
        entered, release = asyncio.Event(), asyncio.Event()
        original = client._open

        async def gated(*args):
            entered.set()
            await release.wait()
            return await original(*args)

        with patch.object(client, "_open", gated):
            discovery = asyncio.create_task(client.discover())
            await entered.wait()
            try:
                with self.assertRaises(ValueError):
                    await asyncio.wait_for(client.run({}), 1)
                with self.assertRaises(ValueError):
                    await asyncio.wait_for(client.discover(), 1)
            finally:
                release.set()
                await discovery
        self.assertIsNone(client.proc)
        self.assertEqual((await client.discover())["scope"], "scope")

    async def test_request_snapshot_precedes_handshake(self):
        saved = []

        async def save(record):
            saved.append(record)

        client = Client("bridge", save, executable=FIXTURE)
        request = {"input": [{"type": "text", "text": "original"}], "allowTools": []}
        open_pipe = client._open

        async def reuse_form(thread):
            request["input"][0]["text"] = "changed"
            request["allowTools"].append("read_file")
            return await open_pipe(thread)

        with patch.object(client, "_open", reuse_form):
            await client.run(request)
        self.assertEqual(saved[0]["request"]["input"][0]["text"], "original")
        self.assertEqual(saved[0]["request"]["allowTools"], [])

    async def test_cancel_during_spawn_reaps_child(self):
        client = Client("bridge", None, executable=FIXTURE)
        entered, release = asyncio.Event(), asyncio.Event()
        create = asyncio.create_subprocess_exec
        children = []

        async def spawn(*args, **kwargs):
            child = await create(*args, **kwargs)
            children.append(child)
            entered.set()
            await release.wait()
            return child

        try:
            async with asyncio.timeout(5):
                with patch("asyncio.create_subprocess_exec", spawn):
                    task = asyncio.create_task(client.discover())
                    await entered.wait()
                    task.cancel()
                    await asyncio.sleep(0)
                    task.cancel()
                    release.set()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                self.assertIsNotNone(children[0].returncode)
                self.assertIsNone(client.proc)
                self.assertIsNone(client.current)
        finally:
            release.set()
            for child in children:
                if child.returncode is None:
                    child.kill()
                    await child.wait()

    async def test_close_waits_for_settlement_after_stdout_eof(self):
        client = Client("settle", None, executable=FIXTURE)
        await client.discover()
        self.assertEqual((Path(self.peer) / "settled").read_text(), "done")

    @patch("astra_stdio._SHUTDOWN_GRACE_SECONDS", 0.2)
    async def test_repeated_cancellation_waits_for_forced_reap(self):
        client = Client("ignore-eof", None, executable=FIXTURE)
        await client._open()
        child = client.proc
        try:
            async with asyncio.timeout(5):
                closing = asyncio.create_task(client.close())
                while not child.stdin.is_closing():
                    await asyncio.sleep(0)
                closing.cancel()
                await asyncio.sleep(0)
                closing.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await closing
            self.assertIsNotNone(child.returncode)
            self.assertTrue(client.reader.done())
            self.assertIsNone(client.proc)
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()

    async def test_frame_limit_in_utf8_bytes_before_commit(self):
        saved = []

        async def save(record):
            saved.append(record["key"])

        client = Client("bridge", save, executable=FIXTURE)
        uid = "0" * 36
        params = {
            "input": [{"type": "text", "text": "界"}],
            "actionScope": "scope",
            "threadId": "thread-" + uid,
            "actionId": uid,
        }
        padding = LIMIT - len(Client._encode("turn/start", params, uid))

        def request(offset):
            return {
                "input": [{"type": "text", "text": "界" + "x" * (padding + offset)}]
            }

        with self.assertRaisesRegex(ValueError, "frame too large"):
            await client.run(request(1))
        self.assertEqual(saved, [])
        self.assertFalse(list(Path(self.peer).iterdir()))
        for offset in (-1, 0):
            result = await client.run(request(offset), retries=0)
            self.assertEqual(result["status"], "completed")

    async def test_preview_burst_preserves_approval_and_receipt(self):
        async def save(record):
            pass

        async def approve(approval):
            return True

        deltas = []
        tools = []

        async def event(frame):
            if frame["method"] in ("item/started", "item/completed"):
                tools.append((frame["method"], frame["params"]["item"]["id"]))
            if frame["method"] == "item/agentMessage/snapshot":
                deltas.append(frame["params"]["text"])
            if frame["method"] == "item/agentMessage/delta":
                deltas.append(frame["params"]["delta"])

        for case in (
            "31",
            "32",
            "33",
            "80",
            "80-mixed",
            "24-mixed-tools5",
            "0-mixed-tools65",
            "0-mixed-after-tools65",
            "24-mixed-after-tools1024",
            "25-mixed-after-snapshot-tools4",
            "23-mixed-after-queued-snapshot-tools5",
            "22-mixed-after-queued-snapshot-gap-tools5",
        ):
            with self.subTest(case=case):
                deltas.clear()
                tools.clear()
                client = Client(
                    "burst-" + case, save, approve=approve, executable=FIXTURE
                )
                result = await client.run(
                    {"input": [{"type": "text", "text": "hello"}]},
                    event=event,
                    retries=0,
                )
                self.assertEqual(result["status"], "completed")
                if "-tools" in case:
                    count = int(case.split("-tools")[1])
                    self.assertEqual(
                        tools,
                        [
                            (op, str(i))
                            for i in range(count)
                            for op in ("item/started", "item/completed")
                        ],
                    )
                if "-gap-" in case:
                    self.assertEqual(deltas, ["repaired"])
                elif "-snapshot-" in case:
                    self.assertEqual(deltas, ["repaired", " resumed"])
                elif "-mixed" in case:
                    self.assertTrue(all(d == "x" for d in deltas))
                else:
                    self.assertEqual("".join(deltas), "x" * int(case))

    async def test_control_overflow_returns_the_original_key(self):
        saved = []

        async def save(record):
            saved.append(record)

        async def approve(_):
            return True

        client = Client(
            "burst-0-mixed-after-tools1025", save, approve=approve, executable=FIXTURE
        )
        async with asyncio.timeout(5):
            result = await client.run(
                {"input": [{"type": "text", "text": "hello"}]}, retries=0
            )
        self.assertEqual(result["pending"]["key"], saved[0]["key"])
        self.assertEqual(result["reason"], "pipe_lost")
        self.assertIsNone(client.proc)

    async def test_stop_closes_prompt_without_user_decision(self):
        events = []
        closed = asyncio.Event()

        async def save(record):
            pass

        async def event(frame):
            events.append(frame["method"])

        async def approve(_):
            try:
                await client.interrupt()
                await asyncio.Event().wait()
            finally:
                closed.set()

        client = Client("stop-prompt", save, approve=approve, executable=FIXTURE)
        async with asyncio.timeout(3):
            result = await client.run(
                {
                    "input": [{"type": "text", "text": "wait"}],
                    "permissionMode": "prompt",
                },
                event=event,
                retries=0,
            )
        self.assertEqual(result["status"], "cancelled")
        self.assertEqual(events[-2:], ["approval/closed", "turn/completed"])
        self.assertTrue(closed.is_set())

    async def test_invalid_completion_is_not_published(self):
        events = []

        async def save(record):
            pass

        async def event(frame):
            events.append(frame["method"])

        for profile in ("missing-run", "wrong-basis"):
            client = Client(profile, save, executable=FIXTURE)
            with self.assertRaisesRegex(ValueError, "contradictory receipt"):
                await client.run(
                    {"input": [{"type": "text", "text": "test"}]}, event=event
                )
            self.assertNotIn("turn/completed", events)

    async def test_pending_includes_deferred_reason_without_event_handler(self):
        async def save(record):
            pass

        client = Client("defer", save, executable=FIXTURE)
        result = await client.run(
            {"input": [{"type": "text", "text": "test"}]}, retries=1
        )
        self.assertEqual(result["reason"], "observation_unavailable")
        self.assertEqual(result["pending"]["runId"], "run")

    async def test_callback_failure_propagates_without_reattachment(self):
        async def save(record):
            pass

        async def approve(_):
            raise TimeoutError("prompt unavailable")

        client = Client("prompt", save, approve=approve, executable=FIXTURE)
        with self.assertRaisesRegex(TimeoutError, "prompt unavailable"):
            await client.run({"input": [{"type": "text", "text": "hello"}]})

    async def test_unavailable_approval_keeps_the_admitted_action(self):
        for profile, reason in (
            ("busy", "credentials_busy"),
            ("replaced", "credentials_unavailable"),
        ):
            saved = []

            async def save(record):
                saved.append(record)

            async def approve(_):
                return True

            client = Client(profile, save, approve=approve, executable=FIXTURE)
            result = await client.run({"input": [{"type": "text", "text": "hello"}]})
            self.assertEqual(result, {"pending": saved[-1], "reason": reason})
            self.assertTrue(result["pending"]["admitted"])
            self.assertEqual(result["pending"]["key"], saved[0]["key"])

    async def test_failed_reconnect_login_preserves_the_saved_action(self):
        saved = []

        async def save(record):
            saved.append(record)

        client = Client("init-lost", save, executable=FIXTURE)
        result = await client.run({"input": [{"type": "text", "text": "hello"}]})
        record = saved[-1]
        self.assertTrue(record["admitted"])
        self.assertEqual(
            result, {"pending": record, "reason": "credentials_unavailable"}
        )
        stop = dict(record, stopPending=True)
        self.assertEqual(
            await client.run(pending=stop),
            {"pending": stop, "reason": "credentials_unavailable"},
        )
        self.assertEqual(
            (Path(self.peer) / "initializations").read_text().splitlines(),
            [record["key"]["threadId"]] * 2,
        )

        signal = asyncio.Event()
        original = client._open

        async def signal_during_open(thread):
            signal.set()
            return await original(thread)

        with patch.object(client, "_open", signal_during_open):
            self.assertEqual(
                await client.run(pending=record, stop_requested=signal, retries=0),
                {"pending": stop, "reason": "credentials_unavailable"},
            )
        self.assertEqual(saved[-1], stop)

        original_close = client.close

        async def signal_during_close():
            signal.set()
            await original_close()

        async def lost_pipe(thread):
            raise ConnectionError("attachment lost")

        for opening, reason in (
            (original, "credentials_unavailable"),
            (lost_pipe, "pipe_lost"),
        ):
            signal.clear()
            saved.clear()
            with (
                patch.object(client, "_open", opening),
                patch.object(client, "close", signal_during_close),
            ):
                result = await client.run(
                    pending=record, stop_requested=signal, retries=0
                )
            self.assertEqual(result, {"pending": stop, "reason": reason})
            self.assertEqual(saved, [stop])

        # Opening the same thread for new work has no pending action to recover.
        with self.assertRaises(Rejected) as caught:
            await client.run(record["request"], thread=record["key"]["threadId"])
        self.assertEqual(caught.exception.method, "initialize")

    async def test_busy_reattachment_preserves_observation_and_stop(self):
        async def save(record):
            pass

        client = Client("reattach-busy", save, executable=FIXTURE)
        original = await client.run(
            {"input": [{"type": "text", "text": "hello"}]}, retries=0
        )
        record = original["pending"]
        self.assertTrue(record["admitted"])
        for stop, method in ((False, "turn/observe"), (True, "turn/interrupt")):
            record["stopPending"] = stop
            result = await client.run(pending=record, retries=2)
            self.assertEqual(result, {"pending": record, "reason": "credentials_busy"})
            log = Path(self.peer) / "attempts"
            self.assertEqual(
                log.read_text().splitlines(),
                [method + " " + record["key"]["actionId"]] * 3,
            )
            log.unlink()

    async def test_approval_rejection_is_not_ignored(self):
        async def save(record):
            pass

        async def approve(approval):
            return True

        client = Client(
            "denied",
            save,
            approve=approve,
            executable=FIXTURE,
        )
        with self.assertRaises(Rejected) as caught:
            await client.run({"input": [{"type": "text", "text": "hello"}]})
        self.assertEqual(caught.exception.error["data"]["code"], "scope_denied")

    async def test_retries_failed_reconnect_handshakes(self):
        saved = []

        async def save(record):
            saved.append(record)

        client = Client(
            "recover",
            save,
            executable=FIXTURE,
        )
        original = client._open
        opens = []

        async def flaky(thread=None):
            opens.append(thread)
            if len(opens) in (2, 3):
                raise ConnectionError("handshake lost")
            return await original(thread)

        with patch.object(client, "_open", flaky):
            result = await client.run(
                {"input": [{"type": "text", "text": "hello"}]}, retries=3
            )
        self.assertEqual(opens, [None] + [saved[0]["key"]["threadId"]] * 3)
        self.assertEqual(result["actionId"], saved[0]["key"]["actionId"])
        self.assertEqual(result["output"][0]["text"], "turn/start")

    async def test_failed_initial_save_never_attaches(self):
        async def save(record):
            raise ConnectionError("outbox unavailable")

        client = Client(
            "recover",
            save,
            executable=FIXTURE,
        )
        with patch.object(client, "_open", wraps=client._open) as opened:
            with self.assertRaisesRegex(ConnectionError, "outbox unavailable"):
                await client.run({"input": [{"type": "text", "text": "hello"}]})
            opened.assert_awaited_once_with(None)

    async def test_stop_commit_controls_reconnect(self):
        for failure in (True, False):
            with self.subTest(failure=failure):
                await self.check_stop_commit(failure)
                await self.check_stop_commit(failure, asyncio.Event())

    async def check_stop_commit(self, failure, signal=None):
        saved = []

        async def save(record):
            if failure and record["stopPending"]:
                raise OSError("disk full")
            saved.append(record)

        client = Client(
            "stop-loss",
            save,
            executable=FIXTURE,
        )
        attempted = False

        async def once(frame):
            nonlocal attempted
            if attempted or frame["method"] != "turn/runBound":
                return
            attempted = True
            if failure:
                with self.assertRaisesRegex(OSError, "disk full"):
                    await client.interrupt()
            else:
                with self.assertRaises(ConnectionError):
                    await client.interrupt()

        result = await client.run(
            {"input": [{"type": "text", "text": "wait"}]},
            event=once,
            stop_requested=signal,
        )
        self.assertEqual(saved[-1]["stopPending"], not failure)
        self.assertEqual(result["status"], "completed" if failure else "cancelled")

    async def test_reconnect_signal_commits_before_interrupt(self):
        saved = []
        signal = asyncio.Event()
        signal.set()

        async def save(record):
            saved.append(record)

        client = Client("stop-loss", save, executable=FIXTURE)
        send = client._send
        methods = []

        async def check(method, rid, data):
            if method.startswith("turn/"):
                methods.append(method)
                self.assertEqual(saved[-1]["stopPending"], method == "turn/interrupt")
            return await send(method, rid, data)

        with patch.object(client, "_send", check):
            result = await client.run(
                {"input": [{"type": "text", "text": "wait"}]}, stop_requested=signal
            )
        self.assertEqual(methods, ["turn/start", "turn/interrupt"])
        self.assertEqual(result["status"], "cancelled")

    async def test_host_errors_never_retry_the_pipe(self):
        for phase in ("event", "save", "approve"):
            with self.subTest(phase=phase):
                await self.check_host_error(phase)

    async def check_host_error(self, phase):

        async def save(record):
            if phase == "save" and record["admitted"]:
                raise ConnectionError("host failure")

        async def event(frame):
            if phase == "event" and frame["method"] == "turn/completed":
                raise TimeoutError("host failure")

        async def approve(_):
            raise TimeoutError("host failure")

        client = Client(
            "prompt" if phase == "approve" else "bridge",
            save,
            executable=FIXTURE,
            approve=approve,
        )
        with patch.object(client, "_open", wraps=client._open) as opened:
            with self.assertRaisesRegex(
                (TimeoutError, ConnectionError), "host failure"
            ):
                await client.run(
                    {"input": [{"type": "text", "text": "hello"}]}, event=event
                )
            opened.assert_awaited_once_with(None)

    async def test_attachment(self):
        for profile in ("prompt", "recover", "stale", "rotate"):
            saved = []

            async def save(record, saved=saved):
                saved.append(record)

            async def approve(approval):
                return approval["id"] == "approval"

            client = Client(
                profile,
                save,
                approve=approve,
                executable=FIXTURE,
            )
            result = await client.run({"input": [{"type": "text", "text": "hello"}]})
            self.assertEqual(result["actionId"], saved[0]["key"]["actionId"])
            self.assertTrue(saved[-1]["admitted"])
            self.assertFalse(saved[0]["admitted"])
            self.assertEqual(saved[-1]["runId"], "run")
            self.assertEqual(
                result["output"][0]["text"],
                "turn/start",
            )
