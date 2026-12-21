"""Offline interoperability tests. Run with the optional A2A dependencies installed."""

import asyncio
import base64
import json
import os
import socket
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import httpx
from a2a.client import ClientConfig, ClientFactory
from a2a.client.card_resolver import A2ACardResolver
from a2a.types import a2a_pb2 as t
from a2a.utils.errors import InternalError
from astra_a2a import IDENTITY_CHECK_LIMIT, Outbox, build_app, build_server
from astra_stdio import Client, Rejected

BASE = "http://127.0.0.1:8765"
TOKEN = "a" * 40
FIXTURE = str(Path(__file__).resolve().with_name("fixture_stdio.py"))


def post(message_id="one", text="hello", **fields):
    return {
        "message": {
            "messageId": message_id,
            "role": "ROLE_USER",
            "parts": [{"text": text}],
            **fields,
        }
    }


class Contract(unittest.IsolatedAsyncioTestCase):
    async def open(self, profile="bridge", executable=FIXTURE, *, directory=None):
        self.app = await build_app(
            profile, directory or self.directory.name, TOKEN, executable=executable
        )
        self.http = httpx.AsyncClient(
            base_url=BASE,
            transport=httpx.ASGITransport(app=self.app),
            headers={"Authorization": "Bearer " + TOKEN, "A2A-Version": "1.0"},
        )

    async def asyncSetUp(self):
        self.peer = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, ASTRA_STDIO_FIXTURE_DIR=self.peer))
        self.directory = tempfile.TemporaryDirectory()
        await self.open(
            os.getenv("ASTRA_TEST_PROFILE", "bridge"),
            os.getenv("ASTRA_TEST_BIN", FIXTURE),
        )

    async def close(self):
        await self.http.aclose()
        await self.app.state.bridge.close()

    async def asyncTearDown(self):
        await self.close()
        self.directory.cleanup()

    async def rpc(self, method, params):
        result = await self.http.post(
            "/a2a",
            json={"jsonrpc": "2.0", "id": "a", "method": method, "params": params},
        )
        self.assertEqual(result.status_code, 200, result.text)
        if "text/event-stream" in result.headers["content-type"]:
            return [
                json.loads(line[6:])
                for line in result.text.splitlines()
                if line.startswith("data: ")
            ]
        return result.json()

    async def unresolved(self, request):
        reply = await self.rpc("SendMessage", request)
        self.assertEqual(reply["error"]["code"], -32603)
        info = reply["error"]["data"][0]["metadata"]
        self.assertEqual(info["retryable"], "true")
        return info["taskId"]

    async def test_official_client(self):
        card = await A2ACardResolver(self.http, BASE).get_agent_card()
        self.assertEqual(card.supported_interfaces[0].protocol_version, "1.0")
        self.assertTrue(card.capabilities.streaming)
        client = ClientFactory(ClientConfig(httpx_client=self.http)).create(card)
        request = t.SendMessageRequest(
            message=t.Message(
                message_id="official", role=t.ROLE_USER, parts=[t.Part(text="hello")]
            )
        )
        metadata = {"astra": {"budget": {"timeoutSeconds": 35, "hardTurnLimit": 4}}}
        request.metadata.update(metadata)
        frames = [frame async for frame in client.send_message(request)]
        first = frames[0].task
        self.assertTrue(first.id)
        self.assertEqual(frames[-1].status_update.status.state, t.TASK_STATE_COMPLETED)
        self.assertTrue(any(event.artifact_update.artifact.parts for event in frames))
        task = await client.get_task(t.GetTaskRequest(id=first.id))
        self.assertEqual(task.status.state, t.TASK_STATE_COMPLETED)
        self.assertEqual(task.context_id, first.context_id)
        self.assertTrue(task.artifacts[0].parts[0].text)
        duplicate = await self.rpc(
            "SendMessage", dict(post("official"), metadata=metadata)
        )
        self.assertEqual(duplicate["result"]["task"]["id"], first.id)

    async def test_integer_metadata(self):
        from astra_a2a import turn_request
        from google.protobuf.json_format import ParseDict

        schema = {
            "type": "array",
            "minItems": 1,
            "items": {"type": "string", "maxLength": 10},
        }
        params = ParseDict(
            dict(
                post(),
                metadata={
                    "astra": {"outputSchema": schema, "budget": {"hardTurnLimit": 2}}
                },
            ),
            t.SendMessageRequest(),
        )
        req = turn_request(params, {"outputSchema": True})
        self.assertIs(type(req["budget"]["hardTurnLimit"]), int)
        self.assertIs(type(req["outputSchema"]["minItems"]), int)
        self.assertIs(type(req["outputSchema"]["items"]["maxLength"]), int)
        for value in (True, 0, -1, 1.5, 2**32):
            result = await self.rpc(
                "SendMessage",
                dict(post(), metadata={"astra": {"budget": {"timeoutSeconds": value}}}),
            )
            self.assertIn("error", result)
        self.assertFalse(self.app.state.bridge.items)

    async def test_receipt_write_failure_reobserves(self):
        bridge = self.app.state.bridge
        write = bridge.outbox.write

        def fail_receipt(key, data):
            if "receipt" in data:
                raise OSError("disk full")
            write(key, data)

        with patch.object(bridge.outbox, "write", fail_receipt):
            first = await self.unresolved(post())
            self.assertNotIn("receipt", bridge.items[first].data)
        final = (await self.rpc("SendMessage", post()))["result"]["task"]
        self.assertEqual(final["id"], first)
        self.assertEqual(final["artifacts"][0]["parts"][0]["text"], "turn/start")

    async def test_failure_before_replace_does_not_reserve_a_message(self):
        before = set(Path(self.directory.name).iterdir())
        with patch("os.replace", side_effect=OSError("disk full")):
            self.assertIn("error", await self.rpc("SendMessage", post()))
        self.assertEqual(set(Path(self.directory.name).iterdir()), before)
        task = (await self.rpc("SendMessage", post()))["result"]["task"]
        self.assertEqual(task["artifacts"][0]["parts"][0]["text"], "turn/start")

    def fail_directory_sync(self):
        bridge = self.app.state.bridge
        sync = os.fsync

        def fail_dir(fd):
            if fd == bridge.outbox.lock:
                raise OSError("directory sync failed")
            sync(fd)

        return patch("os.fsync", fail_dir)

    async def test_reopen_through_search_only_parent_preserves_message_identity(self):
        await self.close()
        parent = Path(self.directory.name)
        root = parent / "outbox"
        await self.open(directory=root)
        original = (await self.rpc("SendMessage", post()))["result"]["task"]
        await self.close()
        parent.chmod(0o100)
        try:
            with patch("os.fsync", wraps=os.fsync) as sync:
                await self.open(directory=root)
                sync.assert_called_once_with(self.app.state.bridge.outbox.lock)
            replay = (await self.rpc("SendMessage", post()))["result"]["task"]
            self.assertEqual(replay["id"], original["id"])
            self.assertEqual(replay["artifacts"], original["artifacts"])
            self.assertEqual(len(list(Path(self.peer).glob("*.json"))), 1)
        finally:
            parent.chmod(0o700)

    def test_outbox_rejects_symlink_before_creation_or_marker_reuse(self):
        parent = Path(self.directory.name)
        target = parent / "target"
        target.mkdir()
        alias = parent / "alias"
        alias.symlink_to(target, target_is_directory=True)
        root = target / "outbox"
        with self.assertRaisesRegex(ValueError, "symlink"):
            Outbox(alias / "outbox").close()
        self.assertFalse(root.exists())
        with self.assertRaisesRegex(ValueError, "direct outbox path"):
            Outbox(parent / "missing" / ".." / "outbox").close()
        self.assertFalse((parent / "missing").exists())

        Outbox(root).close()
        with self.assertRaisesRegex(ValueError, "symlink"):
            Outbox(alias / "outbox").close()
        Outbox(root).close()

    async def test_replaced_outbox_fences_even_a_duplicate_submission(self):
        await self.close()
        parent = Path(self.directory.name)
        root = parent / "store"
        await self.open(directory=root)
        self.assertIn("result", await self.rpc("SendMessage", post()))
        root.rename(parent / "original")
        replacement = Outbox(root)
        self.addCleanup(replacement.close)
        self.assertIn("error", await self.rpc("SendMessage", post()))
        self.assertTrue(self.app.state.bridge.outbox.uncertain)
        self.assertEqual(list(root.glob("*.json")), [])

    def test_recovery_reads_only_the_locked_directory_and_rejects_a_swap(self):
        parent = Path(self.directory.name)
        root = parent / "store"
        store = Outbox(root)
        self.addCleanup(store.close)
        store.write("record", {"writer": "original"})
        root.rename(parent / "original")
        replacement = Outbox(root)
        self.addCleanup(replacement.close)
        replacement.write("record", {"writer": "replacement"})
        records = store.records()
        self.assertEqual(next(records), {"writer": "original"})
        with self.assertRaisesRegex(OSError, "directory changed"):
            next(records)

    def test_directory_swap_at_replace_cannot_redirect_a_commit(self):
        parent = Path(self.directory.name)
        root, original = parent / "store", parent / "original"
        store = Outbox(root)
        self.addCleanup(store.close)
        replacement = Outbox(parent / "replacement")
        self.addCleanup(replacement.close)
        replacement.write("record", {"writer": "new"})
        replace = os.replace

        def swap(*args, **kwargs):
            root.rename(original)
            replacement.root.rename(root)
            return replace(*args, **kwargs)

        with patch("os.replace", side_effect=swap):
            with self.assertRaises(OSError):
                store.write("record", {"writer": "old"})
        self.assertTrue(store.uncertain)
        self.assertEqual(
            json.loads((root / "record.json").read_bytes()), {"writer": "new"}
        )
        self.assertEqual(
            json.loads((original / "record.json").read_bytes()), {"writer": "old"}
        )

    async def test_ancestor_alias_fences_duplicate_submission(self):
        await self.close()
        parent = Path(self.directory.name)
        ancestor = parent / "direct"
        root = ancestor / "outbox"
        await self.open(directory=root)
        self.assertIn("result", await self.rpc("SendMessage", post()))

        moved = parent / "moved"
        ancestor.rename(moved)
        ancestor.symlink_to(moved, target_is_directory=True)
        self.assertIn("error", await self.rpc("SendMessage", post()))
        self.assertTrue(self.app.state.bridge.outbox.uncertain)
        self.assertEqual(len(list(Path(self.peer).glob("*.json"))), 1)

    def test_replaced_ancestor_fences_same_outbox_inode(self):
        parent = Path(self.directory.name)
        ancestor = parent / "direct"
        root = ancestor / "outbox"
        store = Outbox(root)
        self.addCleanup(store.close)
        store.write("before", {"writer": "original"})
        identity = os.fstat(store.lock)

        moved = parent / "moved"
        ancestor.rename(moved)
        ancestor.mkdir()
        (moved / "outbox").rename(root)
        self.assertTrue(os.path.samestat(identity, root.stat()))
        with self.assertRaisesRegex(OSError, "directory changed"):
            store.write("after", {"writer": "original"})
        self.assertTrue(store.uncertain)
        self.assertFalse((root / "after.json").exists())

    def test_changed_ancestor_requires_resync_before_marker_reuse(self):
        parent = Path(self.directory.name)
        ancestor = parent / "direct"
        root = ancestor / "outbox"
        store = Outbox(root)
        store.write("record", {"writer": "original"})
        identity = os.fstat(store.lock)
        store.close()

        moved = parent / "moved"
        ancestor.rename(moved)
        ancestor.mkdir()
        (moved / "outbox").rename(root)
        self.assertTrue(os.path.samestat(identity, root.stat()))
        sync = os.fsync

        def fail_new_parent(fd):
            if os.path.samestat(os.fstat(fd), ancestor.stat()):
                raise OSError("new parent sync failed")
            sync(fd)

        with patch("os.fsync", fail_new_parent):
            with self.assertRaisesRegex(OSError, "new parent sync failed"):
                candidate = Outbox(root)
                candidate.close()

        reopened = Outbox(root)
        try:
            self.assertEqual(list(reopened.records()), [{"writer": "original"}])
        finally:
            reopened.close()
        ancestor.chmod(0o100)
        try:
            with patch("os.fsync", wraps=os.fsync) as synced:
                reopened = Outbox(root)
                try:
                    synced.assert_called_once_with(reopened.lock)
                    self.assertEqual(list(reopened.records()), [{"writer": "original"}])
                finally:
                    reopened.close()
        finally:
            ancestor.chmod(0o700)

    def test_returning_to_an_old_ancestor_requires_resync(self):
        parent = Path(self.directory.name)
        ancestor = parent / "direct"
        root = ancestor / "outbox"
        store = Outbox(root)
        store.write("record", {"writer": "original"})
        identity = os.fstat(store.lock)
        store.close()

        original_parent = parent / "original-parent"
        ancestor.rename(original_parent)
        ancestor.mkdir()
        (original_parent / "outbox").rename(root)
        Outbox(root).close()

        replacement_parent = parent / "replacement-parent"
        ancestor.rename(replacement_parent)
        original_parent.rename(ancestor)
        (replacement_parent / "outbox").rename(root)
        self.assertTrue(os.path.samestat(identity, root.stat()))
        sync = os.fsync

        def fail_parent(fd):
            if os.path.samestat(os.fstat(fd), ancestor.stat()):
                raise OSError("old parent sync failed")
            sync(fd)

        with patch("os.fsync", fail_parent):
            with self.assertRaisesRegex(OSError, "old parent sync failed"):
                candidate = Outbox(root)
                candidate.close()
        reopened = Outbox(root)
        try:
            self.assertEqual(list(reopened.records()), [{"writer": "original"}])
        finally:
            reopened.close()

    def test_restored_ancestor_requires_a_new_durability_proof(self):
        parent = Path(self.directory.name)
        ancestor = parent / "direct"
        root = ancestor / "outbox"
        store = Outbox(root)
        store.write("record", {"writer": "original"})
        moved = parent / "moved"
        ancestor.rename(moved)
        ancestor.symlink_to(moved, target_is_directory=True)
        with self.assertRaisesRegex(OSError, "directory changed"):
            store.check_identity()
        ancestor.unlink()
        moved.rename(ancestor)
        store.close()

        sync = os.fsync

        def fail_parent(fd):
            if os.path.samestat(os.fstat(fd), ancestor.stat()):
                raise OSError("restored parent sync failed")
            sync(fd)

        with patch("os.fsync", fail_parent):
            with self.assertRaisesRegex(OSError, "restored parent sync failed"):
                candidate = Outbox(root)
                candidate.close()
        reopened = Outbox(root)
        try:
            self.assertEqual(list(reopened.records()), [{"writer": "original"}])
        finally:
            reopened.close()

    def test_initialization_does_not_create_through_a_swapped_ancestor(self):
        parent = Path(self.directory.name)
        ancestor = parent / "direct"
        ancestor.mkdir()
        root = ancestor / "outbox"
        moved = parent / "moved"
        other = parent / "other"
        other.mkdir()
        lstat = Path.lstat
        swapped = False

        def swap_before_missing_path(path):
            nonlocal swapped
            if not swapped and path == root:
                ancestor.rename(moved)
                ancestor.symlink_to(other, target_is_directory=True)
                swapped = True
            return lstat(path)

        with patch.object(Path, "lstat", swap_before_missing_path):
            with self.assertRaises(OSError):
                candidate = Outbox(root)
                candidate.close()
        self.assertTrue(swapped)
        self.assertFalse((other / "outbox").exists())

    def test_initialization_does_not_create_through_higher_ancestor_alias(self):
        parent = Path(self.directory.name)
        ancestor = parent / "direct"
        nested = ancestor / "nested"
        nested.mkdir(parents=True)
        root = nested / "outbox"
        moved = parent / "moved"
        lstat = Path.lstat
        swapped = False

        def swap_before_missing_path(path):
            nonlocal swapped
            if not swapped and path == root:
                ancestor.rename(moved)
                ancestor.symlink_to(moved, target_is_directory=True)
                swapped = True
            return lstat(path)

        with patch.object(Path, "lstat", swap_before_missing_path):
            with self.assertRaises(OSError):
                candidate = Outbox(root)
                candidate.close()
        self.assertTrue(swapped)
        self.assertFalse((moved / "nested" / "outbox").exists())

    def test_ancestor_change_during_initialization_does_not_publish_marker(self):
        parent = Path(self.directory.name)
        ancestor = parent / "direct"
        ancestor.mkdir()
        root = ancestor / "outbox"
        moved = parent / "moved"
        identity = ancestor.stat()
        sync = os.fsync
        swapped = False

        def swap_after_sync(fd):
            nonlocal swapped
            sync(fd)
            if not swapped and os.path.samestat(os.fstat(fd), identity):
                ancestor.rename(moved)
                ancestor.symlink_to(moved, target_is_directory=True)
                swapped = True

        with patch("os.fsync", swap_after_sync):
            with self.assertRaisesRegex(OSError, "directory changed"):
                candidate = Outbox(root)
                candidate.close()
        self.assertTrue(swapped)
        self.assertFalse((moved / "outbox" / ".astra-a2a-initialized").exists())

    def test_change_after_marker_sync_revokes_the_marker(self):
        parent = Path(self.directory.name)
        ancestor = parent / "direct"
        ancestor.mkdir()
        root = ancestor / "outbox"
        marker = root / ".astra-a2a-initialized"
        moved = parent / "moved"
        sync = os.fsync
        swapped = False

        def swap_after_marker(fd):
            nonlocal swapped
            sync(fd)
            if (
                not swapped
                and marker.exists()
                and os.path.samestat(os.fstat(fd), root.stat())
            ):
                ancestor.rename(moved)
                ancestor.symlink_to(moved, target_is_directory=True)
                swapped = True

        with patch("os.fsync", swap_after_marker):
            with self.assertRaisesRegex(OSError, "directory changed"):
                candidate = Outbox(root)
                candidate.close()
        self.assertTrue(swapped)
        self.assertFalse((moved / "outbox" / marker.name).exists())

    def test_failed_marker_invalidation_fences_until_manual_reset(self):
        parent = Path(self.directory.name)
        ancestor = parent / "direct"
        root = ancestor / "outbox"
        store = Outbox(root)
        store.write("record", {"writer": "original"})
        moved = parent / "moved"
        ancestor.rename(moved)
        ancestor.symlink_to(moved, target_is_directory=True)
        with patch("os.unlink", side_effect=OSError("cannot invalidate marker")):
            with self.assertRaisesRegex(OSError, "cannot invalidate marker"):
                store.check_identity()
        self.assertTrue(store.uncertain)
        with self.assertRaisesRegex(OSError, "must be reopened"):
            store.write("other", {"writer": "original"})
        ancestor.unlink()
        moved.rename(ancestor)
        store.close()

        marker = root / ".astra-a2a-initialized"
        self.assertTrue(marker.exists())
        marker.unlink()
        reopened = Outbox(root)
        try:
            self.assertEqual(list(reopened.records()), [{"writer": "original"}])
        finally:
            reopened.close()

    def test_corrupt_initialization_marker_requires_resync(self):
        parent = Path(self.directory.name)
        root = parent / "direct" / "outbox"
        Outbox(root).close()
        marker = root / ".astra-a2a-initialized"
        marker.write_bytes(b"incomplete")
        sync = os.fsync

        def fail_parent(fd):
            if os.path.samestat(os.fstat(fd), root.parent.stat()):
                raise OSError("parent sync failed")
            sync(fd)

        with patch("os.fsync", fail_parent):
            with self.assertRaisesRegex(OSError, "parent sync failed"):
                candidate = Outbox(root)
                candidate.close()
        self.assertFalse(marker.exists())
        Outbox(root).close()

    def test_marker_write_failure_leaves_no_durability_proof(self):
        parent = Path(self.directory.name)
        root = parent / "direct" / "outbox"
        marker = root / ".astra-a2a-initialized"
        sync = os.fsync

        def fail_marker(fd):
            if marker.exists() and os.path.samestat(os.fstat(fd), marker.stat()):
                raise OSError("marker sync failed")
            sync(fd)

        with patch("os.fsync", fail_marker):
            with self.assertRaisesRegex(OSError, "marker sync failed"):
                candidate = Outbox(root)
                candidate.close()
        self.assertFalse(marker.exists())
        Outbox(root).close()

    def test_restrictive_umask_preserves_marker_and_record_recovery(self):
        root = Path(self.directory.name) / "private"
        root.mkdir(mode=0o700)
        previous = os.umask(0o400)
        try:
            store = Outbox(root)
            try:
                store.write("record", {"writer": "original"})
            finally:
                store.close()
            reopened = Outbox(root)
            try:
                self.assertEqual(list(reopened.records()), [{"writer": "original"}])
                self.assertEqual(
                    (root / ".astra-a2a-initialized").stat().st_mode & 0o777, 0o600
                )
                self.assertEqual((root / "record.json").stat().st_mode & 0o777, 0o600)
            finally:
                reopened.close()
        finally:
            os.umask(previous)

    def test_private_file_permission_failure_cleans_up(self):
        parent = Path(self.directory.name)
        marker_root = parent / "marker-permissions"
        marker_root.mkdir(mode=0o700)
        with patch("os.fchmod", side_effect=OSError("permission setup failed")):
            with self.assertRaisesRegex(OSError, "permission setup failed"):
                Outbox(marker_root)
        self.assertFalse((marker_root / ".astra-a2a-initialized").exists())

        record_root = parent / "record-permissions"
        record_root.mkdir(mode=0o700)
        store = Outbox(record_root)
        try:
            with patch("os.fchmod", side_effect=OSError("permission setup failed")):
                with self.assertRaisesRegex(OSError, "permission setup failed"):
                    store.write("record", {"writer": "original"})
            self.assertEqual(list(store.records()), [])
            self.assertFalse(list(record_root.glob(".*.tmp")))
            self.assertFalse(store.uncertain)
        finally:
            store.close()

    def test_precreated_outbox_syncs_parent_before_accepting_work(self):
        parent = Path(self.directory.name)
        root = parent / "precreated"
        root.mkdir(mode=0o700)
        sync = os.fsync

        def fail_parent(fd):
            if os.path.samestat(os.fstat(fd), parent.stat()):
                raise OSError("parent sync failed")
            sync(fd)

        with patch("os.fsync", fail_parent):
            with self.assertRaisesRegex(OSError, "parent sync failed"):
                Outbox(root)
            with self.assertRaisesRegex(OSError, "parent sync failed"):
                Outbox(root)
        Outbox(root).close()
        with patch("os.fsync", fail_parent):
            Outbox(root).close()

    def test_incomplete_private_outbox_is_rejected_before_first_write(self):
        root = Path(self.directory.name) / "interrupted"
        root.mkdir(mode=0o500)
        with self.assertRaisesRegex(PermissionError, "writable"):
            Outbox(root)
        self.assertEqual(root.stat().st_mode & 0o777, 0o500)

    def test_new_outbox_syncs_each_directory_entry(self):
        parent = Path(self.directory.name)
        root = parent / "sessions" / "outbox"
        sync = os.fsync
        synced = []

        def record(fd):
            synced.append(os.fstat(fd).st_ino)
            sync(fd)

        with patch("os.fsync", record):
            Outbox(root).close()
        self.assertIn(root.parent.stat().st_ino, synced)
        self.assertIn(parent.stat().st_ino, synced)
        self.assertEqual(synced[-1], root.stat().st_ino)
        self.assertEqual(root.stat().st_mode & 0o777, 0o700)

    async def test_stalled_request_identity_checks_do_not_block_stop(self):
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=2))
        key = await self.waiting("stalled-request-check")
        bridge = self.app.state.bridge
        item = bridge.items[key]
        entered, release = asyncio.Queue(), threading.Event()
        check = bridge.outbox.check_identity
        calls, guard = [], threading.Lock()

        def block_requests():
            with guard:
                calls.append(True)
                ordinary = len(calls) <= IDENTITY_CHECK_LIMIT
            if ordinary:
                loop.call_soon_threadsafe(entered.put_nowait, None)
                if not release.wait(5):
                    raise OSError("identity check gate timed out")
            check()

        with patch.object(bridge.outbox, "check_identity", block_requests):
            try:
                for _ in range(IDENTITY_CHECK_LIMIT):
                    request = asyncio.create_task(self.rpc("GetTask", {"id": key}))
                    await asyncio.wait_for(entered.get(), 3)
                    request.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await request
                with patch("astra_a2a.STOP_WAIT", 0.5):
                    stop = await asyncio.wait_for(
                        self.rpc("CancelTask", {"id": key}), 2
                    )
                self.assertIn("result", stop)
                self.assertTrue(item.data["pending"]["stopPending"])
                self.assertGreaterEqual(len(calls), IDENTITY_CHECK_LIMIT + 1)
                self.assertFalse(release.is_set())
            finally:
                release.set()
                await asyncio.gather(*tuple(bridge.operations), return_exceptions=True)

    async def test_stalled_stop_identity_check_times_out_without_queuing(self):
        key = await self.waiting("stalled-stop-check")
        bridge = self.app.state.bridge
        item = bridge.items[key]
        entered, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        check = bridge.outbox.check_identity
        calls = []

        def blocked():
            calls.append(True)
            loop.call_soon_threadsafe(entered.set)
            if not release.wait(5):
                raise OSError("identity check gate timed out")
            check()

        with patch.object(bridge.outbox, "check_identity", blocked):
            with patch("astra_a2a.STOP_WAIT", 0.05):
                first = asyncio.create_task(self.rpc("CancelTask", {"id": key}))
                await asyncio.wait_for(entered.wait(), 3)
                try:
                    result = await asyncio.wait_for(asyncio.shield(first), 1)
                    info = result["error"]["data"][0]["metadata"]
                    self.assertEqual(info["taskId"], key)
                    self.assertEqual(info["retryable"], "true")
                    self.assertFalse(item.stopping())
                    again = await asyncio.wait_for(
                        self.rpc("CancelTask", {"id": key}), 1
                    )
                    self.assertEqual(
                        again["error"]["data"][0]["metadata"]["retryable"], "true"
                    )
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(len(bridge.operations), 1)
                finally:
                    release.set()
                    await asyncio.gather(first, return_exceptions=True)
                    await asyncio.gather(
                        *tuple(bridge.operations), return_exceptions=True
                    )
                with patch("astra_a2a.STOP_WAIT", 0.5):
                    recovered = await asyncio.wait_for(
                        self.rpc("CancelTask", {"id": key}), 1
                    )
                self.assertIn("result", recovered)
                self.assertTrue(item.data["pending"]["stopPending"])

    async def test_shutdown_waits_for_cancelled_identity_check(self):
        bridge = self.app.state.bridge
        entered, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        check = bridge.outbox.check_identity

        def blocked():
            loop.call_soon_threadsafe(entered.set)
            if not release.wait(5):
                raise OSError("identity check gate timed out")
            check()

        with patch.object(bridge.outbox, "check_identity", blocked):
            checking = asyncio.create_task(bridge.check_open())
            await asyncio.wait_for(entered.wait(), 3)
            checking.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await checking
            closing = asyncio.create_task(bridge.close())
            try:
                await asyncio.sleep(0.05)
                self.assertFalse(closing.done())
                with self.assertRaises(BlockingIOError):
                    candidate = Outbox(self.directory.name)
                    candidate.close()
            finally:
                release.set()
                await asyncio.wait_for(asyncio.shield(closing), 3)
            with self.assertRaises(RuntimeError):
                bridge.identity_executor.submit(lambda: None)

    async def test_cancelled_identity_checks_do_not_accumulate(self):
        bridge = self.app.state.bridge
        entered, release = asyncio.Queue(), threading.Event()
        loop = asyncio.get_running_loop()
        check = bridge.outbox.check_identity

        def blocked():
            loop.call_soon_threadsafe(entered.put_nowait, None)
            if not release.wait(5):
                raise OSError("identity check gate timed out")
            check()

        with patch.object(bridge.outbox, "check_identity", blocked):
            try:
                for _ in range(IDENTITY_CHECK_LIMIT):
                    checking = asyncio.create_task(bridge.check_open())
                    await asyncio.wait_for(entered.get(), 3)
                    checking.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await checking
                for _ in range(24):
                    waiter = asyncio.create_task(bridge.check_open())
                    await asyncio.sleep(0)
                    self.assertFalse(waiter.done())
                    waiter.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await waiter
                self.assertEqual(len(bridge.operations), IDENTITY_CHECK_LIMIT)
                release.set()
                await asyncio.gather(*tuple(bridge.operations), return_exceptions=True)
                await asyncio.wait_for(bridge.check_open(), 3)
                self.assertFalse(bridge.outbox.uncertain)
            finally:
                release.set()
                await bridge.close()

    async def test_shutdown_rejects_waiting_identity_checks(self):
        bridge = self.app.state.bridge
        entered, release = asyncio.Queue(), threading.Event()
        loop = asyncio.get_running_loop()
        check = bridge.outbox.check_identity
        calls = []

        def blocked():
            calls.append(True)
            loop.call_soon_threadsafe(entered.put_nowait, None)
            if not release.wait(5):
                raise OSError("identity check gate timed out")
            check()

        with patch.object(bridge.outbox, "check_identity", blocked):
            active = []
            try:
                for _ in range(IDENTITY_CHECK_LIMIT):
                    active.append(asyncio.create_task(bridge.check_open()))
                    await asyncio.wait_for(entered.get(), 3)
                waiting = asyncio.create_task(bridge.check_open())
                await asyncio.sleep(0)
                closing = asyncio.create_task(bridge.close())
                while bridge.shutdown is None:
                    await asyncio.sleep(0)
                release.set()
                results = await asyncio.wait_for(
                    asyncio.gather(*active, waiting, closing, return_exceptions=True), 3
                )
                for result in results[:-1]:
                    self.assertIsInstance(result, InternalError)
                self.assertIsNone(results[-1])
                self.assertEqual(len(calls), IDENTITY_CHECK_LIMIT)
            finally:
                release.set()
                await bridge.close()

    async def test_repeated_cancellation_cannot_release_a_writing_outbox(self):
        key = await self.waiting("blocked")
        await self.close()
        await self.open()
        bridge = self.app.state.bridge
        item = bridge.items[key]
        entered, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        write = bridge.outbox.write

        def blocked(name, data):
            loop.call_soon_threadsafe(entered.set)
            if not release.wait(5):
                raise OSError("write gate timed out")
            write(name, data)

        with patch.object(bridge.outbox, "write", blocked):
            worker = asyncio.create_task(bridge.store(item, stop=True))
            bridge.controls.add(worker)
            await asyncio.wait_for(entered.wait(), 3)
            worker.cancel()  # The detached Stop deadline expires first.
            await asyncio.sleep(0)
            closing = asyncio.create_task(bridge.close())  # Cancels the worker again.
            try:
                while bridge.shutdown is None:
                    await asyncio.sleep(0)
                closing.cancel()
                await asyncio.sleep(0)
                closing.cancel()
                await asyncio.wait({closing}, timeout=0.1)
                self.assertFalse(closing.done())
                with self.assertRaises(BlockingIOError):
                    Outbox(self.directory.name)
            finally:
                release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await closing
            self.assertTrue(worker.cancelled())
            self.assertTrue(item.data["pending"]["stopPending"])
            self.assertTrue(
                json.loads((Path(self.directory.name) / (key + ".json")).read_bytes())[
                    "pending"
                ]["stopPending"]
            )

    async def test_directory_sync_failure_preserves_action_identity(self):
        with self.fail_directory_sync():
            self.assertIn("error", await self.rpc("SendMessage", post()))
        paths = list(Path(self.directory.name).glob("*.json"))
        self.assertEqual(len(paths), 1)
        original = paths[0].stem
        self.assertIn("error", await self.rpc("SendMessage", post()))
        await self.close()
        await self.open()
        self.assertEqual(await self.unresolved(post()), original)
        final = (await self.rpc("GetTask", {"id": original}))["result"]
        self.assertEqual(final["id"], original)
        self.assertEqual(final["status"]["state"], "TASK_STATE_SUBMITTED")
        self.assertNotIn("artifacts", final)
        self.assertFalse(list(Path(self.peer).iterdir()))
        stopped = await self.rpc("CancelTask", {"id": original})
        self.assertEqual(
            stopped["result"]["metadata"]["astra"]["basis"], "stopped_before_admission"
        )
        self.assertEqual(len(self.app.state.bridge.items), 1)

    async def test_cancel_and_shutdown_during_stop_write(self):
        bridge = self.app.state.bridge
        task = (
            await self.rpc(
                "SendMessage",
                dict(post(text="wait"), configuration={"returnImmediately": True}),
            )
        )["result"]["task"]
        item = bridge.items[task["id"]]
        async with asyncio.timeout(8):
            while not item.data["pending"].get("runId"):
                await item.changed.wait()
            entered = asyncio.Event()
            release = threading.Event()
            write = bridge.outbox.write
            loop = asyncio.get_running_loop()

            def gated(key, data):
                if data["pending"]["stopPending"]:
                    loop.call_soon_threadsafe(entered.set)
                    if not release.wait(5):
                        raise OSError("test barrier timed out")
                write(key, data)

            draining = asyncio.Event()
            drain = bridge._drain

            async def signal_drain():
                draining.set()
                await drain()

            with (
                patch.object(bridge.outbox, "write", gated),
                patch.object(bridge, "_drain", signal_drain),
                patch.object(
                    item.client, "interrupt", wraps=item.client.interrupt
                ) as interrupt,
            ):
                cancel = asyncio.create_task(
                    bridge.on_cancel_task(t.CancelTaskRequest(id=task["id"]), None)
                )
                await entered.wait()
                cancel.cancel()
                closing = asyncio.create_task(bridge.close())
                try:
                    await draining.wait()
                    self.assertFalse(closing.done())
                    self.assertIn("error", await self.rpc("SendMessage", post("late")))
                    with self.assertRaises(BlockingIOError):
                        Outbox(self.directory.name)
                finally:
                    release.set()
                    await asyncio.gather(cancel, return_exceptions=True)
                    await closing
                    await self.http.aclose()
                    await self.open()
                interrupt.assert_awaited_once()
            self.assertTrue(
                self.app.state.bridge.items[task["id"]].data["pending"]["stopPending"]
            )

    async def test_stop_during_rebind(self):
        task = (
            await self.rpc(
                "SendMessage",
                dict(post(text="wait"), configuration={"returnImmediately": True}),
            )
        )["result"]["task"]
        await self.close()
        await self.open()
        bridge = self.app.state.bridge
        item = bridge.items[task["id"]]
        opening, stop = asyncio.Event(), asyncio.Event()
        original = Client._open

        async def gated(client, *args):
            opening.set()
            await stop.wait()
            return await original(client, *args)

        self.enterContext(patch.object(Client, "_open", gated))
        async with asyncio.timeout(5):
            bridge.follow(item)
            await opening.wait()
            changed = item.changed
            cancel = asyncio.create_task(self.rpc("CancelTask", {"id": task["id"]}))
            await changed.wait()
            self.assertTrue(item.data["pending"]["stopPending"])
            stop.set()
            self.assertEqual(
                (await cancel)["result"]["status"]["state"], "TASK_STATE_CANCELED"
            )

    async def test_independent_bindings_and_lazy_page(self):
        first, release = asyncio.Event(), asyncio.Event()
        original = Client._open

        async def gated(client, *args):
            if not first.is_set():
                first.set()
                await release.wait()
            return await original(client, *args)

        self.enterContext(patch.object(Client, "_open", gated))
        async with asyncio.timeout(5):
            slow = asyncio.create_task(self.rpc("SendMessage", post("slow")))
            await first.wait()
            try:
                fast = (await self.rpc("SendMessage", post("fast")))["result"]["task"]
            finally:
                release.set()
                await slow
        bridge = self.app.state.bridge
        params = {"pageSize": 1, "includeArtifacts": True}
        await self.rpc("ListTasks", params)
        with patch.object(
            bridge.items[fast["id"]],
            "task",
            side_effect=AssertionError("off-page projection"),
        ):
            page = (await self.rpc("ListTasks", params))["result"]
            self.assertEqual(page["totalSize"], 2)
            self.assertTrue(page["tasks"][0]["artifacts"])

    async def test_one_active_continuation_per_context(self):
        first = (await self.rpc("SendMessage", post()))["result"]["task"]
        replies = await asyncio.gather(
            *(
                self.rpc(
                    "SendMessage",
                    dict(
                        post(mid, text="wait", contextId=first["contextId"]),
                        configuration={"returnImmediately": True},
                    ),
                )
                for mid in ("second", "third")
            )
        )
        self.assertEqual(sum("error" in reply for reply in replies), 1)
        active = next(reply["result"]["task"] for reply in replies if "result" in reply)
        self.assertEqual(active["contextId"], first["contextId"])
        self.assertEqual(
            (await self.rpc("CancelTask", {"id": active["id"]}))["result"]["status"][
                "state"
            ],
            "TASK_STATE_CANCELED",
        )

    async def test_slow_outbox_write_does_not_block_another_task(self):
        bridge = self.app.state.bridge
        write = bridge.outbox.write
        entered = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()

        def gated(key, data):
            if data["message"]["messageId"] == "slow" and "receipt" in data:
                loop.call_soon_threadsafe(entered.set)
                if not release.wait(5):
                    raise OSError("write barrier timed out")
            write(key, data)

        with patch.object(bridge.outbox, "write", gated):
            slow = asyncio.create_task(self.rpc("SendMessage", post("slow")))
            try:
                async with asyncio.timeout(4):
                    await entered.wait()
                    fast = (await self.rpc("SendMessage", post("fast")))["result"][
                        "task"
                    ]
                    self.assertEqual(fast["status"]["state"], "TASK_STATE_COMPLETED")
                    self.assertNotIn("receipt", bridge.messages["slow"].data)
            finally:
                release.set()
                result = await slow
        self.assertEqual(
            result["result"]["task"]["status"]["state"], "TASK_STATE_COMPLETED"
        )

    async def test_only_start_rejection_settles(self):
        await self.close()
        await self.open("observe-denied")
        key = await self.unresolved(post())
        item = self.app.state.bridge.items[key]
        self.assertEqual(item.state(), t.TASK_STATE_SUBMITTED)
        self.assertNotIn("receipt", item.data)
        async with asyncio.timeout(1):
            frames = [f async for f in self.app.state.bridge.stream(item, None)]
        self.assertEqual(len(frames), 1)

    async def test_definitive_start_rejection_settles(self):
        for profile in ("start-denied", "start-busy", "start-replaced"):
            await self.close()
            await self.open(
                profile, directory=self.enterContext(tempfile.TemporaryDirectory())
            )
            task = (await self.rpc("SendMessage", post()))["result"]["task"]
            self.assertEqual(task["status"]["state"], "TASK_STATE_REJECTED")

    async def test_history_orders_first_confirmations_across_retry_and_restart(self):
        key = await self.waiting("initial")
        item = self.app.state.bridge.items[key]

        async def guide(mid):
            return await self.rpc(
                "SendMessage",
                dict(
                    post(mid, text="Applied", taskId=key),
                    configuration={"returnImmediately": True},
                ),
            )

        with patch.object(item.client, "guide", side_effect=OSError("before send")):
            self.assertIn("error", await guide("A"))
        for mid in ("B", "A", "B"):
            self.assertIn("result", await guide(mid))
        await self.rpc("CancelTask", {"id": key})
        await self.close()
        await self.open()
        for length, expected in ((3, ["initial", "B", "A"]), (1, ["A"]), (0, [])):
            task = (await self.rpc("GetTask", {"id": key, "historyLength": length}))[
                "result"
            ]
            self.assertEqual(
                [m["messageId"] for m in task.get("history", [])], expected
            )

    async def test_guidance_disposition_survives_restart(self):
        task = (
            await self.rpc(
                "SendMessage",
                dict(post(text="wait"), configuration={"returnImmediately": True}),
            )
        )["result"]["task"]
        for name in ("Applied", "Returned"):
            msg = dict(
                post(name, text=name, taskId=task["id"]),
                configuration={"returnImmediately": True},
            )
            self.assertIn("result", await self.rpc("SendMessage", msg))
        await self.rpc("CancelTask", {"id": task["id"]})
        await self.close()
        await self.open()
        replay = (await self.rpc("SendMessage", msg))["result"]["task"]
        self.assertEqual(
            replay["metadata"]["astra"]["guidance"],
            {"Applied": "applied", "Returned": "returned"},
        )
        self.assertEqual(replay["id"], task["id"])
        self.assertEqual(
            [m["messageId"] for m in replay["history"]], ["one", "Applied", "Returned"]
        )
        latest = (await self.rpc("GetTask", {"id": task["id"], "historyLength": 1}))[
            "result"
        ]
        self.assertEqual([m["messageId"] for m in latest["history"]], ["Returned"])

    async def test_auth_scope_and_inputs(self):
        self.assertEqual(
            (
                await self.http.post("/a2a", headers={"Authorization": "Bearer wrong"})
            ).status_code,
            401,
        )
        self.assertIn("error", await self.rpc("GetTask", {"id": "unknown"}))
        self.assertIn("error", await self.rpc("SendMessage", post(contextId="foreign")))
        payload = post(parts=[{"url": "file:///private"}])
        self.assertIn("error", await self.rpc("SendMessage", payload))
        self.assertFalse(self.app.state.bridge.items)

    async def test_duplicate_list_restart_and_continuation(self):
        replies = await asyncio.gather(
            *[self.rpc("SendMessage", post()) for _ in range(3)]
        )
        tasks = [r["result"]["task"] for r in replies]
        self.assertEqual(len({task["id"] for task in tasks}), 1)
        self.assertIn("error", await self.rpc("SendMessage", post(text="changed")))
        self.assertIn("error", await self.rpc("CancelTask", {"id": tasks[0]["id"]}))
        await self.close()
        await self.open()
        duplicate = await self.rpc("SendMessage", post())
        self.assertEqual(duplicate["result"]["task"]["id"], tasks[0]["id"])
        next_task = (
            await self.rpc("SendMessage", post("two", contextId=tasks[0]["contextId"]))
        )["result"]["task"]
        self.assertNotEqual(tasks[0]["id"], next_task["id"])
        page = (await self.rpc("ListTasks", {"pageSize": 1}))["result"]
        self.assertEqual(page["totalSize"], 2)
        self.assertNotIn("artifacts", page["tasks"][0])
        second = (
            await self.rpc(
                "ListTasks",
                {"pageToken": page["nextPageToken"], "includeArtifacts": True},
            )
        )["result"]
        self.assertEqual(second["tasks"][0]["id"], tasks[0]["id"])

    async def test_get_subscribe_guide_and_cancel(self):
        params = dict(post(text="wait"), configuration={"returnImmediately": True})
        task = (await self.rpc("SendMessage", params))["result"]["task"]
        key = {"id": task["id"]}
        subscribed = asyncio.Event()
        bridge = self.app.state.bridge
        stream = bridge.stream

        async def signal_subscription(*args):
            async for frame in stream(*args):
                subscribed.set()
                yield frame

        self.enterContext(patch.object(bridge, "stream", signal_subscription))
        follow = asyncio.create_task(self.rpc("SubscribeToTask", key))
        await asyncio.wait_for(subscribed.wait(), 5)
        guidance = dict(
            post("guide", taskId=task["id"]), configuration={"returnImmediately": True}
        )
        self.assertEqual(
            (await self.rpc("SendMessage", guidance))["result"]["task"]["id"],
            task["id"],
        )
        conflict = dict(
            post("guide", text="changed", taskId=task["id"]),
            configuration={"returnImmediately": True},
        )
        self.assertIn("error", await self.rpc("SendMessage", conflict))
        canceled = await self.rpc("CancelTask", key)
        self.assertEqual(canceled["result"]["status"]["state"], "TASK_STATE_CANCELED")
        self.assertEqual(
            (await self.rpc("SendMessage", guidance))["result"]["task"]["id"],
            task["id"],
        )
        frames = await asyncio.wait_for(follow, 5)
        self.assertEqual(frames[0]["result"]["task"]["id"], task["id"])
        self.assertEqual(
            frames[-1]["result"]["statusUpdate"]["status"]["state"],
            "TASK_STATE_CANCELED",
        )

    async def test_structured_result_and_report(self):
        request = dict(
            post(), metadata={"astra": {"outputSchema": {"type": "integer"}}}
        )
        task = (await self.rpc("SendMessage", request))["result"]["task"]
        answer, report = task["artifacts"]
        self.assertEqual(json.loads(base64.b64decode(answer["parts"][0]["raw"])), 42)
        self.assertEqual(
            report["parts"][0]["url"], "artifact://session/explain-analyze/" + "a" * 64
        )
        self.assertFalse(task["metadata"]["astra"]["publications"][1]["recorded"])

    async def test_pending_restart_observes_the_same_action(self):
        request = dict(post(text="wait"), configuration={"returnImmediately": True})
        first = (await self.rpc("SendMessage", request))["result"]["task"]
        item = self.app.state.bridge.items[first["id"]]
        async with asyncio.timeout(5):
            while not item.data["pending"].get("runId"):
                await item.changed.wait()
        await self.close()
        await self.open()
        response = await self.rpc("SendMessage", post(text="wait"))
        info = response["error"]["data"][0]["metadata"]
        self.assertEqual(info["taskId"], first["id"])
        self.assertEqual(info["pendingReason"], "observation_unavailable")
        final = (await self.rpc("SendMessage", request))["result"]["task"]
        self.assertEqual(first["id"], final["id"])
        self.assertEqual(
            final["metadata"]["astra"]["pendingReason"], "observation_unavailable"
        )
        self.assertEqual(final["status"]["state"], "TASK_STATE_WORKING")
        self.assertNotIn("artifacts", final)

    async def test_external_resume_supersedes_only_an_older_pause(self):
        key = await self.waiting("resume")
        path = next(Path(self.peer).glob(f"*-{key}.json"))
        await self.close()
        path.write_text(
            json.dumps(
                dict(runId="run", basis="run", status="paused", eventIndex=7, output=[])
            )
        )
        await self.open()
        paused = (await self.rpc("SendMessage", post("resume", text="wait")))["result"][
            "task"
        ]
        self.assertEqual(paused["status"]["state"], "TASK_STATE_INPUT_REQUIRED")

        for index, state in [
            (5, "TASK_STATE_INPUT_REQUIRED"),
            (8, "TASK_STATE_WORKING"),
        ]:
            path.write_text(json.dumps(dict(runId="run", resumeIndex=index)))
            frames = await self.rpc("SubscribeToTask", {"id": key})
            states = [
                f["result"]["statusUpdate"]["status"]["state"]
                for f in frames
                if "statusUpdate" in f["result"]
            ]
            self.assertEqual(states[-1], state)
            if index == 5:
                self.assertNotIn("TASK_STATE_WORKING", states)
        task = (await self.rpc("GetTask", {"id": key}))["result"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_WORKING")
        self.assertEqual(
            task["metadata"]["astra"]["pendingReason"], "observation_unavailable"
        )
        await self.close()
        await self.open()
        task = (await self.rpc("GetTask", {"id": key}))["result"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_WORKING")

    async def test_replayed_run_outcomes_and_context_ownership(self):
        outcomes = {
            "completed": "TASK_STATE_COMPLETED",
            "delegated": "TASK_STATE_COMPLETED",
            "failed": "TASK_STATE_FAILED",
            "cancelled": "TASK_STATE_CANCELED",
            "paused": "TASK_STATE_INPUT_REQUIRED",
        }
        keys = {status: await self.waiting(status) for status in outcomes}
        await self.close()
        for status, key in keys.items():
            # The fixture records a Server receipt while the bridge is offline.
            path = next(Path(self.peer).glob(f"*-{key}.json"))
            receipt = {"runId": "run", "basis": "run", "status": status, "output": []}
            path.write_text(json.dumps(receipt))
        await self.open()
        for status, expected in outcomes.items():
            with self.subTest(status=status):
                reply = await self.rpc("SendMessage", post(status, text="wait"))
                self.assertIn("result", reply)
                task = reply["result"]["task"]
                self.assertEqual(task["id"], keys[status])
                self.assertEqual(task["status"]["state"], expected)
                if status == "delegated":
                    self.assertEqual(task["metadata"]["astra"]["runStatus"], status)
                continuation = await self.rpc(
                    "SendMessage", post("next-" + status, contextId=task["contextId"])
                )
                self.assertIn("error" if status == "paused" else "result", continuation)

    async def waiting(self, mid):
        response = await self.rpc(
            "SendMessage",
            dict(
                post(str(mid), text="wait"),
                configuration={"returnImmediately": True},
            ),
        )
        task = response["result"]["task"]
        item = self.app.state.bridge.items[task["id"]]
        async with asyncio.timeout(10):
            while not item.data["pending"].get("runId"):
                await item.changed.wait()
        return task["id"]

    async def test_failed_stop_commit_can_be_retried(self):
        key = await self.waiting("retry-stop")
        item = self.app.state.bridge.items[key]
        with patch("os.replace", side_effect=OSError("disk full")):
            failed = await self.rpc("CancelTask", {"id": key})
        self.assertEqual(failed["error"]["code"], -32603)
        self.assertNotIn("disk full", json.dumps(failed))
        info = failed["error"]["data"][0]["metadata"]
        self.assertEqual(info["taskId"], key)
        self.assertEqual(info["retryable"], "true")
        self.assertFalse(item.stopping())
        retried = await self.rpc("CancelTask", {"id": key})
        self.assertEqual(retried["result"]["status"]["state"], "TASK_STATE_CANCELED")

    async def test_uncertain_stop_commit_recovers_after_restart(self):
        key = await self.waiting("uncertain-stop")
        with self.fail_directory_sync():
            failed = await self.rpc("CancelTask", {"id": key})
        info = failed["error"]["data"][0]["metadata"]
        self.assertEqual(info["taskId"], key)
        self.assertEqual(info["retryable"], "false")
        self.assertIn("error", await self.rpc("CancelTask", {"id": key}))
        await self.close()
        await self.open()
        item = self.app.state.bridge.items[key]
        async with self.app.router.lifespan_context(self.app):
            await asyncio.wait_for(item.worker, 5)
            self.assertEqual(item.state(), t.TASK_STATE_CANCELED)

    async def test_queued_stop_restarts_without_a_poll_or_resubmission(self):
        keys = [await self.waiting(name) for name in ("first", "second", "untouched")]
        await self.close()
        await self.open()
        bridge = self.app.state.bridge
        entered = asyncio.Event()
        original = Client._send

        async def block(client, method, rid, data):
            if method == "turn/interrupt":
                entered.set()
                await asyncio.Event().wait()
            return await original(client, method, rid, data)

        async with asyncio.timeout(6):
            with (
                patch.object(Client, "_send", block),
                patch("astra_a2a.STOP_WAIT", 0.15),
            ):
                first = await self.rpc("CancelTask", {"id": keys[0]})
                await entered.wait()
                second = await self.rpc("CancelTask", {"id": keys[1]})
                for reply in (first, second):
                    self.assertEqual(
                        reply["result"]["status"]["state"], "TASK_STATE_WORKING"
                    )
                    self.assertTrue(reply["result"]["metadata"]["astra"]["stopPending"])
                await self.close()
            await self.open()
            bridge = self.app.state.bridge
            sent = []

            async def track(client, method, rid, data):
                if method.startswith("turn/"):
                    sent.append((method, client.current["key"]["actionId"]))
                return await original(client, method, rid, data)

            with patch.object(Client, "_send", track):
                async with self.app.router.lifespan_context(self.app):
                    self.assertIsNone(bridge.items[keys[2]].worker)
                    await asyncio.gather(*(bridge.items[k].worker for k in keys[:2]))
                    self.assertCountEqual(
                        sent, [("turn/interrupt", k) for k in keys[:2]]
                    )
                    for k in keys[:2]:
                        self.assertEqual(bridge.items[k].state(), t.TASK_STATE_CANCELED)

    async def test_reconnect_waits_for_permanent_stop_rejection(self):
        key = await self.waiting("slow-denial")
        bridge = self.app.state.bridge
        item = bridge.items[key]
        send, write = Client._send, bridge.outbox.write
        release = threading.Event()
        reopened = asyncio.Event()
        methods = []

        def gated(name, data):
            if data.get("stopError") and not release.wait(4):
                raise OSError("test gate timed out")
            write(name, data)

        async def disconnect(client, method, rid, data):
            if method.startswith("turn/"):
                methods.append(method)
                if len(methods) == 1:
                    client.proc.stdin.close()
                    raise Rejected(
                        method, {"message": "denied", "data": {"code": "scope_denied"}}
                    )
            result = await send(client, method, rid, data)
            if method == "initialize":
                reopened.set()
            return result

        async with asyncio.timeout(6):
            with (
                patch.object(Client, "_send", disconnect),
                patch.object(bridge.outbox, "write", gated),
            ):
                cancel = asyncio.create_task(self.rpc("CancelTask", {"id": key}))
                try:
                    await reopened.wait()
                    self.assertTrue(item.write_lock.locked())
                finally:
                    release.set()
                    response = await cancel
                    await item.worker
        self.assertEqual(methods[0], "turn/interrupt")
        self.assertTrue(methods[1:])
        self.assertEqual(set(methods[1:]), {"turn/observe"})
        self.assertEqual(
            response["result"]["metadata"]["astra"]["stopError"], "scope_denied"
        )
        self.assertNotIn("receipt", item.data)

    async def test_rejected_stop_write_failure_allows_explicit_retry(self):
        for detached in (False, True):
            with self.subTest(detached=detached):
                async with asyncio.timeout(5):
                    await self.check_failed_denial(detached)

    async def check_failed_denial(self, detached):
        key = await self.waiting("disk-" + str(detached))
        if detached:
            await self.close()
            await self.open()
        bridge = self.app.state.bridge
        item = bridge.items[key]
        send, write = Client._send, bridge.outbox.write
        attempts = []

        def full(name, data):
            if data.get("stopError"):
                raise OSError("disk full")
            write(name, data)

        async def deny(client, method, rid, data):
            if method == "turn/interrupt":
                attempts.append(method)
                if len(attempts) == 1:
                    raise Rejected(
                        method, {"message": "denied", "data": {"code": "scope_denied"}}
                    )
            return await send(client, method, rid, data)

        with patch.object(Client, "_send", deny):
            with patch.object(bridge.outbox, "write", full):
                result = await self.rpc("CancelTask", {"id": key})
                info = result["result"]["metadata"]["astra"]
                self.assertFalse(info["stopPending"])
                self.assertEqual(info["stopError"], "scope_denied")
                self.assertFalse(info["stopErrorPersisted"])
                self.assertNotIn("receipt", item.data)
                self.assertEqual(len(attempts), 1)
            if detached:
                await self.close()
                await self.open()
                recovered = self.app.state.bridge.items[key]
                self.assertFalse(recovered.stopping())
                self.assertEqual(recovered.data["stopError"], "scope_denied")
                self.assertNotIn(
                    "stopErrorPersisted", recovered.task().metadata["astra"]
                )
            retry = (await self.rpc("CancelTask", {"id": key}))["result"]
            self.assertEqual(retry["status"]["state"], "TASK_STATE_CANCELED")
            self.assertNotIn("stopError", retry["metadata"]["astra"])
            self.assertEqual(len(attempts), 2)

    async def test_permanent_stop_rejection_survives_restart(self):
        for detached in (True, False):
            with self.subTest(detached=detached):
                async with asyncio.timeout(5):
                    await self.check_permanent_stop(detached)

    async def check_permanent_stop(self, detached):
        key = await self.waiting(str(detached))
        if detached:
            await self.close()
            await self.open()
        item = self.app.state.bridge.items[key]
        original = Client._send
        attempts = []

        async def deny(client, method, rid, data):
            if method == "turn/interrupt":
                attempts.append(method)
                raise Rejected(
                    method,
                    {
                        "message": "denied",
                        "data": {"code": "scope_denied", "retryable": False},
                    },
                )
            return await original(client, method, rid, data)

        with patch.object(Client, "_send", deny):
            reply = await self.rpc("CancelTask", {"id": key})
            info = reply["result"]["metadata"]["astra"]
            self.assertEqual(info["stopError"], "scope_denied")
            self.assertFalse(info["stopPending"])
            if detached:
                await item.worker
            self.assertNotIn("receipt", item.data)
            await self.close()
            await self.open()
            bridge = self.app.state.bridge
            bridge._recover_stop(bridge.items[key])
            self.assertIsNone(bridge.items[key].worker)
            task = (await self.rpc("GetTask", {"id": key}))["result"]
            self.assertEqual(task["metadata"]["astra"]["stopError"], "scope_denied")
            await bridge.items[key].worker
            self.assertEqual(attempts, ["turn/interrupt"])
        result = await self.rpc("CancelTask", {"id": key})
        self.assertEqual(result["result"]["status"]["state"], "TASK_STATE_CANCELED")
        self.assertNotIn("stopError", result["result"]["metadata"]["astra"])

    async def test_reconnect_owns_stop_retry(self):
        for late in (False, True):
            with self.subTest(late=late):
                await self.check_stop_handoff(late)

    async def check_stop_handoff(self, late):
        key = await self.waiting(f"retry-handoff-{late}")
        bridge = self.app.state.bridge
        item = bridge.items[key]
        item.stop_delay = 60
        send = Client._send
        recovering, release = asyncio.Event(), asyncio.Event()
        pipes = []

        async def gate(client, method, rid, data):
            if method == "turn/interrupt":
                pipes.append(client.proc)
                if len(pipes) == 1:
                    if late:
                        client.proc.stdin.close()
                        await recovering.wait()
                    raise Rejected(
                        method, {"message": "temporary", "data": {"retryable": True}}
                    )
                if len(pipes) == 2:
                    recovering.set()
                    await release.wait()
            return await send(client, method, rid, data)

        async with asyncio.timeout(5):
            with (
                patch.object(Client, "_send", gate),
                patch("astra_a2a.STOP_WAIT", 0.15),
            ):
                await self.rpc("CancelTask", {"id": key})
                await asyncio.gather(*bridge.operations)
                timer = item.retry_stop
                if not late:
                    self.assertIsNotNone(timer)
                    pipes[0].stdin.close()
                try:
                    await recovering.wait()
                    if timer:
                        self.assertTrue(timer.cancelled())
                    self.assertIsNone(item.retry_stop)
                    await self.rpc("CancelTask", {"id": key})
                    await asyncio.gather(*bridge.operations)
                    self.assertEqual(len(pipes), 2)
                    self.assertIsNot(pipes[0], pipes[1])
                finally:
                    release.set()
                    await item.worker
                self.assertEqual(item.state(), t.TASK_STATE_CANCELED)

    async def test_shutdown_flushes_independent_rejections_after_failures(self):
        keys = [await self.waiting(str(i)) for i in range(3)]
        bridge = self.app.state.bridge
        write = bridge.outbox.write
        flushing = False
        attempts = []

        def partial(name, data):
            if data.get("stopError"):
                if flushing:
                    attempts.append(name)
                if not flushing or name != keys[1]:
                    raise OSError("write failed")
            write(name, data)

        denied = Rejected(
            "turn/interrupt", {"message": "denied", "data": {"code": "scope_denied"}}
        )
        with (
            patch.object(bridge.outbox, "write", partial),
            patch.object(Client, "interrupt", side_effect=denied),
        ):
            for key in keys:
                task = (await self.rpc("CancelTask", {"id": key}))["result"]
                self.assertFalse(task["metadata"]["astra"]["stopErrorPersisted"])
            flushing = True
            try:
                with self.assertRaises(ExceptionGroup) as errors:
                    await self.close()
            finally:
                await self.open()
        self.assertCountEqual(attempts, keys)
        self.assertEqual(len(errors.exception.exceptions), 2)
        recovered = self.app.state.bridge.items[keys[1]]
        self.assertFalse(recovered.stopping())
        self.assertEqual(recovered.data["stopError"], "scope_denied")

    async def test_live_stop_retries_only_after_transient_failure(self):
        await self.check_stop_retry(explicit=True)
        await self.check_stop_retry(explicit=False)

    async def check_stop_retry(self, explicit):
        key = await self.waiting(str(explicit))
        item = self.app.state.bridge.items[key]
        original = item.client.interrupt
        failed, entered, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        calls = 0

        async def interrupt():
            nonlocal calls
            calls += 1
            if calls == 1:
                failed.set()
                raise Rejected(
                    "turn/interrupt",
                    {
                        "message": "temporary",
                        "data": {"code": "credentials_unavailable"},
                    },
                )
            entered.set()
            await release.wait()
            return await original()

        item.stop_delay = 60 if explicit else 0
        with (
            patch.object(item.client, "interrupt", interrupt),
            patch("astra_a2a.STOP_WAIT", 0.15),
        ):
            async with asyncio.timeout(5):
                await self.rpc("CancelTask", {"id": key})
                await failed.wait()
                if explicit:
                    await self.rpc("CancelTask", {"id": key})
                await entered.wait()
                await self.rpc("CancelTask", {"id": key})
                release.set()
                await item.worker
                self.assertEqual(calls, 2)
                self.assertEqual(item.state(), t.TASK_STATE_CANCELED)

    async def test_terminal_fits_last_stream_slot(self):
        key = await self.waiting("last-slot")
        bridge = self.app.state.bridge
        item = bridge.items[key]
        stream = bridge.stream(item, 0)
        await anext(stream)
        for _ in range(31):
            item.notify("item/started")
            item.notify("item/completed")
        # Stop intent and terminal receipt fill the last two slots.
        await self.rpc("CancelTask", {"id": key})
        updates = [event async for event in stream]
        self.assertEqual(len(updates), 64)
        self.assertEqual(updates[-1].status.state, t.TASK_STATE_CANCELED)
        self.assertFalse(item.subscribers)

    async def test_two_streams_keep_order_and_isolate_overflow(self):
        key = await self.waiting("streams")
        bridge = self.app.state.bridge
        item = bridge.items[key]
        fast, slow = bridge.stream(item, 0), bridge.stream(item, 0)
        async with asyncio.timeout(5):
            await anext(fast)
            await anext(slow)
            for name in ("item/started", "item/completed"):
                item.notify(name)
                self.assertEqual((await anext(fast)).metadata["astra"]["event"], name)
            for name in ("item/started", "item/completed"):
                self.assertEqual((await anext(slow)).metadata["astra"]["event"], name)
            for _ in range(65):
                item.notify("turn/status")
                await anext(fast)

            with self.assertRaises(InternalError):
                await anext(slow)
            await self.rpc("CancelTask", {"id": key})
            events = [update async for update in fast]
            self.assertEqual(events[-1].status.state, t.TASK_STATE_CANCELED)
            self.assertFalse(item.subscribers)

    async def test_live_stop_wait_expires_without_canceling_delivery(self):
        key = await self.waiting("live")
        item = self.app.state.bridge.items[key]
        entered, release = asyncio.Event(), asyncio.Event()
        original = item.client.interrupt

        async def delayed():
            entered.set()
            await release.wait()
            await original()

        async with asyncio.timeout(5):
            with (
                patch.object(item.client, "interrupt", delayed),
                patch("astra_a2a.STOP_WAIT", 0.15),
            ):
                reply = await self.rpc("CancelTask", {"id": key})
                await entered.wait()
                self.assertTrue(reply["result"]["metadata"]["astra"]["stopPending"])
                release.set()
                await item.worker
                self.assertEqual(item.state(), t.TASK_STATE_CANCELED)

    async def test_shutdown_wakes_subscriber_waiting_for_control_slot(self):
        key = await self.waiting("shutdown")
        await self.close()
        await self.open()
        bridge = self.app.state.bridge
        item = bridge.items[key]
        async with asyncio.timeout(5), bridge.stop_slot:
            with patch("astra_a2a.STOP_WAIT", 0.15):
                await self.rpc("CancelTask", {"id": key})
            stream = bridge.stream(item, 0)
            await anext(stream)
            waiting = asyncio.create_task(anext(stream, None))
            await bridge.close()
            await waiting
            self.assertIsNone(await anext(stream, None))
            self.assertFalse(item.subscribers)

    async def test_stalled_stop_yields_to_the_next_action(self):
        a, b = await self.waiting("a"), await self.waiting("b")
        await self.close()
        await self.open()
        bridge = self.app.state.bridge
        original = bridge._drive
        entered, release = asyncio.Event(), asyncio.Event()
        commit_gate = threading.Event()
        write = bridge.outbox.write
        attempts = []

        def delay_second_stop(name, data):
            if name == b and data["pending"]["stopPending"]:
                if not commit_gate.wait(5):
                    raise OSError("test stop commit gate timed out")
            write(name, data)

        async def drive(item, request, thread):
            attempts.append(item.key["actionId"])
            if len(attempts) == 1:
                entered.set()
                await release.wait()
                raise TimeoutError("control deadline")
            await original(item, request, thread)

        async with asyncio.timeout(8):
            with (
                patch.object(bridge, "_drive", drive),
                patch.object(bridge.outbox, "write", delay_second_stop),
                patch("astra_a2a.STOP_WAIT", 0.15),
            ):
                await self.rpc("CancelTask", {"id": a})
                await entered.wait()
                owner = bridge.items[a].worker
                await self.rpc("CancelTask", {"id": a})
                self.assertIs(bridge.items[a].worker, owner)
                try:
                    response = await self.rpc("CancelTask", {"id": b})
                    info = response["error"]["data"][0]["metadata"]
                    self.assertEqual(info["taskId"], b)
                    self.assertEqual(info["retryable"], "true")
                finally:
                    commit_gate.set()
                # The HTTP deadline can expire before the shielded durable Stop
                # commit completes. Wait for that commit before joining its worker.
                commit = bridge.items[b].stop_commit
                if commit is not None:
                    await asyncio.shield(commit)
                next_worker = bridge.items[b].worker
                self.assertIsNotNone(next_worker)
                release.set()
                await asyncio.gather(owner, next_worker)
        self.assertEqual(attempts, [a, b, a])
        for key in (a, b):
            self.assertEqual(bridge.items[key].state(), t.TASK_STATE_CANCELED)

    async def test_get_and_cancel_when_execution_is_full(self):
        detached = await self.waiting("prior")
        await self.close()
        await self.open()
        bridge = self.app.state.bridge
        live = await asyncio.gather(*(self.waiting(i) for i in range(15)))
        self.assertEqual(len(bridge.workers), 15)
        await self.waiting(15)
        self.assertEqual(len(bridge.workers), 16)
        self.assertIn("error", await self.rpc("SendMessage", post("overflow")))
        snapshot = await self.rpc("GetTask", {"id": detached, "historyLength": 0})
        self.assertEqual(snapshot["result"]["id"], detached)
        self.assertEqual(snapshot["result"]["status"]["state"], "TASK_STATE_WORKING")
        self.assertNotIn("history", snapshot["result"])
        duplicate = await self.rpc(
            "SendMessage",
            dict(post("prior", text="wait"), configuration={"returnImmediately": True}),
        )
        self.assertEqual(duplicate["result"]["task"]["id"], detached)
        retries = await asyncio.gather(
            *(self.unresolved(post("prior", text="wait")) for _ in range(16))
        )
        self.assertEqual(set(retries), {detached})
        self.assertEqual(len(bridge.items), 17)
        self.assertIsNone(bridge.items[detached].worker)
        response = await self.rpc("CancelTask", {"id": detached})
        self.assertEqual(response["result"]["status"]["state"], "TASK_STATE_CANCELED")
        self.assertEqual(len(bridge.workers), 16)
        self.assertEqual(
            (await self.rpc("CancelTask", {"id": live[0]}))["result"]["status"][
                "state"
            ],
            "TASK_STATE_CANCELED",
        )

    async def test_recover_after_lost_first_reply(self):
        await self.close()
        await self.open("recover")
        task = (await self.rpc("SendMessage", post()))["result"]["task"]
        self.assertEqual(task["artifacts"][0]["parts"][0]["text"], "turn/start")
        self.assertEqual(len(list(Path(self.directory.name).glob("*.json"))), 1)


class Loopback(unittest.IsolatedAsyncioTestCase):
    """Exercise the actual HTTP admission, response and lifespan boundaries."""

    async def asyncSetUp(self):
        peer = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, ASTRA_STDIO_FIXTURE_DIR=peer))
        self.directory = self.enterContext(tempfile.TemporaryDirectory())
        sock = self.enterContext(socket.socket())
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        app = await build_app(
            "bridge", self.directory, TOKEN, executable=FIXTURE, port=port
        )
        self.bridge = app.state.bridge
        self.server = build_server(app, port)
        self.serving = asyncio.create_task(self.server.serve(sockets=[sock]))
        self.addAsyncCleanup(self.stop)
        async with asyncio.timeout(5):
            while not self.server.started:
                if self.serving.done():
                    await self.serving
                    self.fail("server stopped during startup")
                await asyncio.sleep(0.01)
        self.http = await self.enterAsyncContext(
            httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}",
                trust_env=False,
                headers={"Authorization": "Bearer " + TOKEN, "A2A-Version": "1.0"},
            )
        )

    async def stop(self):
        self.server.should_exit = True
        await asyncio.wait_for(asyncio.shield(self.serving), 6)

    def request(self, method, params):
        return self.http.build_request(
            "POST",
            "/a2a",
            json={
                "jsonrpc": "2.0",
                "id": "a",
                "method": method,
                "params": params,
            },
        )

    async def rpc(self, method, params):
        response = await self.http.send(self.request(method, params))
        response.raise_for_status()
        return response.json()

    async def waiting(self):
        result = await self.rpc(
            "SendMessage",
            dict(post(text="wait"), configuration={"returnImmediately": True}),
        )
        return {"id": result["result"]["task"]["id"]}

    async def test_numeric_precision_before_protobuf_and_deduplication(self):
        async def send(method, options):
            params = dict(post(), metadata={"astra": "OPTIONS"})
            raw = self.request(method, params).content.replace(
                b'"OPTIONS"', options.encode()
            )
            response = await self.http.post(
                "/a2a", content=raw, headers={"Content-Type": "application/json"}
            )
            response.raise_for_status()
            return response.json()

        for method in ("SendMessage", "SendStreamingMessage"):
            for options in (
                '{"budget":{"timeoutSeconds":1.99999999999999999}}',
                '{"budget":{"hardTurnLimit":3.0000000000000001}}',
                '{"outputSchema":{"type":"number","enum":[0.10000000000000001]}}',
                '{"outputSchema":{"type":"object","enum":[{"x":1e-400}]}}',
                '{"outputSchema":{"type":"integer","enum":[9007199254740993]}}',
                '{"outputSchema":{"type":"number","enum":[1e-999999999999999999999]}}',
            ):
                with self.subTest(method=method, options=options):
                    reply = await send(method, options)
                    self.assertEqual(reply["id"], "a")
                    self.assertEqual(reply["error"]["code"], -32602)
        self.assertFalse(self.bridge.messages)
        first = await send("SendMessage", '{"budget":{"timeoutSeconds":2.0}}')
        replay = await send("SendMessage", '{"budget":{"timeoutSeconds":2e0}}')
        self.assertEqual(first["result"]["task"]["id"], replay["result"]["task"]["id"])
        lossy = await send(
            "SendMessage", '{"budget":{"timeoutSeconds":1.99999999999999999}}'
        )
        self.assertEqual(lossy["error"]["code"], -32602)

    async def test_full_subscriptions_leave_room_for_get_and_cancel(self):
        key = await self.waiting()
        streams = []
        try:
            for _ in range(48):
                response = await self.http.send(
                    self.request("SubscribeToTask", key), stream=True
                )
                streams.append(response)
                self.assertEqual(response.status_code, 200)
                self.assertIn("text/event-stream", response.headers["content-type"])
            for method, params in (
                ("SubscribeToTask", key),
                ("SendMessage", post("overflow")),
                ("SendStreamingMessage", post("overflow")),
            ):
                extra = await self.http.send(self.request(method, params), stream=True)
                try:
                    self.assertEqual(extra.status_code, 503)
                    self.assertEqual(extra.headers["Retry-After"], "1")
                finally:
                    await extra.aclose()
            self.assertEqual(len(self.bridge.items), 1)
            self.assertEqual(
                (await self.rpc("GetTask", key))["result"]["id"], key["id"]
            )
            page = await self.rpc("ListTasks", {})
            self.assertEqual(page["result"]["tasks"][0]["id"], key["id"])
            stopped = await self.rpc("CancelTask", key)
            self.assertEqual(
                stopped["result"]["status"]["state"], "TASK_STATE_CANCELED"
            )
            updates = await asyncio.gather(*(r.aread() for r in streams))
            self.assertTrue(all(b"TASK_STATE_CANCELED" in body for body in updates))
            self.assertIn("result", await self.rpc("SendMessage", post("next")))
        finally:
            await asyncio.gather(*(r.aclose() for r in streams))

    async def test_shutdown_reaps_child_with_blocking_request(self):
        self.assertIsNotNone(self.server.config.timeout_graceful_shutdown)
        self.server.config.timeout_graceful_shutdown = 1
        request = asyncio.create_task(self.rpc("SendMessage", post(text="wait")))
        try:
            async with asyncio.timeout(4):
                while not self.bridge.items:
                    await asyncio.sleep(0.01)
                item = next(iter(self.bridge.items.values()))
                while not item.data["pending"].get("runId"):
                    await item.changed.wait()
                child = item.client.proc
                await self.stop()
            response = await request
            self.assertEqual(
                response["error"]["data"][0]["metadata"]["taskId"], item.key["actionId"]
            )
            self.assertIsNotNone(child.returncode)
            self.assertFalse(item.stopping())
            self.assertNotIn("receipt", item.data)
            lock = Outbox(self.directory)
            lock.close()
        finally:
            await asyncio.gather(request, return_exceptions=True)

    async def test_cancel_deadline_includes_stop_commit(self):
        key = await self.waiting()
        item = self.bridge.items[key["id"]]
        release = threading.Event()
        entered = asyncio.Event()
        loop = asyncio.get_running_loop()
        write = self.bridge.outbox.write

        def gate(name, data):
            if data["pending"]["stopPending"]:
                loop.call_soon_threadsafe(entered.set)
                if not release.wait(5):
                    raise OSError("test gate timed out")
            write(name, data)

        with (
            patch.object(self.bridge.outbox, "write", gate),
            patch("astra_a2a.STOP_WAIT", 0.1),
        ):
            cancel = asyncio.create_task(self.rpc("CancelTask", key))
            try:
                async with asyncio.timeout(2):
                    await entered.wait()
                    reply = await asyncio.shield(cancel)
                    # Retrying after timeout must share the still-pending write.
                    retries = await asyncio.gather(
                        *(self.rpc("CancelTask", key) for _ in range(4))
                    )
                self.assertFalse(item.stopping())
                self.assertEqual(len(self.bridge.operations), 1)
                for response in (reply, *retries):
                    info = response["error"]["data"][0]["metadata"]
                    self.assertEqual(info["taskId"], key["id"])
                    self.assertEqual(info["retryable"], "true")
            finally:
                release.set()
                await cancel
            await asyncio.wait_for(item.worker, 3)
            self.assertEqual(item.state(), t.TASK_STATE_CANCELED)


if __name__ == "__main__":
    unittest.main()
