#!/usr/bin/env python3
"""Synthetic stdio peer shared by the Node and Python client tests."""

import json
import os
import sys
import uuid
from pathlib import Path

bound = "--bound-thread" in sys.argv
profile = sys.argv[sys.argv.index("--caller-profile") + 1]
root = Path(os.environ["ASTRA_STDIO_FIXTURE_DIR"])
thread = (
    sys.argv[sys.argv.index("--bound-thread") + 1]
    if bound
    else "thread-" + str(uuid.uuid4())
)


def complete(path, key, *, lose_reply=False, **receipt):
    path.write_text(json.dumps(receipt))
    if not lose_reply:
        emit(method="turn/completed", params={**key, **receipt})


def emit(**fields):
    print(json.dumps(dict(jsonrpc="2.0", **fields)), flush=True)


for line in sys.stdin:
    request = json.loads(line)
    rid, method, params = (request[k] for k in ("id", "method", "params"))
    assert request["jsonrpc"] == "2.0" and isinstance(rid, str)
    if method == "initialize":
        if profile == "init-lost" and bound:
            with (root / "initializations").open("a") as log:
                print(thread, file=log)
            emit(
                id=rid,
                error={
                    "code": -32000,
                    "message": "unavailable",
                    "data": {"code": "credentials_unavailable", "retryable": False},
                },
            )
            continue
        assert params["protocolVersion"] == "1"
        emit(
            id=rid,
            result={
                "protocolVersion": "1",
                "callerRevision": "test",
                "actionScope": "scope",
                "capabilities": {
                    "methods": [
                        "thread/start",
                        "thread/resume",
                        "turn/start",
                        "turn/observe",
                        "turn/interrupt",
                        "turn/guide",
                    ],
                    "executionMode": "model_only_v1",
                    "inputTypes": ["text", "image", "artifactRef"],
                    "outputSchema": True,
                },
            },
        )
    elif method == "thread/resume":
        assert bound and params["threadId"] == thread
        emit(id=rid, result={"threadId": thread})
    elif method == "thread/start":
        assert not bound
        emit(id=rid, result={"threadId": thread})
    elif method in ("turn/start", "turn/observe", "turn/interrupt"):
        assert params["actionScope"] == "scope" and params["threadId"] == thread
        key = {"threadId": thread, "actionId": params["actionId"], "requestId": rid}
        path = (
            root
            / f"{uuid.UUID(thread.removeprefix('thread-'))}-{uuid.UUID(key['actionId'])}.json"
        )
        rejection = (
            {
                "start-denied": "scope_denied",
                "start-busy": "credentials_busy",
                "start-replaced": "credentials_unavailable",
            }.get(profile)
            if method == "turn/start"
            else None
        )
        if profile == "observe-denied" and method == "turn/observe":
            rejection = "scope_denied"
        if profile == "reattach-busy" and method != "turn/start":
            with (root / "attempts").open("a") as log:
                print(method, params["actionId"], file=log)
            rejection = "credentials_busy"
        if rejection:
            emit(
                id=rid,
                error={
                    "code": -32000,
                    "message": "denied",
                    "data": {
                        "code": rejection,
                        "retryable": rejection == "credentials_busy",
                    },
                },
            )
            continue
        if method != "turn/start":
            assert bound and "input" not in params
            emit(id=rid, result=key)
            if not path.exists():
                if method == "turn/interrupt":
                    complete(
                        path,
                        key,
                        basis="stopped_before_admission",
                        status="cancelled",
                        output=[],
                    )
                else:
                    emit(
                        method="turn/deferred",
                        params=dict(key, reason="action_not_visible"),
                    )
                continue
            receipt = json.loads(path.read_text())
            if receipt.get("runId"):
                emit(method="turn/admitted", params=key)
                emit(method="turn/runBound", params=dict(key, runId="run"))
            if "resumeIndex" in receipt:
                emit(
                    method="turn/status",
                    params=dict(
                        key,
                        runId="run",
                        status="resumed",
                        eventIndex=receipt["resumeIndex"],
                    ),
                )
            if "status" in receipt:
                emit(method="turn/completed", params={**key, **receipt})
            elif method == "turn/interrupt":
                complete(
                    path, key, runId="run", basis="run", status="cancelled", output=[]
                )
            elif profile == "stop-loss":
                complete(
                    path,
                    key,
                    runId="run",
                    basis="run",
                    status="completed",
                    output=[{"type": "text", "text": "turn/observe"}],
                )
            else:
                emit(
                    method="turn/deferred",
                    params=dict(key, runId="run", reason="observation_unavailable"),
                )
            continue
        with path.open("x") as started:
            json.dump({"runId": "run"}, started)
        if profile in ("reattach-busy", "init-lost"):
            emit(id=rid, result=key)
            emit(method="turn/admitted", params=key)
            break
        if profile in ("recover", "observe-denied"):
            if profile == "recover":
                complete(
                    path,
                    key,
                    lose_reply=True,
                    runId="run",
                    basis="run",
                    status="completed",
                    output=[{"type": "text", "text": "turn/start"}],
                )
            sys.exit(0)
        emit(id=rid, result=key)
        emit(method="turn/admitted", params=key)
        if profile in ("missing-run", "wrong-basis"):
            emit(
                method="turn/completed",
                params=dict(
                    key,
                    basis="run" if profile == "missing-run" else "attempt_rejected",
                    status="completed",
                    output=[],
                ),
            )
            continue
        emit(method="turn/runBound", params=dict(key, runId="run"))
        if profile == "stop-prompt":
            emit(
                method="approval/requested",
                params=dict(key, approval={"id": "approval"}),
            )
            stop = json.loads(sys.stdin.readline())
            assert stop["method"] == "turn/interrupt"
            emit(
                id=stop["id"],
                error={
                    "code": -32000,
                    "message": "busy",
                    "data": {"code": "credentials_busy", "retryable": True},
                },
            )
            retry = json.loads(sys.stdin.readline())
            assert (
                retry["method"] == stop["method"] and retry["params"] == stop["params"]
            )
            assert retry["id"] != stop["id"]
            emit(id=retry["id"], result=key)
            emit(method="approval/closed", params=dict(key, approvalId="approval"))
            complete(path, key, runId="run", basis="run", status="cancelled", output=[])
            continue
        if profile == "defer":
            emit(
                method="turn/deferred",
                params=dict(key, reason="observation_unavailable"),
            )
            continue
        if profile == "stop-loss":
            sys.exit(0)
        if profile.startswith("burst-"):
            count = int(profile.split("-")[1])
            frames = [
                {
                    "jsonrpc": "2.0",
                    "method": "item/agentMessage/delta",
                    "params": dict(
                        key,
                        runId="run",
                        model_item_id=str(i % 2) if "-mixed" in profile else "answer",
                        delta="x",
                    ),
                }
                for i in range(count)
            ]

            def preview(kind, **update):
                frames.append(
                    {
                        "jsonrpc": "2.0",
                        "method": "item/agentMessage/" + kind,
                        "params": dict(
                            key, runId="run", model_item_id="answer", **update
                        ),
                    }
                )

            if "-queued-snapshot-" in profile:
                preview("snapshot", text="repaired")
                if "-gap-" in profile:
                    preview("delta", delta="lost")
            if "-tools" in profile:
                for i in range(int(profile.split("-tools")[1])):
                    for op in ("started", "completed"):
                        frames.append(
                            {
                                "jsonrpc": "2.0",
                                "method": "item/" + op,
                                "params": dict(
                                    key,
                                    runId="run",
                                    item={
                                        "type": "dynamicToolCall",
                                        "id": str(i),
                                        "name": "read_file",
                                        "status": op,
                                    },
                                ),
                            }
                        )
            if "-snapshot-" in profile:
                # The approval RPC holds the consumer while reliable events
                # evict previews. Only a snapshot makes later deltas usable.
                if "-queued-" not in profile:
                    preview("delta", delta="unusable")
                    preview("snapshot", text="repaired")
                preview("delta", delta=" resumed")
            if "-after-" not in profile:
                print("\n".join(map(json.dumps, frames)), flush=True)
        if "outputSchema" in params:
            assert params["outputSchema"] == {"type": "integer"}
            complete(
                path,
                key,
                runId="run",
                basis="run",
                status="completed",
                output=[
                    {
                        "type": "json",
                        "value": 9007199254740993 if profile == "unsafe" else 42,
                    }
                ],
                artifacts=[
                    {
                        "status": "published",
                        "recorded": True,
                        "run_id": "run",
                        "handle": "artifact://session/explain-analyze/" + "a" * 64,
                    },
                    {
                        "status": "unavailable",
                        "recorded": False,
                        "run_id": "run",
                        "reason_code": "unavailable",
                    },
                ],
            )
            continue
        if (
            profile == "bridge"
            and method == "turn/start"
            and params["input"][0].get("text") == "wait"
        ):
            for command in sys.stdin:
                rpc = json.loads(command)
                assert rpc["params"]["actionId"] == key["actionId"]
                if rpc["method"] == "turn/guide":
                    intent = rpc["params"]["intentId"]
                    if rpc["params"]["text"] in ("Applied", "Returned"):
                        emit(
                            method="turn/userIntent" + rpc["params"]["text"],
                            params=dict(
                                key, runId="run", intentId=intent, eventIndex=8
                            ),
                        )
                    emit(id=rpc["id"], result={"intentId": intent})
                    continue
                assert rpc["method"] == "turn/interrupt"
                emit(id=rpc["id"], result=key)
                complete(
                    path, key, runId="run", basis="run", status="cancelled", output=[]
                )
                break
            continue
        if profile in (
            "prompt",
            "stale",
            "denied",
            "rotate",
            "busy",
            "replaced",
        ) or profile.startswith("burst-"):
            emit(
                method="approval/requested",
                params=dict(key, approval={"id": "approval"}),
            )
            reply = json.loads(sys.stdin.readline())
            assert (
                reply["method"] == "approval/respond"
                and reply["params"]["decision"] == "allow_once"
            )
            if profile in ("rotate", "busy", "replaced"):
                attempts = 3 if profile == "busy" else 1
                for attempt in range(attempts):
                    busy = profile != "replaced"
                    code = "credentials_busy" if busy else "credentials_unavailable"
                    emit(
                        id=reply["id"],
                        error={
                            "code": -32000,
                            "message": code,
                            "data": {"code": code, "retryable": busy},
                        },
                    )
                    if profile == "rotate" or attempt + 1 < attempts:
                        retry = json.loads(sys.stdin.readline())
                        assert retry["id"] != reply["id"]
                        assert (
                            retry["method"] == reply["method"]
                            and retry["params"] == reply["params"]
                        )
                        reply = retry
                if profile != "rotate":
                    assert not sys.stdin.readline()
                    break
            if "-after-" in profile:
                print("\n".join(map(json.dumps, frames)), flush=True)
            if profile in ("stale", "denied"):
                emit(
                    id=reply["id"],
                    error={
                        "code": -32000,
                        "message": "closed",
                        "data": {
                            "code": "approval_closed"
                            if profile == "stale"
                            else "scope_denied"
                        },
                    },
                )
            else:
                emit(id=reply["id"], result={"ok": True})
        complete(
            path,
            key,
            runId="run",
            basis="run",
            status="completed",
            output=[{"type": "text", "text": method}],
        )
    else:
        raise ValueError(method)

if profile == "settle":
    import time

    os.close(sys.stdout.fileno())
    time.sleep(2.3)
    (root / "settled").write_text("done")

if profile == "ignore-eof":
    import time

    time.sleep(15)
