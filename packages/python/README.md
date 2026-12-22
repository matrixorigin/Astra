# Astra stdio v1 for Python

Use Python 3.11 or newer. Add this directory to your application's import path
and configure a [trusted caller profile](../../docs/reference/cli-commands.md#stdio-app-server).
The module uses only the standard library.

```python
from astra_stdio import Client


async def summarize(outbox):
    client = Client("reviewer", save=outbox.save)
    result = await client.run(
        {"input": [{"type": "text", "text": "Summarize the discussion."}]}
    )
    if "pending" in result:
        return result
    await outbox.accept_receipt(result)
    return result
```

The host supplies an async `save(record)` that durably stores the record,
including request content, in protected storage before returning. Serialize
ownership of each action. On restart call `await client.run(pending=record)`.
The client binds the original thread, checks the profile revision and scope,
and observes the original action. It retries an explicit pending Stop instead
if one was saved. It never repeats the submission. A transport failure before
creating the action raises an exception. Preserve the saved record on any
uncertain outcome, including a failed approval callback.
Pending results include a separate `reason` from the last attempt, such as
`observation_unavailable`, `pipe_lost` or `rpc_timeout`. The bridge exposes
this diagnostic in task metadata as `astra.pendingReason` and in blocking
SendMessage error metadata. It is local to the current bridge process.
Host callback errors propagate directly. Only transport failures and explicit
deferrals trigger automatic reattachment. The client commits Stop to the
saved record before sending an interrupt or selecting it on reconnect.
An optional `stop_requested` event is checked during reattachment. Setting it
adds a Stop request. Clearing it cannot revoke a saved Stop.
`Rejected.method` identifies the RPC that failed. Retire it only after
durably accepting the outcome. A paused Run can still need recovery.

The SDK checks the exact UTF-8 request frame against the 8 MiB limit
before saving a new action. Adjacent deltas from the same model item can
arrive combined. Under pressure the SDK stops forwarding previews until
an answer snapshot arrives. Queued previews yield to required events.
When a callback awaits an RPC, the reader can buffer up to 2,048 events
or 16 MiB to reach the reply. Exceeding either limit triggers recovery
by action key. Keep callbacks short and use the receipt for the final answer.
Use separate clients for concurrent discovery and execution.

Pass `event=async_callback` to `run` for notifications. Supply an optional
async `approve(approval)` at construction and send `permissionMode="prompt"`
in the request to enable single-use approvals. Only literal `True` grants
permission. If guidance or Stop closes an approval before the callback returns,
the SDK cancels the callback task and continues observing the action.
Use a cancellation-safe callback to dismiss the prompt.
The CLI checks the original login before granting a local action. If guidance
replaces the prompt during token refresh, the old decision is discarded
without waiting for the issuer. An explicit
retryable `credentials_busy` rejection allows at most two retries of the same
approval or live Stop on that connection. An unresolved approval returns a
pending action and credential reason. A failed Stop leaves the saved Stop
intent intact. Reattachment retries observation or Stop with the original key
and configured retry budget. If reconnect initialization reports unavailable
credentials, `run` returns the saved action, Stop intent and reason after cleanup.
An initial login failure still raises an error. Resume the action without
replaying an approval decision. Other approval errors propagate.

On shutdown the client waits for the CLI to finish any in-flight credential
rotation. It returns as soon as the child exits and forces termination after
22 seconds. A turn timeout bounds admission separately from this cleanup.

Call `await client.guide(text, intent_id)` or `await client.interrupt()`
while attached. To bound a local wait, use `asyncio.wait` with a running task.
Cancelling a local task closes the pipe without requesting Stop.

Run `python3 -m unittest discover -s packages/python` from the repository root.

## A2A 1.0 bridge

The optional [official A2A SDK](https://github.com/a2aproject/a2a-python)
provides the JSON-RPC binding and SSE transport. The adapter runs on a trusted
POSIX host. It listens only on `127.0.0.1`. Each instance serves one bearer
principal, one CLI profile and one private delivery outbox. Do not expose a
shared local profile to different principals.

Configure a [caller profile](../../docs/reference/cli-commands.md#stdio-app-server)
with `interrupt: true`. For a model-only service, omit `workspace` and `tools`.
Use a dedicated login for the service. Supply a stable, randomly generated
bearer through `ASTRA_A2A_TOKEN` from a secret manager. The launcher removes
it from the environment before spawning Astra. Never use a Server login token
as the bridge token. Run the following from `packages/python`.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-a2a.txt
.venv/bin/python astra_a2a.py --caller-profile reviewer \
  --outbox "$HOME/.astra/a2a/reviewer" --port 8765
```

Discovery at `GET /.well-known/agent-card.json` is public. All RPCs require
`Authorization: Bearer …`. Send `A2A-Version: 1.0` to `POST /a2a`.
For example, send a message with a client-generated stable ID.

```bash
curl -sS http://127.0.0.1:8765/a2a \
  -H "Authorization: Bearer $ASTRA_A2A_TOKEN" \
  -H 'A2A-Version: 1.0' -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":"1","method":"SendMessage","params":{"message":{"role":"ROLE_USER","messageId":"example-001","parts":[{"text":"What is 17 plus 25?"}]},"metadata":{"astra":{"outputSchema":{"type":"integer"}}}}}'
```

| A2A operation | Astra behavior |
| --- | --- |
| `SendMessage` | Create a Session or continue a known `contextId`. Use `configuration.returnImmediately` for asynchronous work. |
| `SendStreamingMessage` | Send the initial Task, progress, completed artifacts and status updates over SSE. |
| `GetTask`, `ListTasks` | Read the caller's delivery records. Get reattaches to an unresolved action. List uses SDK filters and pagination. |
| `SubscribeToTask` | Attach to a running task. Disconnecting does not request Stop. |
| `CancelTask` | Save Stop intent before interrupting. Report canceled only after confirmation. |

By default, `SendMessage` waits for completion or interruption. If observation
ends earlier, the JSON-RPC error includes the original `taskId` in
`error.data[0].metadata`. Call `GetTask` with that ID. Each SSE subscriber
has room for 64 pending updates. A subscriber that falls behind must
reconnect after the stream error. Other subscribers continue in order.

The launcher uses a Uvicorn concurrency limit of 64. At 48 active RPCs
(including SSE streams), the bridge admits only `GetTask`, `ListTasks` and
`CancelTask`. Other calls receive HTTP 503 with `Retry-After` before submission.
This leaves headroom for controls. Uvicorn can still reject connections
at its own limit.

The bridge permits 16 concurrent execution or observation processes.
At capacity, `GetTask` and asynchronous duplicate submissions still return
the last saved Task. Blocking retries of a pending submission return a
retryable error with the original task ID. A later `GetTask` can reattach
when a slot is free.
Active tasks receive Stop on their existing pipe. Transient delivery failures
retry with backoff. Repeating `CancelTask` advances a scheduled retry and
shares any in-flight attempt. Reconnection cancels the previous pipe's retry
timer and takes over delivery. Detached cancellations share one separate
control pipe slot, so they can proceed at capacity.
The 10-second `CancelTask` wait includes checking the outbox and saving Stop.
A retryable unconfirmed error includes `error.data[0].metadata.taskId`.
If the check timed out, no Stop was queued by this request. A write that
already started continues. Check `GetTask` and retry `CancelTask` with the
same task ID if the task is still active and no Stop is pending.
A returned Task with `metadata.astra.stopPending=true` means Stop was
saved and delivery continues.
Repeated requests for the same task share any outstanding Stop write.
If saving Stop fails before file replacement, retry the same task ID after
restoring storage. If directory sync fails after replacement, the error
has `retryable=false`. Reopen the outbox and check `GetTask` before retrying.
Detached attempts release their slot after 60 seconds and retry with backoff.
A permanent rejection sets `metadata.astra.stopError` to the rejection code
and `stopPending` to false. The task remains observable. Reconnection waits
for pending writes. Only an explicit `CancelTask` retries a recorded rejection.

If saving the rejection fails, `metadata.astra.stopErrorPersisted=false`
indicates that only the running bridge remembers it. Restore storage before
restarting. The next task write or orderly shutdown retries the local save.
Shutdown attempts each outstanding save, releases the outbox lock and reports
any write failures together. If a save fails or the process crashes before
it succeeds, the earlier pending Stop can remain on disk.
Startup resumes saved pending Stops and never resubmits the original action.

The Task ID is the client action UUID, available before Run admission. The
context ID is the Session ID. `metadata.astra.runId` identifies the bound
Run. A new `messageId` with a live `taskId` sends guidance if enabled. Use the
previous `contextId` and omit `taskId` to continue after settlement. A replay
with the same message ID and content returns the original action, even across
restarts. Conflicting content is rejected. Pending actions are observed using
the saved key. Terminal results come from accepted receipts. A submission
without conclusive evidence remains pending. Do not resubmit it under a new ID.
An observation or control rejection cannot settle the original submission.
If the SSE stream closes while a task is pending, use `GetTask` or
`SubscribeToTask` with the same ID to reattach.

A delegated root Run settles the A2A task as `TASK_STATE_COMPLETED` with
`metadata.astra.runStatus="delegated"`. This confirms the handoff only.
Downstream work has its own outcome. A paused Run keeps the context active.
After an external resume, use `GetTask` or `SubscribeToTask` to follow the
same task. A newer resume event for that Run clears the saved pause and
restores `TASK_STATE_WORKING`. If observation stops, check
`metadata.astra.pendingReason` and reconnect with the same task ID.

`metadata.astra.guidance` maps each guidance message ID to `pending`,
`acknowledged`, `applied` or `returned`. An acknowledgment confirms receipt.
Only the last two states report what the Run did with that guidance.
These dispositions survive restart and duplicate delivery. Newly acknowledged
guidance appears in first-confirmation order. A duplicate acknowledgment
does not move a message. A positive `historyLength` selects the most recent
messages. Older records without stored guidance content retain only
their dispositions.

The bridge requests deny mode. Approvals requiring a human remain available
through the direct stdio clients. The bridge accepts text, negotiated inline
images (`raw` with `mediaType`), and same-session immutable report handles
(`url` with the `artifact://session/explain-analyze/` scheme). No filesystem
paths or HTTP downloads are resolved. Use `metadata.astra` for `allowTools`,
`budget` and `outputSchema`. Budget values must be integers within the
profile limits. Before converting a submission to protobuf or checking
its message ID, the bridge rejects integers outside ±(2^53 − 1) and decimal
values that would change on a round trip through a double. This returns
JSON-RPC error `-32602` for both ordinary and streaming submissions.
Returned JSON uses `raw` and `application/json`
to preserve integer precision. Check `metadata.astra.outputError` on mismatch.
Push notifications and extended cards are disabled.

The bridge publishes a terminal result only after saving its receipt. If
the write fails, query the same task ID to recover the result. A Stop saved
during reconnection takes precedence over read-only observation. The bridge
owns submission and any started Stop write even if the HTTP caller disconnects. Stop's
confirmation window includes checking the outbox; it has a reserved check slot
so stalled ordinary checks cannot block it. If the check or save cannot finish
in time, the caller receives a retryable unconfirmed error. A save already
started continues after the HTTP waiter times out; check the task before retrying.
Shutdown blocks new work and begins draining before Uvicorn waits for HTTP
handlers. An interrupted blocking request can recover using the original
task ID. The launcher allows HTTP handlers 10 seconds to finish. Outstanding
storage operations can take longer. Shutdown retains the outbox lock until
all write and identity-check threads finish, even if a timeout has already
cancelled a worker.
Shutdown alone does not send Stop to the Run.

Keep the outbox, its ancestor directories and their mounts in place for as
long as the outbox holds delivery history, including while the bridge is
stopped. If a check finds that a directory has disappeared, been replaced or
become a symlink, the bridge stops accepting requests. These checks cannot lock
the filesystem namespace or detect a change that occurs entirely between
checks or while stopped. An empty replacement cannot deduplicate earlier
submissions. A directory-sync failure after a record replacement also stops
new work because the replacement may already be visible.

If any part of the path was moved or replaced, or directory sync fails, stop
the bridge and restore the original outbox. With the bridge stopped, remove
only its `.astra-a2a-initialized` marker; do not remove delivery records.
The next startup must be able to open and sync the parent directory chain to
reinitialize it. This also handles a failure to invalidate the marker during a
storage error. Configure the real directory path without symlinks or `..`
components; if you previously used an alias, point the launcher at the
existing target to preserve history.

On first use, including for an existing directory without an initialization
marker, the launcher must be able to open and sync the parent directory chain.
Markers from the earlier `.initialized-*` format do not prove the full chain
and are not reused; the first start with this format likewise needs read and
search access to the ancestors. The bridge records a private marker after those
syncs succeed. Reopening the same initialized outbox through an unchanged path
needs only search permission on its ancestors. A read-only outbox is rejected
at startup. Verify ownership before restoring owner permissions. New markers
and records are owner-readable and owner-writable even if the umask removes
those permissions; the launcher does not adjust existing directory permissions.
Reuse the original message ID. A task without admission evidence may remain
pending. Duplicate identities in the outbox prevent startup.

The outbox holds private inputs, action bindings and accepted receipts.
Use an owner-only directory on a persistent local filesystem. The launcher
takes an exclusive lock and verifies the principal, profile revision and
capabilities on startup. Drain active work before rotating these or changing
the account. Protect and retain the records for the required deduplication
period. This is a single-host bridge and does not provide distributed locking.

From `packages/python`, run
`.venv/bin/python -m unittest test_astra_stdio a2a_contract` for both suites
used in CLI CI. The loopback tests use ephemeral ports and a local stdio
fixture to verify overload, cancellation deadlines and graceful shutdown.
For the real CLI integration, from the repository root run the following.

```bash
ASTRA_A2A_PYTHON="$PWD/packages/python/.venv/bin/python" \
  cargo test --locked -p astra-cli --test stdio_approval \
  official_a2a_client_through_real_stdio_submits_once -- --ignored
```
