# External agent invocation over stdio v1

> The [CLI reference](../reference/cli-commands.md#stdio-app-server) and
> [wire schemas](../../packages/sdk/stdio-v1.schema.json) describe the shipped
> subset. This design also describes optional extensions and delivery goals.

## Decision and ownership

The Server preserves durable restrictions version `"1"` for ordinary Runs.
Model-only and scoped-tool Runs use versions `"2"` and `"3"` respectively.
Both disable memory and skills, require deadlines and a hard round limit,
and pin the Offering. Scoped execution requires the original CLI provider.
The wire version is independent of these storage versions. The current
tool projection omits content and reports only the outcome and available
integrity metadata. The CLI supports verified session report references and
bounded JSON Schema validation. The [A2A bridge](../../packages/python/README.md#a2a-10-bridge)
uses the same client and authorized Session boundary.

**Replace the unversioned `astra serve stdio` protocol in one release.**
Upgrade the launcher, its protocol client and the CLI together. Keep the
[frozen MOI consumer](../../crates/runtime/tests/moi_fresh_astra.rs) and
its HTTP, SSE and authentication expectations unchanged. Run the existing
MOI compatibility job against the fresh Server independently of the
current CLI and Edge integration job. Ship one
decoder and one event format. Fail incompatible initialization before any
Session or Run mutation. Keep `astra chat --stdin --json` for one-shot use.

A trusted host such as Astra, Codex or Claude can submit a task, lose the
first reply and still recover the recorded answer. **Submit once. Observe by
the original key after uncertainty. Only an explicit interrupt can request
Stop.** Each process serves one dedicated Session and one active attachment
at a time. An attachment is the local stream following a start, observation
or recovered interrupt.

This document owns the wire and client behavior. The CLI uses the
[shared backbone](agent-backbone-capacity-provider.md), existing
[Run admission and settlement](durable-agent-runs.md) and
[Session recovery](session-observability.md#recovering-a-stdio-chat-action).
No new execution command, agent loop, scheduler, SQL table or task store.

## Client cutover

| Current client behavior | v1 migration |
| --- | --- |
| Bare command, empty initialization or numeric RPC IDs | Supply a trusted caller profile, require version `"1"` and use string IDs. Verify scope, mode and capabilities before sending content. |
| Repeated `thread/start` on one pipe | Start one process per Session. Pin the saved Session on restart. |
| `chatActionScope`, `thread.id`, `turn.id` or `turnId` | Use flat `actionScope`, `threadId` and `actionId` consistently. Generate and save the action UUID before submission. |
| Unscoped start, resubmission or `stopPending` on observe | Require scoped actions. Recover with `turn/observe`. Use `turn/interrupt` for Stop, including after restart. |
| Ambient permissions or persistent approval | Grant scope at launch. Explicitly enable approvals and decide once per prompt. |
| Assemble the answer from items, expect `failed` on cancellation | Correlate by `requestId`. Read the final receipt's `output` and handle `cancelled` separately. |

Drain old submissions under their original owner before switching. Retain
the old release for unresolved work until reconciled. Never import an
ambiguous task as a fresh submission. Roll back as a matched release after
the same drain. No version sniffing, dual reader or automatic downgrade.

## Launch and authority

```text
astra serve stdio --caller-profile reviewer
astra serve stdio --caller-profile reviewer --bound-thread <server-session-id>
```

The host controls the executable, environment, both pipes and a protected
record of each binding. A model can supply task content through that host.
A process free to run arbitrary commands as the same OS user already has
that user's authority. Isolate it from the host, credentials and filesystem
before relying on these controls.

1. **Launch.** Resolve a required caller profile from trusted user
   [configuration](../reference/configuration.md) immediately after argument
   parsing in the [entrypoint](../../crates/astra-cli/src/entrypoint.rs).
   It specifies caller ID and revision, expected API and login account,
   operations, data boundary, provider and tool grants, Offerings and finite
   limits. Resolve these through existing policy owners. Reject a missing
   or invalid profile, `--yes`, `--settings`, prompt overrides and implicit
   Session selection before reading stdin. Skip project `.env`, settings,
   instructions, hooks and MCP discovery. Verify the API before attaching
   credentials.
2. **Initialize.** Require a Server-issued login eligible for
   [scoped actions](../../crates/runtime/src/server/chat_handlers.rs).
   The opaque `actionScope` binds API and account only. A client name
   conveys no authority. The host binds a dedicated Session to
   `(callerId, actionScope, data boundary)`, even for callers sharing a login.
3. **Use.** Pin `--bound-thread` exclusively from that saved binding. Reject
   a mismatched thread before lookup. Verify the caller's grant, account,
   Session ownership and target at each operation and before releasing data,
   including replay and artifact reads. A narrower grant cannot remove data
   already in history. Withhold incompatible history and use a fresh Session.
   Never switch accounts to recover work.

Record the authenticated [principal](authentication.md), host-attributed
caller, profile revision, scope, thread, action, Run when known, effective
limits and decisions in existing audit and trace facts. Exclude credentials,
prompts and raw tool results. Require the existing
[durable local continuation policy](session-observability.md#one-shot-local-content-privacy).
Profile edits can restrict future access. Revoking admitted work requires
the Server's existing revocation or cancellation path.

### Admission and enforcement

Advertise supported modes in `external_invocation` on authenticated
`/runtime/capabilities`. Send the selected mode in the
[closed policy](../../crates/services/src/runs.rs) field
`execution_policy.external_invocation` for every external admission. Reject
unknown modes, missing restrictions and contradictions at admission even
if discovery reached a different instance. Leave ordinary chat unchanged.

| Mode | Required behavior |
| --- | --- |
| `model_only_v1` (default) | Select the no-workspace path in the [turn facade](../../crates/astra-cli/src/cli/turn/turn_facade.rs) before Edge registration, local catalog assembly or checkout inspection. Use the login account. No Runner credentials, local executor, workspace, MCP bindings or inherited activations. |
| `scoped_tools_v1` (explicit grant) | Bind one fixed local root and granted provider identities on the existing [CLI/Edge path](edge-runtime-tool-boundary.md). Constrain context, discovery, dispatch, callbacks, fallback and child work with the same [request constraints](../../crates/runtime/src/turn/agentic_loop/host.rs) and [permission checks](permission-sync.md). No RPC can change cwd or grant the Server local access. |

For model-only [admission](../../crates/astra-cli/src/cli/chat_stream/sse_loop/agentic_loop_turn.rs)
send `interaction_mode: "deny"`, `interactive_client: false` and explicit
empty `allow_tools`, `enabled_tools`, `allow_skills` and `allow_skill_sources`.
An empty `enabled_tools` alone can leave core tools available. Set
`execution_policy.turn_intent` to `fixed_default` and `skill_auto_route` to
`disabled`. Exclude automatic Work creation, delegation, provider tools and
cross-Session memory retrieval and extraction, including without an Edge
profile. In scoped mode keep skills, hooks, memory and delegation disabled
unless separately granted and enforceable.

Persist mode, effective restrictions, memory policy and cutoffs in existing
versioned Run admission facts. [Execution resume](../../crates/runtime/src/server/run/lifecycle/execution_resume.rs)
must restore them or decline execution. A model-only checkpoint can retain
internal Server tool schemas. Recovery verifies the empty tool and skill
grants and disabled memory before applying them to the restored catalogs.
Gate the switch on every eligible
worker enforcing this rule. Authorized observation and Stop remain available
independently of execution eligibility.

## Negotiation and transport

Require `initialize` exactly once. Return `not_initialized` before it and
`already_initialized` on repetition. For a missing or unsupported version
return `unsupported_protocol_version` with `supportedVersions: ["1"]` and
close. The CLI build version carries no protocol semantics.

```json
{"jsonrpc":"2.0","id":"1","method":"initialize","params":{"protocolVersion":"1"}}
```

```json
{
  "jsonrpc": "2.0",
  "id": "1",
  "result": {
    "protocolVersion": "1",
    "callerRevision": "1",
    "serverInfo": {"name": "astra-cli", "version": "0.0.0-example"},
    "actionScope": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    "capabilities": {
      "methods": ["thread/start", "turn/start", "turn/observe", "turn/interrupt"],
      "maxActiveTurns": 1,
      "executionMode": "model_only_v1",
      "inputTypes": ["text"],
      "permissionModes": ["deny"],
      "approvalDecisions": [],
      "toolResults": "summary",
      "offeringId": "offering-id",
      "allowTools": [],
      "artifactTypes": [],
      "outputSchema": true,
      "outputSchemaProfile": "astra-bounded-v1",
      "limits": {"maxFrameBytes": 8388608, "timeoutSeconds": 120, "hardTurnLimit": 8}
    }
  }
}
```

`methods` lists the intersection of launch, CLI and Server support. Require
a nonempty scope for every connection. Recheck the target and effective
grant on every call. Treat absent options as disabled.

| Launch | Session and action capabilities |
| --- | --- |
| Fresh | Offer `thread/start` once. New work requires `turn/start`, `turn/observe` and the expected `executionMode`. |
| Pinned | Omit `thread/start`. Require `thread/resume` for new input. Allow recovery independently of new input. |
| Pinned, read-only | Offer only `turn/observe` after initialization. Omit `executionMode` and all controls. |

Never offer or accept `turn/start` without observation rights for the
resulting action. The host checks the same condition before sending input.

- Use one UTF-8 JSON-RPC 2.0 object per LF-terminated line. Examples may be
  formatted for reading. Reserve stdout for frames and stderr for sanitized
  diagnostics. Bound reads before buffering to 8 MiB excluding LF, including
  during initialization. Apply any lower negotiated limit in both directions.
  Discard an oversized line through LF or close. Never parse its suffix.
- Require string IDs of 1–512 UTF-8 bytes, unique while outstanding. Reserve
  the ID opening an attachment through its last event. Replies can arrive out
  of order. Reject duplicate keys, batches and invalid objects. Never execute
  a client notification. Use a null response ID for missing, invalid or
  conflicting IDs so a duplicate cannot settle the first request.
- Use `-32700` for malformed JSON, `-32600` for invalid requests, `-32601`
  for unknown methods and `-32602` for invalid parameters, including unknown
  fields. Application errors use `-32000`, a safe `message` and
  `data.{code,retryable}`. Preserve applicable `committed`, `commitUnknown`,
  `projectionRepairRequired` and identity fields. Use `scope_denied` without
  disclosing foreign resources and `capability_unavailable` for unenforceable
  features. `retryable` alone never authorizes resubmission.
- Tolerate additive response fields and informational events. Keep unknown
  outcomes unconfirmed. Changing required fields, defaults or settlement
  semantics requires a new major version.

## Requests and concurrency

Send `actionScope` on every method after initialization. Include `threadId`
on all of them except `thread/start`, and `actionId` on every turn and
approval request.
The host generates one canonical UUIDv4 per submission. The CLI passes it
as `client_action_id` to `POST /chat/stream`. Only the Server can establish
the root `runId`. Never accept a client-selected Run as proof of ownership.

| Method | Additional input and result |
| --- | --- |
| `thread/start` | Fresh launch only, once. Return the Server-issued `threadId`. A lost reply leaves creation uncertain. Never auto-create a replacement or guess from history. |
| `thread/resume` | Pinned launch only. Verify the active, owned Session for new input and return `threadId`. Never implicitly reopen an archive or resume execution. |
| `turn/start` | Require a created or resumed thread, `input` and any requested constraints. Open one attachment after validation. |
| `turn/observe` | Read the original action by key only. No input, execution, cancellation or implicit thread resume. Reject `stopPending`, `admitted` and `retryingAction` as unknown fields. |
| `turn/interrupt` | Request Stop for the original action by key. Follow the [interrupt rules](#interrupt-and-recovery) for a live or idle connection. |
| `turn/guide` (optional) | Send UUID `intentId` and `text` to the verified active Run. Acceptance echoes `intentId`. Await `turn/userIntentApplied` or `turn/userIntentReturned` for disposition. Preserve [intent ordering and exact retry rules](../reference/cli-commands.md#send-guidance-while-a-turn-is-running). |
| `approval/respond` (optional) | Match an outstanding `approvalId` and an advertised `decision` of `allow_once` or `deny`. Echo the ID on confirmation. Close the prompt on `approval/closed`. |

The result of `turn/start`, `turn/observe` or `turn/interrupt` contains
`threadId`, `actionId` and `requestId`. The last field is the RPC ID that
**opened the attachment**. Echo all three on every related notification.
Add `runId` once verified.
A rejected RPC opens no stream. Write the opening reply before events, then
one `turn/completed` or `turn/deferred` at the end of a healthy attachment.
Release its slot with that final write before accepting another attachment.
If terminal delivery fails or times out, close the pipe so the client can
recover by action key without waiting for more input.

After initialization, validate each request against the original native or
legacy login. Signing in again to the same account does not transfer a live
attachment. Use nonblocking credential reads. On lock contention, retry after
1, 4 and 10 ms, then reject before delivery with retryable `credentials_busy`.
Stop and denial validate the original login independently of bearer rotation.
A live interrupt can signal cancellation during native or legacy refresh.
Only a confirmed outcome settles Stop.

Before delivering a local grant, obtain a fresh credential for the original
native or legacy login outside the input loop. Refresh and confirmation share
the 25-second approval deadline. Stop, denial or withdrawal of this particular
prompt releases the waiting RPC with `approval_closed`. A superseding prompt
does not cancel the turn. A rotation already sent to the issuer settles
independently and cannot revive a withdrawn decision.
The final credential read keeps the existing shared store lock through delivery
to the tool. Logout and login replacement therefore serialize with the decision.
The lease never spans issuer I/O, waiting for the application mutex, or server
confirmation. Initialization reports native lock contention as retryable even
when the lock was acquired after process startup.

After attachment, the worker uses the original login for both native and
legacy credentials. It retries a busy credential check before registration,
chat admission or observation, with backoff capped at 500 ms. The entire
credential wait, including issuer I/O, is bounded by 20 seconds or the
remaining admission window, whichever is shorter. A native rotation already
handed to the credential store settles independently of the waiting action.
On exhaustion a new start reports `attempt_rejected` with retryable
`credentials_busy`, while observation defers with `credentials_busy`. No chat
request is replayed. Missing or replaced logins do not enter this retry loop.

For legacy credentials, a pending marker is only retryable while the
per-profile rotation lock is held. If the marker remains after acquiring the
lock, report `credentials_unavailable` and require sign-in recovery. A new
start rejected before admission has no run to observe. Preserve the action
key and Stop intent when an existing observation cannot authenticate.

Both SDKs close stdin and wait for process exit, even when stdout closes
first during teardown. EOF or transport failure withdraws all approvals
not yet delivered to tools, including decisions queued for delivery.
At process shutdown the CLI stops accepting new refreshes, then gives
already registered native and legacy refreshes a shared 20-second window
to finish persisting credentials.
The SDKs allow 22 seconds before forced termination. This grace period does
not extend admission or replay a request. Forced termination or a crash can
still leave an unconfirmed refresh.

A cached legacy token without a usable expiry requires a successful issuer
refresh before a grant. A busy native login store during initialization,
an active rotation or a changed bearer under the same login returns retryable
`credentials_busy`. Retry initialization or revalidate the original prompt
against current credentials. An unconfirmed rotation cannot authorize a tool.
Missing or replaced native logins reject `initialize` with
`credentials_unavailable`, including on reattachment. Persist a newly requested
Stop through the end of connection cleanup, including after retry exhaustion.
An unsuccessful refresh never grants access. A pending action preserves
observation and Stop, not permission to replay a decision after disconnect.

A definite credential rejection of the initial `turn/start` settles that
submission attempt as rejected. Never apply this rule to an approval or
observation of an existing action.

Allow a single active attachment including observation. Return `turn_conflict`
on a competing start, observation or thread change without queuing. Reject
thread changes before authentication refresh or hydration and competing
starts before fetching referenced artifacts. Validate handles
locally, then fetch on the attached turn under its admission deadline.
An interrupt cancels the fetch and confirms Stop by action key. A failed
fetch before dispatch closes the attachment with `attempt_rejected`. Service
controls while streaming. Independent Sessions can use separate processes or
Server Run APIs. Existing execution leases and Server fences still apply.

### Input and limits

Validate the entire `input` array before acceptance. The base contract
requires exactly one nonblank `text` part. Preserve its text verbatim as
`message`. With attachments, allow at most one leading text part. Reject
empty input and interleaved text. An unsupported second part rejects the
entire array with zero dispatches.

```json
{"jsonrpc":"2.0","id":"bad-input","error":{"code":-32000,"message":"Unsupported input part.","data":{"code":"unsupported_input","partIndex":1,"retryable":false}}}
```

| Optional `turn/start` field | Rule |
| --- | --- |
| `allowTools` | Omission inherits the profile ceiling. An explicit subset can only narrow it. `[]` disables all non-skill tools. Skills require independent grants. |
| `permissionMode` | Default `deny`. Allow `prompt` only by negotiation. Reject `auto`, `bypass`, persistent grants and caller-supplied `developerInstructions`. |
| `offeringId` | Omit or supply the exact profile Offering. Keep alternate routes and auxiliary requests within the [model grant](model-access-and-inference.md). |
| `budget.timeoutSeconds` | Start one [monotonic clock](../../crates/astra-cli/src/cli/chat_stream/params.rs) at local acceptance. Include preflight and finalization reserve. Pass remaining whole seconds as `execution_time_budget.remaining_seconds`. Never dispatch at zero. |
| `budget.hardTurnLimit` | Map to `execution_budget.hard_turn_limit` for Run agentic iterations. This gives no token or spend guarantee. |

Budget fields inherit finite profile maxima. Reject nonpositive values,
overflow and increases. Apply stricter runtime limits. Only the Server owns
admitted cutoffs. Observation, wait timeouts and execution handoff cannot
replenish them.

The SDK sets `initialize.params.approvals: true` only with a trusted decision
handler. Require that opt-in and a launch grant to advertise `prompt` and
`approval/respond`. An approval can never widen the granted tool set. Send
`approval/requested` with the approval ID, operation and redacted target.
Deny if the user cannot evaluate the scope safely. Keep decisions outside
model input. Disconnect, expiry, interrupt and supersession close unanswered
prompts without granting access. Reconcile `approval_unconfirmed` before
any further decision. Never replay a decision automatically. Approval
support does not enable `ask_user`.

## Events and results

The following frames continue the initialization above. The host saves the
Session binding and [delivery record](#recovery-and-flow-control) before
sending request `"3"`. Its local acknowledgement allows the host to follow
the stream. Only the final receipt supplies the answer.

```jsonl
{"jsonrpc":"2.0","id":"2","method":"thread/start","params":{"actionScope":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}}
{"jsonrpc":"2.0","id":"2","result":{"threadId":"session-7"}}
{"jsonrpc":"2.0","id":"3","method":"turn/start","params":{"actionScope":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","threadId":"session-7","actionId":"a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c","input":[{"type":"text","text":"Return the sum of 17 and 25."}],"budget":{"timeoutSeconds":60,"hardTurnLimit":4}}}
{"jsonrpc":"2.0","id":"3","result":{"threadId":"session-7","actionId":"a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c","requestId":"3"}}
{"jsonrpc":"2.0","method":"turn/admitted","params":{"requestId":"3","threadId":"session-7","actionId":"a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c"}}
{"jsonrpc":"2.0","method":"turn/runBound","params":{"requestId":"3","threadId":"session-7","actionId":"a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c","runId":"act_0123456789abcdef0123456789abcdef0123456789abcdef0123456789ab"}}
```

```json
{
  "jsonrpc": "2.0",
  "method": "turn/completed",
  "params": {
    "requestId": "3",
    "threadId": "session-7",
    "actionId": "a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c",
    "runId": "act_0123456789abcdef0123456789abcdef0123456789abcdef0123456789ab",
    "basis": "run",
    "status": "completed",
    "output": [{"type": "text", "text": "42"}],
    "artifacts": null,
    "usage": {"inputTokens": 38, "outputTokens": 2},
    "toolOutcomesConfirmed": true,
    "refreshThread": false,
    "error": null
  }
}
```

A local reply or `turn/started` acknowledges only the attachment. Save
`turn/admitted` and `turn/runBound` as evidence of admission and Run identity
respectively. Include the admitted Offering and limits on `turn/runBound`
when recorded. `turn/status`, `warning`, `error`, `item/started`,
`item/completed`, `turn/artifactPublication` and `thread/tokenUsage/updated`
do not settle the action. Pre-dispatch rejection can lack an item start.

Use one live and replay projector. Deduplicate indexed facts by source Run
and index **before** projection. Preserve `eventIndex` when supplied. Keep all
projections of one fact and always close each new attachment. A new
`item/agentMessage/snapshot` replaces the preview. Apply
`item/agentMessage/delta` only to the matching `model_item_id`. Never
append replayed previews to the recorded answer. Evicting a delta before
a retained snapshot does not invalidate that snapshot.

A drained pause carries the observed `eventIndex`. On indexed `run_resumed`,
emit `turn/status` with `status: "resumed"`, the bound Run and `eventIndex`.
The bridge retires a saved pause only for a newer resume of the same Run.
Reconnecting alone does not change the task state.

### What closes the action

| Authoritative evidence | Closing event and host decision |
| --- | --- |
| Terminal for the bound root Run, Session, action and owner generation | `turn/completed`, `basis: "run"`, verified `runId`. Save `completed`, `failed`, `cancelled` or `delegated`. A child cannot settle the root. Delegation settles only the root. |
| Confirmed pause after draining the observation | Same basis with `status: "paused"`. Retain the key for later observation. A provisional wait cannot close the attachment. |
| Scoped receipt that Stop won before admission | `turn/completed`, `basis: "stopped_before_admission"`, `status: "cancelled"`, no Run ID. Retire the key permanently. |
| Proven non-dispatch or definitive rejection after local acceptance | `turn/completed`, `basis: "attempt_rejected"`, `status: "failed"`, no Run ID. Settle only this attempt. Preserve any earlier uncertainty. |
| No conclusive evidence | `turn/deferred` with `reason`, or a lost pipe. Retain the pending action. |

Use `error: {code, message, retryable}` for failures. A proven preflight
failure before dispatch is a rejection. An uncertain send remains pending
even if the local error looks identical. A rejected observation or control
cannot settle a submission.

- **Answer.** Replace previews with the recorded root answer verbatim.
  `output: []` means confirmed empty. `output: null` requires `outputError.code`
  of `output_unavailable` or `output_too_large`. Include an authorized immutable
  reference when available. Never clip JSON or reconstruct from deltas.
- **Evidence.** Use `null` for unknown usage or publications and `artifacts: []`
  for a confirmed empty set. Set `toolOutcomesConfirmed` only for a matching
  complete [tool ledger](../../crates/astra-turn-types/src/tool_ledger_receipt.rs)
  with zero unknown or started-unknown entries. This confirms ledger coverage
  without guaranteeing external effects.
- **Continuation.** On local projection failure preserve the Server outcome,
  report the repair and set `refreshThread: true`. Before new input relaunch
  pinned and call `thread/resume`. Never reexecute to repair missing output.

## Recovery and flow control

Snapshot the request before the first asynchronous handshake. Encode the
complete `turn/start` frame, including its request ID and binding.
Check the encoded byte limit before recording a send attempt and send the
same bytes after the save. Before writing any `turn/start` bytes the host saves the caller binding,
`actionScope`, `threadId`, fresh `actionId`, frozen request or protected
immutable reference and deadline in its outbox. A failed save prevents
dispatch. Keep a single submission owner across restarts. Persist admission,
Run binding and explicit Stop intent monotonically. Retire pending delivery
only after durably accepting a conclusive result. Release retained content
per host policy. The outbox tracks delivery only.

Require a direct outbox path without symlinks or `..` components, including
on reopen. Lock the private, owner-writable outbox before use. For a new or
unmarked directory, sync its ancestor chain before creating a single durable
initialization marker bound to the direct path and every directory's device
and inode. Sync the outbox itself on every open. A matching marker permits
recovery through search-only parents. Use the locked directory descriptor for
recovery, temporary files, atomic replacement, cleanup and sync. Check the
entire configured directory chain on recovery, request admission and before
and after writes. If it changes, stop serving requests and invalidate the old
marker so an observed replacement cannot reuse stale durability proof. The
lock does not prevent external directory changes between checks or while the
bridge is stopped; the operator must preserve the whole chain and force
reinitialization after any such change. Keep the lock until all background
writes and identity checks finish, including on repeated cancellation. Bound
ordinary checks and reserve a separate check slot for Stop. Include the check
in the Stop confirmation window; a Stop commit already started remains owned
after that window, while a check that times out returns a retryable unconfirmed
error. The bridge owns submissions and Stop handoffs independently of HTTP
waiters. Use the existing attachment for live Stop. Detached Stop requests
share a dedicated subprocess slot outside the 16 normal worker slots.
On startup or loss of a live attachment, reattach unresolved saved Stops
by action key with `turn/interrupt`. Limit each detached attempt to 60 seconds.
Release the slot before backing off from one second to at most 30 seconds.
Only a verified outcome settles the task. Serialize commits per action and publish only after the write
succeeds. If the directory sync fails after replacement, fence the outbox
until a locked reopen syncs and reloads it. Reject duplicate message
identities on load. During shutdown stop admitting work, drain handoffs
and finish worker cleanup before releasing the lock. SDK callback failures
propagate to the host without consuming transport retries.

A crash between recording the send attempt and writing the pipe can leave
a task pending even if the Server never saw it. The SDK never sends another
`turn/start` to resolve uncertainty under either the same or a different ID.
Changing the remaining time, model or attachment bytes can change the
[admission fingerprint](../../crates/runtime/src/server/chat_handlers.rs).
A new submission after confirmed rejection or cancellation gets a fresh ID.

### Interrupt and recovery

On pipe loss relaunch with `--bound-thread` and verify the original caller,
API, account and scope. Observation and interrupt need neither `thread/resume`
nor an execution lease. `turn/observe` is always read-only. Interrupt requires
both observation and interrupt grants for the exact saved action. Persist Stop
intent **before** sending it.

| Slot when the interrupt is accepted | Behavior |
| --- | --- |
| Same action attached | Signal Stop, close unanswered approvals and return the existing attachment's `requestId`. No second stream or closing event. |
| Idle, including after restart | Open the existing [observation path](../../crates/astra-cli/src/cli/app_server/observation.rs) with Stop requested. The interrupt RPC ID becomes `requestId`. |
| Another action attached | Return `turn_conflict` without touching either action. |

A control reply never proves cancellation or reopens a closed attachment.
If admission is uncertain, use the [atomic Stop fence](session-observability.md#recovering-a-stdio-chat-action).
If admission won, bind and cancel the exact Run. Normal completion can still
win. Only a matching pre-admission Stop receipt or verified Run outcome can
settle that race.

For example, suppose the original pipe failed before the host received
reply `"3"`. In this **alternative** trace the pinned host observes a
visibility miss, then the user explicitly requests Stop. The two attachments
close independently. No second task or message content crosses the pipe.

```jsonl
{"jsonrpc":"2.0","id":"4","method":"turn/observe","params":{"actionScope":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","threadId":"session-7","actionId":"a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c"}}
{"jsonrpc":"2.0","id":"4","result":{"threadId":"session-7","actionId":"a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c","requestId":"4"}}
{"jsonrpc":"2.0","method":"turn/deferred","params":{"requestId":"4","threadId":"session-7","actionId":"a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c","reason":"action_not_visible"}}
{"jsonrpc":"2.0","id":"5","method":"turn/interrupt","params":{"actionScope":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","threadId":"session-7","actionId":"a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c"}}
{"jsonrpc":"2.0","id":"5","result":{"threadId":"session-7","actionId":"a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c","requestId":"5"}}
{"jsonrpc":"2.0","method":"turn/completed","params":{"requestId":"5","threadId":"session-7","actionId":"a3b01ff2-156c-4b52-9bbf-cd6ca40ef93c","basis":"stopped_before_admission","status":"cancelled","output":[],"artifacts":[],"usage":null,"toolOutcomesConfirmed":false,"refreshThread":false,"error":null}}
```

| Observation | Host response |
| --- | --- |
| Wait timed out | Return pending with the original key. Keep the healthy reader running. |
| `action_not_visible`, `observation_unavailable`, incomplete replay or lost pipe | Reattach with bounded backoff. Use the same interrupt if Stop is pending, otherwise observe. On exhaustion return pending. A miss never clears prior evidence. |
| Retryable `credentials_busy` on approval or live Stop | Retry the same control on the same pipe at most twice. Preserve the saved action and Stop intent on exhaustion. |
| Retryable `credentials_busy` on reattachment | Use the configured retry budget with the saved key and operation. Return pending with the reason on exhaustion. |
| `credentials_unavailable` during approval, reconnect initialization, observation or Stop | Return the saved action, Stop intent and reason immediately. Do not repeat the submission. |
| Authority mismatch | Withhold data and controls until the original authority is restored. |
| `chat_action_admitted` or verified binding | Preserve admission and follow that action. Never resubmit. |
| `idempotency_mismatch` | Reject the conflicting input. Only the original owner may reconcile the winning request. Never deliver its answer or send Stop on behalf of the conflict. |
| Confirmed outcome with incomplete evidence | Recover the projection or report the gap. Never repeat a tool. |

### SDK responsibilities

The host provides the launch binding, protected outbox and optional approval
handler. `start` and `observe` expose async events, `wait` and authorized
controls. Preserve the key even on loss of the first reply. Return a typed
receipt, definitive rejection or pending handle with reason. A paused
receipt keeps its recovery handle.

Validate completion basis, status and Run binding before publishing the
event or storing a receipt. Keep consuming events during approval decisions.
Each attachment allows up to 32 outstanding prompts. Close the matching
prompt on `approval/closed` and all remaining prompts on detach. Ignore
late decisions. Pending results carry the last observation reason alongside
the original recovery record.

Drain stdout and stderr independently of callbacks. Bound queues by count
and bytes. Coalesce only replaceable previews.
The SDKs normally pause at 32 entries and always cap queued bytes at 16 MiB.
Text previews can consume at most 24 entries and one frame by bytes.
Combine only adjacent deltas of the same attachment and model item, up to
64 KiB of received frames per batch. RPC replies bypass the event queue.
Before accepting a required notification under pressure, evict queued
text previews. If the remaining events still fill the queue, pause reading
until the consumer frees space. A pending RPC wakes the reader because
its reply may follow notifications that the waiting callback cannot drain.
Allow up to 2,048 queued entries while waiting for a reply. If either hard
limit would be exceeded, close the pipe and reconcile the saved action.
Preserve order and wake a blocked reader on shutdown. After a delta gap discard previews until a snapshot
or recorded answer. On a required write
timeout close and reconcile. The write may already have succeeded.

Repeated cancellation must not abandon an in-flight spawn or interrupt
subprocess cleanup. Acquire the child handle and reap it before propagating
cancellation. EOF grants no approval and implies no Stop.
Exit zero on orderly shutdown and nonzero on startup or fatal transport
failure. Neither exit code encodes the Run result.

## Optional structured I/O

Enable each extension only when admission, live delivery and replay support
it. Reject an unsupported request before execution. Never drop a part.

- **Images.** When `inputTypes` includes `image`, accept ordered
  `{type, mediaType, dataBase64}` parts, including image-only input. Use
  shared format, count, decoded-size and model checks. Preserve canonical
  openings in the journal and Server.
- **References.** `artifactRef` takes an immutable `handle`. Verify reader,
  owner, Session, kind, size, integrity and retention before exposing content.
  A local file needs an authorized local read and immutable attachment.
  Never resolve arbitrary paths or URLs on the Server.
- **Publications.** Preserve `ArtifactPublicationV1`, its native identifiers,
  `published` or `unavailable` result and independent `recorded` flag. Return
  only authorized references for advertised kinds. Explain Analyze support
  alone conveys no general file access.
- **Structured answers.** When `outputSchema` is advertised, validate the
  bounded schema before submission, disable external resolution, freeze it
  with the action and pass it through the shared model request. Validate one
  complete recorded JSON value on live and replay paths. Return a part such
  as `{"type":"json","value":42}`. Compare numbers by decimal value, including
  nested enum entries. Reject schemas that lose numeric precision and treat
  lossy answers as mismatches. On mismatch preserve the text and set
  `outputError.code` to `output_schema_mismatch`. Preserve Run status and
  never retry execution for formatting.

With `toolResults: "summary"`, extend the `dynamicToolCall` item's ID, name,
status and duration with `item.outcome` from the same call's typed terminal
and [governed preview](artifacts-and-debug-bundles.md#tool-output-previews).

```json
{
  "status": "failed",
  "error": {"code": "tool_failed", "retryable": false},
  "result": {"kind": "failed", "contentOmitted": true, "evidence": null}
}
```

Use `succeeded`, `failed` or `rejected` only with matching evidence. Otherwise
use `unknown`. The current summary omits content and can include Server
integrity metadata. Any future preview must redact before UTF-8-safe truncation. Reauthorize immutable evidence
on read. Exclude raw callbacks, hidden reasoning, runtime instructions,
debug bundles and signed URLs.

## Delivery order and acceptance

1. Establish Server enforcement, durable restriction recovery and model-only
   execution. Generate versioned JSON Schema for requests, responses, errors
   and events from typed Rust wire definitions separate from internal runtime
   structs. Check drift in CI.
2. Exercise scoped tools, governed tool summaries, image input on supported
   models and today's supported interactions before the cutover. Run the
   [candidate integration](../guides/testing.md#candidate-cli-and-edge-integration)
   with the migrated [Python driver](../../scripts/ci/client_compatibility.py)
   and [pipe tests](../../crates/astra-cli/tests/stdio_approval.rs).
3. Switch the [app-server](../../crates/astra-cli/src/cli/app_server.rs),
   clients, profiles and [CLI reference](../reference/cli-commands.md#stdio-app-server)
   together. Remove the old decoder and writer. Publish the schemas, fixtures,
   migration notes and Node-only `@astra/sdk/stdio` client. Keep subprocess
   imports out of the browser SDK.
4. Add the Python async client against the same fixtures. Test optional
   projections live and after reconnect before advertising each one.

| Boundary | Required release checks |
| --- | --- |
| Launch and version | Bare launch, project overlays, unversioned clients, duplicate IDs and mixed Server versions fail safely. No unauthorized reads, registration or Run. |
| Authority | Deny cross-caller access under one login, changed accounts, unknown worker restrictions, ungranted skills or memory and wider fallback. Reject starts without observation rights and mutations from read-only clients. |
| Admission | Verify explicit ceilings, exhausted clock, malformed or mixed input and competing attachments. Only one slot wins. |
| Existing workflows | Exercise approval, denial, write readback, guidance, cancellation and cold resume. No lost prompt may grant access. |
| Delivery | Lose replies before dispatch, after admission and after commit. Assert zero or one Run, no resubmission and recovery of any recorded answer. |
| Stop | Test live, idle, wrong action, read-only grant, forbidden observe flags, delayed admission, lost Stop reply and racing completion. One closure per attachment. |
| Evidence | Test pause and resume, child completion, partial ledger, repeated replay, blocked pipes, expired references, oversized output and local save failure. Preserve status and bound memory. |

Verify admission and Stop races at the
[Run lifecycle owner](../../crates/runtime/src/server/run/lifecycle/tests.rs).
Pipe mocks alone cannot prove single execution.

The [local A2A 1.0 adapter](../../packages/python/astra_a2a.py) uses the
official Python SDK for discovery, JSON-RPC and SSE. Each bearer principal
has a dedicated profile and protected outbox. The message ID identifies
delivery, the action UUID identifies the Task and the Session identifies
the context. Expose the bound Run ID as metadata once available. Resolve
only prior authorized contexts. The bridge projects progress and accepted
receipts and reattaches through stdio. Map each guidance message ID to its
stable intent UUID. Persist `turn/userIntentApplied` and `turn/userIntentReturned`
as `applied` and `returned` in `metadata.astra.guidance`. A late acknowledgment
cannot replace a recorded disposition. Include acknowledged guidance in
message history in first-confirmation order, applying the requested limit
to the newest messages. Retrying an unconfirmed message preserves its intent
UUID. A duplicate confirmation keeps the existing position.

Live and detached Stop delivery use the same rejection policy. Retry transient
failures with backoff. Live retries belong to a single pipe. Reattachment
cancels its predecessor's timer and takes over delivery. A late transport
failure on the old pipe cannot schedule another retry on the new one.
For a permanent rejection, persist the failed intent
and report its code in `metadata.astra.stopError` with `stopPending=false`.
Only an explicit new `CancelTask` reopens delivery. Reattachment reads the
decision under the same per-action lock as the outbox write. A failed
rejection write suppresses redelivery in memory and exposes
`metadata.astra.stopErrorPersisted=false` until the next successful commit.
On orderly shutdown, attempt every outstanding rejection write independently
and report all failures after releasing the outbox lock. Recovery after a
crash uses the last durable record. A rejected Stop cannot settle the Run.

Reserve HTTP capacity for GetTask, ListTasks and CancelTask. The local
launcher limits ordinary traffic to 48 active RPCs under a Uvicorn limit
of 64. Reject overload before submitting a message or opening a stream.
When all 16 ordinary workers are busy, GetTask and immediate duplicate
submissions return the saved Task without starting another worker.
Blocking duplicates that cannot resume observation return the original
task ID and a retryable error. New actions still require a free worker.
The CancelTask confirmation deadline covers the identity check and write.
A timeout before the check finishes queues no Stop. Check GetTask and retry
CancelTask for an active task without a pending Stop. Return
the task ID on timeout or storage failure. Timeouts and failures before
replacement are retryable. A directory sync failure after replacement
requires reopening the outbox before retrying. A pending confirmation
after commit can return a Task with `stopPending=true`.
An already started Stop write continues after the HTTP wait ends. Concurrent
requests and retries for the same task share one pending Stop write.
Begin draining before waiting for blocking HTTP handlers on shutdown.
Bound the HTTP grace period and keep unfinished Runs available for recovery.

Check numbers in SendMessage and SendStreamingMessage before protobuf
conversion and fingerprinting. Reject unsafe integers and decimal values
that would round to a different value on the wire.

A `delegated` root receipt closes the A2A task as completed and records
`metadata.astra.runStatus="delegated"`. This settles only the handoff.
Blocking SendMessage returns only a terminal or interrupted Task. If
observation ends earlier, return an error with the original task ID for
recovery. Deliver the same ordered updates to concurrent SSE subscribers.
Disconnect a subscriber that falls behind its 64-update queue with an
explicit error. Worker exit wakes idle subscribers without consuming an
update slot or duplicating the terminal receipt. Close the SSE stream when observation ends, retaining
unresolved tasks for reattachment. The bridge never owns execution or schedules
a retry of an uncertain submission. The [interoperability tests](../../packages/python/a2a_contract.py)
cover the official client, recovery, authentication, duplicate messages,
cancellation, subscriptions and artifacts. An MCP wrapper remains optional.
