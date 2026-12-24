# Edge-cloud execution

> Status: target design contract.
> Last updated: 2026-09-03.

Edge-cloud execution defines how cloud backbone state and user-local capacity compose into one agent experience.

## Ownership

This document owns:

- cloud vs edge responsibility split;
- provider composition between cloud and edge;
- offline/degraded execution behavior;
- high-level sync dependency for edge facts.

It does not own:

- detailed provider decision shape, owned by [capability-system.md](capability-system.md);
- runtime safety boundary, owned by [edge-runtime-tool-boundary.md](edge-runtime-tool-boundary.md);
- durable outbox details, owned by [../architecture/edge-cloud-sync-architecture.md](../architecture/edge-cloud-sync-architecture.md);
- Web UI behavior, owned by [web-agent-runner.md](web-agent-runner.md).

## Principle

```text
Cloud owns durable backbone state.
Edge owns user-local capacity.
Provider decisions connect them.
```

Edge is not a second agent brain. Cloud is not a fake local machine.

## Cloud responsibilities

- session/run/turn/task control state;
- transcript and durable event facts;
- context assembly and memory retrieval;
- model routing and prompt-cache stable prompt construction;
- provider decision and audit/trace persistence;
- server-safe tools such as configured `web_fetch`, cloud artifacts, control-plane actions, and request-scoped MCP;
- retention, redaction, and learning lineage policy.

## Edge responsibilities

- local workspace authority;
- shell, file, git, local MCP, local browser/network context;
- local permission enforcement;
- local journal;
- durable sync outbox source;
- provider health and capability advertisement.

## Composition model

```text
client surface
  -> cloud backbone
  -> provider decision
  -> server-safe provider or edge provider
  -> result envelope
  -> trace/audit/transcript
```

The model never switches to a separate edge-only semantics. Edge results re-enter the same trace, audit, transcript, and checkpoint model.

## Provider priority

When the same capability exists on Edge/CLI and Server, prefer Edge/CLI by default. This is especially important for `web_fetch`, because local identity, network, cookies, VPN, and user environment may matter.

Server fallback is allowed only when policy permits it and must be recorded in trace.

### Web transport boundary

Shared web fetch/search receives its transport policy from the execution owner,
not model arguments. Server uses direct connections with validated, pinned public
DNS addresses and ignores host proxy variables. Explicitly bound CLI and User
Runner execution honors that process's HTTP(S)/ALL proxy and NO_PROXY environment.
The latter trusts the user-selected proxy to resolve/connect safely: HTTP CONNECT
and remote-resolution proxies cannot inherit the direct transport's IP-pinning
guarantee. Both modes validate public destinations and every redirect locally;
proxy-only DNS names are not supported. A failed proxy request never silently
falls back to direct or Server execution. Cache identity includes transport mode.

Only local CLI DangerFullAccess can use synthetic IPv4 DNS answers
(`198.18.0.0/15`) without a configured screen. This applies to HTTPS on port
443 for multi-label hostnames on writable invocations. The executor scopes
the decision to each invocation and skips the shared response cache while
this trust is active. Other CLI modes and standalone Edge block by default.
The user can explicitly require blocking or DNS-over-HTTPS screening in all
local modes. The VPN selects the real destination in either routing mode.
Mixed answers and IPv6 fake-IP addresses remain blocked. Server transports
never consult local settings. See the
[configuration reference](../reference/configuration.md#local-web_fetch-behind-fake-ip-dns).

One total fetch deadline covers DNS, redirects and body reads. Network, timeout,
HTTP and policy failures retain typed failure metadata through search and local
tool callbacks; a failed connection is not reported as an unreadable search page.

Provider-authorized CLI turns retain the request-scoped Edge ledger callback
transport. A missing CLI callback lane blocks delivery to the selected CLI.
Issuer hydration projects the selected transport and preserves explicit tool
restrictions; an explicitly supplied incompatible dispatch descriptor remains
an error.

For MOI service runs on the initiating user's registered `runner-*` or `sbx-*`
executor, Astra checks for `runtime_process_authorization_v2` before admitting
Bash. The existing pre-dispatch authorization call carries a
service signature and the selected socket's current registration. Its URL must
match the executor authorization route on the configured MOI token-check
gateway. Renewal updates the registration on the same authenticated socket.
The registration and Product key stay out of tool arguments and durable
dispatch records.

The WebSocket delivers the authorized MOI Product key for the Bash subprocess
as `MOI_API_KEY`. External runners also receive `MOI_ENDPOINT` and
`MOI_WORKSPACE_ID` from MOI. Managed sandboxes use their provisioned values.
Astra uses the task grant for server-to-server authorization with MOI.
Shared executors retain ordinary Bash through the existing executor IAM check.

New HTTP chat Sessions are created through the existing Session service only
after canonical request preparation and constraints pass. Session creation and
Run admission remain separate: a later I/O failure, caller disconnect or crash
can retain a Session whose outcome must be diagnosed, not presumed rolled back.

### Explicit native collaborator selection

The CLI's ordinary Edge ledger and a native collaborator have different
requirements. Ordinary turns do not eagerly probe PATH, create a Session, or
attach a native provider WebSocket. Native collaborator installation is selected
explicitly with `ASTRA_NATIVE_COLLABORATORS=true`, using the same delivery owner
for headless and interactive turns. A selected capacity's readiness is a
precondition for admission; failed installation must not fall through to a chat
request whose Edge registration was withdrawn during cleanup. The existing
invocation-time permission and account/attachment boundaries remain authoritative.

### Shell capability and timeout projection

The selected CLI executor advertises managed background Bash only when its
platform supports it and `ASTRA_ALLOW_ENVIRONMENT_BACKGROUND_TASKS=1` authorizes
it. Execution rechecks authorization before spawning, and reports a structured
non-retryable capability rejection with no-execution evidence when unavailable.
Cleanup guidance uses that same decision and otherwise recommends bounded
foreground work. Server configuration cannot grant a remote Edge capability.

CLI execution and Server admission use the shared compound-aware Bash timeout
resolver. A `cd ... && make ...` command receives the same build allowance as
direct `make`; explicit command timeouts remain bounded by run/policy limits.

### Optional local Bash output filtering

On Unix the CLI and standalone Edge automatically use a compatible
[RTK (Rust Token Killer)](https://github.com/rtk-ai/rtk) installed on the
machine running Bash. No hook setup, download or server configuration is
required. Set `RTK_DISABLED=1` when starting that process to keep raw output.
Restart after installing or upgrading RTK. Shared server executors, file
tools and search tools are unchanged.

Only exact `cargo check` and `cargo test` qualify. The CLI runs Cargo once,
including when a positive foreground wait is requested. It captures the raw
streams before optionally passing a complete, successful preview to
`rtk pipe` on stdin. The CLI uses the shorter result only if it also saves
space after accounting for the task reader notice. With task controls,
`task_output` reads the original capture even after handoff or cancellation.
Immediate background requests, open stdin and managed services skip filtering.
The task publishes its original terminal result before foreground filtering.
The first version probe and filter share the remaining foreground wait budget. Releasing the foreground during filtering returns the original result immediately. A slow filter cannot
promote a completed command to the background. Incomplete output and
child-process cleanup warnings always keep the original preview.

The local `[RTK]` label means a smaller preview was delivered. Approval and
model-facing text do not include the label. Ctrl+O matches recent local
receipts by run and tool call ID. History without local evidence is unmarked.

Astra runs `git status` directly because RTK can invoke Git twice and lose
the first failure. It runs `go test ./...` directly because RTK adds `-json`, which
changes `testing.Verbose()` and can change which tests run.
Astra leaves `git diff` alone because a shortened patch can omit changed lines.
Scripts, pipes, flags, interactive commands and explicit RTK calls retain
their existing behavior.

Astra checks the first `rtk` on PATH against system, Homebrew and user
installation directories (`$HOME/.local/bin` and `$HOME/.cargo/bin`).
It skips workspace binaries. Both paths check the local version. Standalone Edge also checks
the exact rewrite before using its command wrapper. They do not authenticate
the publisher. Missing, incompatible or unresponsive tools leave the
original command intact. Debug logs from `astra_tools::rtk` describe
discovery and filtering decisions without recording the command output.

The original request remains the approval and audit input. The proposed
launch must pass Bash preflight too. Astra constructs it from the resolved
executable and a fixed command, never from the text printed by a probe.
RTK runs under the existing shell owner with output archiving and telemetry
disabled for this invocation. Standalone Edge retains the wrapper exit status and diagnostics.
The CLI retains the original Cargo exit status. A failure never triggers a second execution.

## Offline and degraded behavior

CLI SSE consumption executes only typed, admitted Server tool requests.
Assistant text cannot be reinterpreted as a local tool call. Provider-level
degraded call recovery remains on the Server before dispatch.

| Condition | Behavior |
| --- | --- |
| Edge offline | Keep backbone alive, mark provider offline, expose reconnect/fallback options. |
| Edge reconnecting | Avoid dispatching unsafe local tools until binding is ready. |
| Server fallback allowed | Execute fallback, persist provider fallback decision. |
| Server fallback denied | Block affected capability, not the whole session. |
| Sync degraded | Continue only for safe operations and expose sync state. |

| Failure | Recovery |
| --- | --- |
| TCP, proxy CONNECT, TLS or WebSocket upgrade stalls | The standalone Runner gives the whole connection attempt 30 seconds. Shutdown can end setup immediately. |
| WebSocket Ping or Pong during authentication | Answer or consume the control frame within the original authentication deadline. The application acknowledgement still establishes the authenticated identity. |
| Peer stops sending without closing TCP | Both ends observe inbound bytes. Registration counts the authentication read. The Server renews only for new peer bytes and retires an idle connection on the heartbeat cadence after 90 seconds. |
| Server accepts then repeatedly closes | Short-lived attachments share the Runner's increasing, jittered reconnect delay, capped at 60 seconds. The delay resets after two heartbeat intervals of serving the authenticated connection. |
| Registry lookup fails or the published lease expires | On a route miss, look up the exact retained invocation once under the existing result-read budget. Return its recorded outcome when available. An unresolved or unreadable invocation reports an unknown outcome. A missing invocation reports route unavailability. |
| Result or acknowledgement is lost across reconnect | Replay the existing journal's pending request and generation keys. Send only a result that is still awaiting that generation's acknowledgement. |
| An admitted tool result cannot be observed | The tool's existing unknown-outcome diagnostic retains the transport or result-read reason. The WebSocket delivery trace includes the durable request ID. |

## Edge connection identity and lifecycle

An Edge connection is a capability-provider binding, not merely an authenticated
socket. Registration credentials and ordinary runtime-request credentials are
distinct authorities. Admission must bind the authenticated principal to the
declared user, workspace, and Edge identity; a self-reported identity cannot
override the authenticated binding.

Connection publication follows these invariants:

- authentication succeeds and its acknowledgement is delivered before the
  connection becomes dispatchable;
- durable registration failure leaves no active in-memory route;
- unavailable registration storage or a lost setup claim closes the WebSocket
  with code 1013 (try again later), allowing the existing Edge reconnect loop
  to retry; it must not become a permanent credential rejection or a host
  process exit;
- reconnect uses a generation-fenced handoff so stale cleanup cannot remove a
  newer connection;
- native admission reads local and durable registration views behind the
  existing per-user/Edge registration barrier, after setup commits or rolls
  back, without extending that lock into inference;
- heartbeats and disconnect cleanup are scoped to the exact connection
  identity and generation;
- an Edge is not eligible for unsafe local dispatch until registration and
  capability binding are both complete.

These rules apply to native User Runners and externally provisioned workspace
runtimes. Provider-specific token formats belong to authentication
configuration, not this execution contract.

Durable dispatch subscribes before a connection is published. The existing
per-Server database observer discovers work admitted on another Server or
before subscription; a wake only prompts the socket to claim durable work.
Dispatch stores the serialized request as lossless text. Replay checks the same
owner and serialized payload, preserving numeric types and values. Direct and
relay admission verify the request inside the same transaction; a relay becomes
visible and wakes its Edge only after commit. If admission fails in a batch,
the failing call retains its own error and later unstarted calls report that
they did not run; an uncertain outcome is not retried as a known failure.
Server and Edge use the same round-trip-safe floating-point parser. Deploy them
together; requests produced with an older parser are not rewritten on replay.
There is no per-socket periodic dispatch query during normal observation.
The observer batches up to 1,024 connected targets. It applies status, owner,
and Edge filters for index pruning, then joins exact owner and Edge pairs.
Idle sweeps wait 500 ms, so a remote admission after an idle sweep can take
that long to be observed. The chosen plan depends on MatrixOne. A batch with
many owners may still scan the global pending prefix. Only matched targets
reach grouping and delivery.
A stalled observation query wakes connections for bounded-concurrency
individual probes; failed batches also trigger their own recovery probes.
Result acknowledgements and retirement notices use the bounded writer queue.
The Server closes the socket if it cannot enqueue either notice. The Edge
cancels running invocations on disconnect and replays its outstanding journal
results on reconnect while continuing to read the Server's replies. The
journal reserves space for a wire-sized completion
before admitting a tool with side effects. An absent or already failed dispatch, including a
completed row removed by retention, releases the exact journal generation
without delivering a result to a waiting caller. A conflicting result receives no
acknowledgement and leaves the connection open.
Queued direct work is checked again after acquiring the socket writer: a request
already cancelled or expired at that check is skipped. Cancellation racing with
the check may arrive after sending starts. On one Server, the current connection
generation is checked before starting a relay claim and through the first send
poll. The existing durable relay claim and direct socket admission also check
the exact registry connection ID and the 90-second lease using the database
clock, including across Servers. Direct enqueue uses the same connection
selected for admission. Local admissions wake that connection, and the
existing batched observer finds work after a handoff, matches the current lease,
and supplies a count to size the claim. Recovery notifications can still
request a sizing probe. Results settle by invocation identity.
Direct request writes
retain their existing five-second timeout; after an uncertain partial write,
cancellation across reconnect remains best effort.
The relay batches known unsent receipts into a conditional update with
explicit delivery facts. A blocked send also checks when the unsent suffix
expires. Those requests release their payloads immediately and join the
same receipts. Early handoffs are spaced by half the result grace and the
relay flushes remaining receipts at batch end. Fast batches settle once,
and the socket continues independently of the settlement task. An attempted send
remains `dispatched` for result replay. Each connection owns at most one
claimed batch. A relay reserves one of 1,024 ownership slots before probing for
work. The batch can outlive its socket and hands the slot to settlement if
it has unsent receipts. Early settlement uses a spare slot. When all slots
are occupied, the relay leaves new work pending so sockets stay available
for reconnects, heartbeats, and results. Claim and settlement SQL have
separate concurrency limits.
A settlement retains its receipt while waiting for a query permit or after a
connection pool timeout. The 30-second retry budget counts completed attempts
and backoff. An in-flight query remains owned until it returns.
If retries are exhausted, the outcome is unconfirmed and the dispatch
stays out of the claimable queue. The
`astra_edge_dispatch_settlement_unknown_total` counter records claimed
unsent dispatches whose durable terminalization could not be confirmed,
including direct delivery and relay settlement. A lost response may mean the
write committed, or another terminal result may have won. Custom dispatch
adapters must implement the direct-settlement reporting hook to include their
direct outcomes. The
`astra_edge_dispatch_observation_unknown_total` counter records dispatch
identities reported to at least one waiter after an unknown observation error
exhausts its retry budget. A Server crash loses the in-memory proof that a claimed
request was never sent; the durable state alone cannot establish that fact.
The Server shares a FIFO 512 MiB budget for serialized relay request bodies,
accounted in KiB rounded up per row. A read-only probe counts up to 51 pending
rows to size the reservation and detect work beyond a single 50-row claim.
The relay releases the probe permit before waiting in FIFO order for one
4 MiB request reservation.
An empty observation or disconnect withdraws the wait. After taking a claim
permit and rechecking the connection generation, it uses immediately available
capacity to extend the reservation. The claim transaction selects the oldest
rows still pending at that point, up to the reserved row count. A full claim
uses any remaining rows from the probe to size its next batch, without probing
again. A saturated probe continues claiming bounded batches until a short
claim or an empty observation. Wakes received while waiting for capacity can
trigger a fresh probe after the observed batch is drained.
An empty probe avoids a transaction. A nonempty probe is followed by a
transaction that locks and fetches the pending rows. A 4 MiB reservation can
expand before claim, so the transaction can fetch up to 200 MiB across
50 rows when capacity is available. Unused bytes are returned as each payload
is read. When less than 4 MiB is free, a claim waits even if a smaller payload
could fit; payloads are never read before their maximum request size is reserved.
Submitted queries keep their database permits until they return. Each request
releases its remaining bytes after the relay sends it or drops its payload.
Protocol buffers and decoded validation use additional memory.

While the relay waits for the writer or flushes a frame, 30 seconds without
transport write progress closes that generation. Queueing and delivery use
the request's remaining tool budget. The existing timeout reconciliation
expires pending rows conditionally, preserving the result channel if a claim
won the race. The Edge heartbeat observes
positive transport reads below framing, so a frame in progress keeps the
connection live while its application Pong is queued. A silent transport
still expires. Pong requests coalesce in the existing writer task. A frame
whose send was polled retains its uncertain delivery status and remains
eligible for result replay. Queue time and earlier batch rows reduce the
remaining budget sent to the Edge. The relay sends an absolute cutoff even
for requests admitted with only a relative tool budget and preserves any
earlier admitted cutoff. The Edge rejects a first execution after that
cutoff, using the same synchronized-clock contract as other admitted Edge
work. A request already expired at receipt goes straight to a terminal
journal result. If the journal is full, the Edge still reports the deadline
rejection and includes journal pressure in its diagnostic fields. A duplicate
retains its existing result or active invocation.
The origin waits for the tool budget plus result grace.
A cancellation that changes a pending row reports `cancelled_before_claim`
both to the cancelling caller and on replay. Direct delivery and the relay
interpret the same stored cancellation and expiration receipts. These receipts
leave the overall execution outcome unknown when another delivery path cannot
be ruled out.
Expiry before the first
send poll records that this relay did not deliver the request. The tool
outcome remains unknown where another delivery path cannot be ruled out.
Expiry after polling closes the writer so buffered bytes
cannot be flushed by later work. A shorter-lived request can still expire
behind older reservations when retained payloads fill the shared byte budget.
Sockets renew first after 30 seconds. The second renewal is spread over the
following 15 to 30 seconds, then each socket renews every 30 seconds. Heartbeat
waits run beside frame reads and have a ten-second limit. The Server groups 5
to 64 published generations per update with a 500 ms collection window and at
most two batches in flight. A full affected count confirms the batch. A partial
write checks which exact published generations have a fresh heartbeat. Smaller
batches and generations without confirmation use the per-generation path.
Bulk and individual renewals share a pool-sized budget of at most four
concurrent writes. Pools of at least three reserve a checkout for other
traffic and permit two renewal writes to make progress around one blocked row.
The bulk checkout uses a one-second database lock wait and restores its
original setting before reuse. A batch checkout failure returns a storage
error to each waiting socket. Three consecutive storage failures retire the
socket. Closed sockets release their queued waits. A cancelled SQL checkout is
closed before reuse.
The CLI native delivery mode renews through that WebSocket. Generic interactive
HTTP registration and its heartbeat are started only for the HTTP delivery mode.
Registry cleanup has a single generation-fenced owner and runs independently
of batch settlement. A closed connection transfers cleanup to separately
bounded capacity before its live-connection slot is released; if that capacity
is exhausted, admission backpressures until an owner finishes. Socket receipt
workers own their first write and retries independently of frame handling and
socket cleanup. Up to eight workers per socket share 64 slots across the
process. A socket at either limit can still make one fresh attempt using
its connection slot. If that attempt needs a retry, the socket closes and
the worker retains its receipt. If all slots are busy, the reader
backpressures the next receipt for up to one second. On expiry the socket
closes and settles that receipt using its connection slot. Retries use the
settlement SQL limit and wait 100 ms, 200 ms, and 2 seconds after the preceding
error. Retry exhaustion closes the socket
for journal replay.
A receipt worker that cannot confirm its write within one second signals
the matching caller to use the batched observer. The live callback remains
eligible and the worker retains the submitted write. A final unconfirmed
disposition or socket closure also releases the callback. A live direct caller with a task
cutoff joins the same observer during the last three seconds of result grace,
leaving time for the observer's transient backoff and a read.
The live callback and observer share the original result deadline. Only the
connection that received the receipt can acknowledge it.
An invocation without a task cutoff starts its result grace when
observation begins. The batched result observer publishes terminal rows as
they arrive and confirms missing rows only at the end of the result set.
Each key owns its next observation time and its caller deadlines. A pending
row schedules its next read as it arrives, even if the statement has more
keys to return. The observer reads new keys promptly and backs off repeated
pending observations from 100 milliseconds to two seconds. The last three
seconds of a finite wait limit pending rechecks to 500 milliseconds. The
final 500 milliseconds use the initial 100-millisecond cadence. The
earliest live caller deadline determines when each window opens, including
while a pending key is already waiting to be rechecked. A confirmed local
receipt still resolves its subscribers immediately.

Due keys share the existing batched SELECT. Urgent reads use a spare slot
when available. A slow current read also opens a spare slot, where
background keys share a batch with work due around the same time. Pools
with room for two observer reads reserve capacity for receipt writes.
Under contention, a quiet read can yield early to a nearer queued deadline.
The observer uses a fixed 400-millisecond final read reserve for queued
reads and revised deadlines on keys already being read. Within that
reserve, a quiet read can yield to a later deadline, and a nearer deadline
can reclaim a slot even while its stream is producing rows.
A queued urgent read can start on a spare checkout at the handoff point
while an already-issued urgent read finishes. The observer retires the old
read 400 milliseconds after the handoff starts. Subsequent urgent reads can
reuse the freed slot up to that same deadline. The dispatch service uses one
SQLx checkout path and can reclaim the old checkout immediately when an
operation waits for a permit. Connection setup, idle checks, and SQL exchanges
can run alongside the old read once the permit is granted. Its stall retry
is timed from the original handoff.
A longer watchdog recovers silent checkouts and caps the time competing
background batches hold a slot.

After pool checkout the observer binds only keys with live subscribers.
Once all requested rows arrive or the remaining subscribers leave, the
response has one poll interval to drain. Reclaiming the old checkout in an
active handoff can end this drain early. A clean end lets the pool reuse the
connection. A stream error applies to unread keys, and an observed pending
row clears its observation error history immediately.
Known transient errors retain live waiters within their original deadlines.
Unread keys from each failed statement back off and retry together. If a
stalled read is interrupted, its unread keys retry in smaller batches. A
live deadline the failed read did not cover can bring its next retry forward.
A batch that yields to queued work keeps its cooldown for callers already
waiting at the handoff.
An unclassified database error is retried for up to 30 seconds per dispatch
identity without a successful observation, then reported as an unknown
outcome.
Dispatch claims, settlements, and wake observation retain their submitted SQL
until it returns. Closing a connection cannot establish whether the server
stopped a query. Conditional settlement preserves a terminal winner even when
an earlier outcome is unknown. On a panic or unknown query outcome, the
wake observer rate-limits retries while sending recovery wakes, then
automatically resumes batched observation. Ordinary database errors are
retried. A lost notification subscription closes the Edge connection so it can
reconnect. Pools of one or two connections use recovery probes to preserve
capacity for normal requests. The shared observer and registry heartbeat still
access the database; this is not a claim of zero idle SQL or bounded active
backlog scans. The dispatch index uses the fresh schema; there is no automatic
upgrade of the previous index shape. Cleanup correlates live-run custody through the
invocation identity inside `payload_json` on purpose: the `user_id` column
stores the edge dispatch owner, not the session principal that owns the
`agent_runs` row, so that JSON path is the only carrier of the custody key,
and `agent_runs` has a `(user_id, run_id)` primary key. The actual cleanup
plan depends on MatrixOne's optimizer.

The registry records the last heartbeat on the owner-scoped Edge row. Status,
durable dispatch, and Work target selection use the database clock to filter
published rows to the same 90-second lease window before decoding capabilities
or applying the target limit. Connection age comes from the exact local
generation. During publication, only the finalized socket's heartbeats
renew its lease. A rollback restores the predecessor's heartbeat evidence
from the registration snapshot. Pinned native dispatch resolves its owner
and Edge by connection key before applying workspace and capability checks. Durable dispatch to a
pinned same-owner Edge also loads just that registry record. HTTP binding and
callback authorization still resolve the published owner, identity, and scope
because their heartbeat cadence is independent of the WebSocket lease window.

For investigation, query structured Server connection logs by `connection_id`
or `edge_agent_id`. The detach event carries its reason, idle time, in-flight
dispatch count, and pending receipt count. Count route failures by error kind
and outcome certainty in the structured tool-route logs, then correlate by
Run ID and tool call ID. Registry lookup errors include the durable request ID.
The existing route failure diagnostic
distinguishes `no_fresh_edge_lease` from `registry_lookup_failed`; a post-dispatch
failure still carries the existing outcome-unknown evidence. These signals
come from the existing logs and tool results.

The tool callback log includes `ledger_enqueued` separately from
`delivery_route`. A durable delivery can also wake a local waiter. Insertion
notifies the waiters for that key using the existing callback expectation.
Each waiter subscribes before inspecting the ledger and rechecks ownership
and receipt contents on wake. The notification carries no result or authority.
Backoff still covers writes without an insertion notification and changes
to custody. The original receipt deadline and durable fallback still apply.

Work workspace attestation uses durable relay admission even when the Edge
socket is local. The relay checks the selected connection incarnation, its
attestation capability, and its materialization before stripping the marker
and forwarding the tool arguments.

## Durable sync dependency

### Sealed live capacity transport

Explicit Edge capacity providers may advertise a bounded public provider ID
and recipient key under `capacity_rpc_v1`. Handshake admission validates and
preserves this declaration; local endpoints and bearer keys never leave Edge.
This is generic transport, not a model tool inventory or another agent loop.
The shared Edge delivery owner handles these connection-scoped frames; a host
adapter supplies only its explicitly configured local provider. Disconnect
cancels and joins live calls without adding them to the invocation journal.

With the durable Edge registry configured, each node publishes its own
operator-configured `ASTRA_EDGE_CAPACITY_RELAY_ORIGIN` (HTTP(S) origin, no path,
credentials, query or fragment). This must identify one node, not a load-balanced
Service. Client-supplied routing metadata is stripped at handshake; only the
server writes `capacity_relay_v1`. A missing node route rejects capacity-bearing
registration. Normal Edge registrations do not require this setting.

`GET/POST /service/edges/capacity` require the existing private service key and
resolve the exact user/workspace/Edge through the canonical registry on every
request. Describe returns the current globally unique registry socket UUID as
an opaque string `generation`. Calls freeze that UUID. A non-owning node forwards
once to the owning node, which rechecks the registry and live socket. Registry
failure is explicit unavailability; replacement is binding changed. No redirect,
retry, durable queue, reconnection replay, alternate executor or payload decoding
is allowed. Loss after dispatch is outcome unknown. The in-process pool counter
continues to own socket cleanup/result matching but is not an external lease.

An explicitly unconfigured single-process registry uses its live pool directly;
this is a declared runtime topology, not recovery after a registry failure.

Edge-originated facts that must survive reconnect require durable outbox semantics. A local journal or in-memory ingestion channel is not enough for cloud-edge correctness.

## Test obligations

- reject a registration whose authenticated and declared Edge identities do
  not match;
- prove that failed durable registration cannot leave a dispatchable route;
- exercise overlapping reconnect and stale-disconnect ordering;
- cover silent sockets, a stalled upgrade, and exact-generation result replay;
- verify workspace-scoped dispatch and offline/degraded behavior.

## Edge disconnect settlement and result transport

Every connected Edge owns and joins its execution tasks. Socket and journal
errors pass through the same cancellation/settlement path as a clean close.
The executor must be allowed to finish asynchronous process-group cleanup;
dropping its future when a token fires is not cancellation settlement.
Reconnect cannot begin while the previous connection's tasks remain active.

`timeout_secs` is the deadline for requesting cancellation, not a deadline for
abandoning cleanup. Edge uses the canonical executor's cancellation contract:
generic asynchronous dispatch is cancellation-aware in the executor wrapper.
Bash and run_script terminate and reap their direct processes and attempt to
clean their process group. A process group cannot prove that descendants which
created another session have stopped. Configured CPU or memory limits still
require a working resource boundary before starting a script. A synchronous
non-yielding operation cannot be made preemptible by wrapping it in a Tokio
timeout. A Server-local executor that does not finish bounded cleanup reports
an unknown outcome rather than retaining the waiter and workspace indefinitely;
its old operation may overlap later work.

After cancellation the connection drops its completion sender and drains the
remaining senders while tasks finish, then joins their handles. It persists
actual success/error/cancellation evidence before reconnecting; queued results
are not discarded or rewritten as unknown merely because the socket closed.
Draining must continue even after a persistence failure to unblock senders.
Following a journal I/O or integrity error, no further append is attempted on
that connection; reopening validates the WAL and recovers records without a
durable completion as unknown. A connection reconnect does not imply a process
restart. The full wire budget owns both new terminal writes and recovery
validation; there is no separate legacy body-only result limit.

The shared `MAX_EDGE_MESSAGE_BYTES` budget measures the complete serialized
message, including identity, generation, metadata and escaping. The journal
persists an explicit unknown-evidence result if a completed result cannot fit.
On open it applies the same durable transition to any structurally valid
pending result whose complete wire envelope is too large. Results remain
pending until an exact ACK; this transition never requests re-execution of the
original tool.

Release candidates explicitly initialize the Rustls provider before TLS clients
are constructed. The joint CLI/Edge build runs an offline direct/CONNECT
certificate-rejection probe on its actual Edge binary. This probe is necessary
but does not replace successful WSS registration or live workflow acceptance.
