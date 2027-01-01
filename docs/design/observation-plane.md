# Observation plane

> Status: target design contract.
> Last updated: 2026-07-07.

The observation plane owns trace, audit, introspect, reflect, status, diagnostics, and supportability. It describes what the system knows about itself and what the agent/user may inspect.

This is a normative design contract, not an implementation status report.

## Principles

- Trace is structured runtime fact, not log text.
- Audit is durable accountability, not debug noise.
- Introspect reports current state and capability boundaries.
- Reflect reasons about strategy and quality within policy.
- Diagnostics must be specific enough to support recovery.

## Fact layers

| Layer | Examples |
| --- | --- |
| C0 control | session, run, task, checkpoint, leases. |
| C1 transcript | user-visible messages. |
| C2 audit | run events, permission decisions, provider decisions. |
| C3 trace | LLM rounds, tool lifecycle, retry/cache/sync decisions. |
| C4 debug | raw captures, support bundles, manifests. |
| C5 learning | redacted examples, labels, eval artifacts. |

## Default C3 events

An assistant answer is C1 conversation content, not an automatic decision fact.
Explicit decision records link to the event that establishes the decision and
its owner; copying answer text or tool names into an audit row cannot establish
authorization or the admitted tool surface. Canonical answer and usage producers
remain independent of that explicit decisions API.

The default trace schema should include:

- `llm_round_completed`;
- `tool_call_started`;
- `tool_call_completed`;
- `tool_call_failed`;
- `provider_decision`;
- `step_verdict`;
- `retry_decision`;
- `cache_decision`;
- `sync_status`.

Common causal fields:

```text
session_id
run_id
parent_run_id
turn_id
round_index
tool_call_id
provider_id
capability
cause_event_id
```

The separate prompt hash-diff product is retired: no per-request chunk hashes,
predecessor chains, periodic diagnostic checkpoints, or dedicated retention are
persisted. Run/Session state reads use their canonical facts without querying a
second prompt history. Actual provider identities, wire receipts, token/cache
usage, composition and coverage remain owned by model-request observation.
These measurements do not reconstruct the removed reuse/append/replace/drop
estimates. Explicit full captures retain request/response content and actual
provider receipts; their request content remains labelled as a pre-client
projection rather than exact provider wire bytes.

Persisted Context manifest parents/items, fixed 8k zone projections and their
per-attempt artifact-evidence list are also retired. Live assembly/SSE/CLI traces
and actual provider evidence remain, without claiming to reproduce those lists.
The diagnostic-only artifact reference counter is removed. An otherwise
unreferenced artifact can expire at its existing deadline; canonical tool,
transcript and other durable reference edges still protect it.

The dedicated runtime-promotion reporting plane is retired. The built-in runtime
has no producer of promotion verdicts; it no longer carries an empty verdict
buffer or runs a promotion writer at settlement. The two `/audit/promotions`
routes (global and Session-scoped), promotion DTOs and nine promotion counters
in `/audit/stats` are removed. Historical events remain ordinary owner-scoped
`agent_events` records under existing retention rules. Generic event input does
not certify a controller verdict. Real policy feedback, observers and turn
evaluation keep their existing owners.

Turn timeline enrichment reads tool facts only for the selected page's Run IDs.
An invalid selected fact fails that read; unrelated Runs are not decoded as a
side effect. Whole-Session tool analytics still reads the complete Session.

## Introspect

Introspect should answer:

- what state am I in;
- what providers are available;
- what tools are visible and why;
- what is blocked and how to unblock it;
- what context was loaded;
- what sync state is safe or degraded;
- what recent failures matter.

Tool-failure evidence used by SelfModel belongs to the current execution's
observability session. Publishing a tool round replaces that session's full
projection, including an empty result after recovery; it must not broadcast
one execution's health to other sessions sharing an observation hub.

Live execution, canonical tool-boundary feedback, and recorded round/trace
facts own runtime observations. The separate turn-metrics journal, trend
renderer, and strategy-change verification projection are retired. Context
pressure remains a live provider-boundary advisory at 0.70 and 0.90; it does
not authorize budget changes, tool restrictions, or completion. A fresh
pressure projection replaces any previous one, including after pressure drops.

## Reflect

Reflect is agent reasoning over observation facts. It should not mutate state by itself. It can propose strategy, identify uncertainty, and request action.

## Debug bundles

Raw debug bundles are C4 and off by default.

Requirements:

- explicit user or policy enablement;
- short TTL;
- manifest;
- redaction boundary;
- export and delete operations;
- audit event for creation/access/deletion;
- exclusion from default learning pipeline.

## Diagnostics quality

Bad diagnostic examples:

- unknown tool reported as missing runtime binding;
- provider offline reported as malformed call;
- plan-mode policy denial reported as tool absence;
- sync poison hidden as generic failure.

Good diagnostics include cause, scope, affected capability, resumability, and next action.

### Investigating model failures and service activity

The default `introspect` summary shows the recent model failure count and latest
kind. The errors view and local `reflect` fallback expose at most ten failures
from the current Run's last 512 recorded step events.
These are observed attempts, not a complete Session history. A missing provider
request ID or stream reason is unknown. The provider header request ID is
distinct from Astra's incoming HTTP request ID, physical attempt ID and model
response ID. Stream reasons distinguish an invalid delimited SSE event from an
invalid tail after clean HTTP body EOF; neither attributes blame to a gateway,
provider, proxy or network. Failed-round facts contain no response body,
reasoning or tool arguments.

| Failure case | Evidence and recovery |
| --- | --- |
| Chat or Work response headers or live SSE stops progressing | The SDK and Web use a five-minute transport idle budget. Valid event envelopes renew the budget. Web preserves the current Run and cursor and records the timeout phase, available upstream status, and cursor in a structured warning. Work retains its request identity for recovery. |
| A connection ends after returning part of a durable replay | A replay needs the upstream completion marker. Available events can still be observed, while the incomplete page remains eligible for repair. Finishing a replay releases its reader even if another consumer of the same response remains open. |
| Web cannot read supplemental Session attachments | Each listing has a five-second budget. A failed initial listing does not block submission or reconnection. Web warns with the failing phase and keeps attachments carried by Run events. |
| The first Web stream ends while Session creation is in flight, or the Runtime loses its receipt after commit | The Web store shares the pending write across callers. The Session creation transaction binds each new Web Chat UUID to an owner-scoped Session key. A replay uses the existing lifecycle fence to return the committed Session without another creation, quota reservation, or audit write. |
| The connection drops after Web submits a turn, before the Run receipt arrives | Web reports an interrupted observation and uses the existing conversation refresh to recover the admitted Run. Web includes its message UUID in the existing Run opening. The selected conversation can identify the submitted turn even when the browser only received the Session binding. |
| The Runtime returns an HTTP failure or a typed SSE error | The existing error frame carries the Runtime status, domain code, and request ID when available. The Web proxy gives the upstream HTTP error body five seconds to arrive. A live continuation keeps its interruption classification alongside those details. Web redirects to the Chat list only on the Web route's Chat-missing error. |
| A Web conversation read stalls, is disconnected, or receives a route error | Detail GETs and stream reconnection share the same 15-second budget across credential exchange, current-user authentication, exact Session lookup, and transcript hydration. The request uses one browser credential exchange and cancellation releases in-flight reads. An expired budget returns `504 / chat_read_timeout` with its phase. Browser HTTP errors retain the response status and carry available upstream evidence in the cause. The browser keeps one outstanding first-turn recovery read. A lookup made before Session creation can prompt one fresh read after a disconnect. An older snapshot of the same projection cannot replace the received output or cursor. An owner-scoped missing Session evicts even a concurrently refreshed directory entry. A newer local edit or conversation keeps its projection. |
| A live Web stream reconnects to another instance | The stream request supplies the bound Session and Run. The receiving instance uses its current projection or recovers it with the existing owner-scoped conversation read. A matching directory hint shares the read. Conflicting hints use the existing bounded retry before authorizing a continuation. A rebuilt projection reports its binding and cursor in the stream initialization. The browser keeps the displayed answer and reasoning through the earlier replay prefix. A busy lease or a reported conversation-read failure uses the same bounded stream retry. Rebinding preserves any scheduled backoff and a retry triggered by the browser's `online` event for the same Chat, Session, and Run. |
| An authenticated SDK request retries after a 401 | The SDK releases the unused 401 response before the retry. Cancellation releases it as well, while a failed refresh leaves the original response available to the caller. |
| A MatrixOne tool query stalls, disconnects, or produces a large result | The existing process supervisor bounds each MySQL invocation and reaps it on cancellation. The tool keeps a UTF-8-safe 20 KB preview and returns the original query failure without issuing automatic schema queries. A lost query result carries its source error and an unknown execution outcome, with any recorded pre-state snapshot. |
| The MatrixOne client reports a connection or statement failure | The existing tool result and failure log include the numeric MySQL code and SQLSTATE when available. An initial connection failure reports non-execution. An acknowledged pre-state snapshot establishes that the tool ran, even if the subsequent query fails to connect. A lost query result remains unknown and carries the snapshot evidence when available. |
| A shared SDK token refresh stalls after HTTP 401 | The refresh request and body share a 30-second budget. Expiry releases the waiting requests with their original HTTP response. Cancellation of an individual request only stops that request from waiting. |
| MCP delivers a matching JSON-RPC reply before the SSE response closes | The content type selects the decoder. A correlated rejection settles within the existing byte and time budgets even on a non-2xx response. A successful reply requires HTTP 2xx. A reset before matching evidence leaves a dispatched call's outcome unknown. |
| A provider response is interrupted, rejected, undecodable, or fails during attempt settlement | The returned model error keeps the observed HTTP status and available validated upstream request ID. The `llm.call` span records the received status and validated header request ID, with Bedrock preferring its native `x-amzn-requestid`. Settlement failures retain the observed provider outcome and available partial-delivery evidence. |
| A model call exhausts its existing retries | The final error carries the last attempt's classification and available response evidence. |
| The provider work budget expires while waiting for a retry | The deadline error carries the preceding attempt's HTTP status and validated request ID when available. No new attempt is dispatched. |
| A standalone completion receives an upstream rejection and logical settlement fails | The ledger error keeps its classification and carries the available upstream HTTP status and validated request ID in the existing error metadata. |

The existing round event includes the available provider HTTP status and request ID.
The errors view also shows recorded settlement failures when the provider completed.

For later analysis, use owner-scoped Session facts and structured service logs.
For example, query `agent_events` with the authenticated owner and Session,
selecting `JSON_UNQUOTE(JSON_EXTRACT(metadata, '$.error_kind'))` for failure
events and a bounded time/order window. `reflect` prefers recognized reported
error kinds across model and tool failures; an invalid reported kind remains
unknown instead of being guessed from text. When a tool event lacks a kind,
its bounded output may still support a heuristic classification. For a verified
synced Journal event of at most 64 KiB with no reported kind, `reflect` can recover
the typed prefix of its `error` field. The response omits error prose and never
classifies ordinary `turn_error` content as an error. Existing retention, sync
lag, redaction and source coverage still apply.

Service access logs use matched route templates, not raw request paths. Fast
successful health checks, Session Run polls and Edge heartbeats are DEBUG;
failures, slower calls and other routes remain INFO. The latency measures time
until response headers, not an SSE stream's lifetime. INFO access lines are
therefore selected observations, not a complete request count. An external
request ID that is not a UUID is logged as `sha256:<hex of the echoed ID>`;
the response still echoes the original ID. A recovery
warning is one scheduled recovery, not a count of all provider failures. It
retains runtime-generated Session and Run identities for joining to that Run's
step facts. Other IDs are logged as SHA-256 hashes for correlation; a
shared Run ID does not by itself select one physical attempt. Missing records
remain unknown. Full exchange capture is opt-in. Existing provider-failure
request artifacts may still contain request content and must be handled according
to their configured access and retention policies.

## Trace payload contracts

### `provider_decision`

```text
event_type = provider_decision
session_id
run_id
turn_id
capability
tool_name
provider_type
provider_id
route
admission_status
runtime_binding_status
fallback_policy
fallback_from
degraded_reason
offline_reason
```

### `retry_decision`

```text
event_type = retry_decision
session_id
run_id
turn_id
round_index
tool_call_id
retry_reason
retryable
attempt
max_attempts
next_action
```

### `cache_decision`

```text
event_type = cache_decision
session_id
run_id
turn_id
prompt_contract_version
stable_prefix_hash
dynamic_block_hash
cache_expected
cache_hit
miss_reason
```

### `step_verdict`

```text
event_type = step_verdict
session_id
run_id
turn_id
step_id
verdict
confidence
reasons
next_action
```

### `tool_call_started`

```text
event_type = tool_call_started
session_id
run_id
turn_id
round_index
tool_call_id
tool_name
provider_id
route
arguments_hash
started_at
```

### `tool_call_completed`

```text
event_type = tool_call_completed
session_id
run_id
turn_id
round_index
tool_call_id
tool_name
provider_id
status
duration_ms
quality_status
result_artifact_ref
completed_at
```

### `tool_call_failed`

```text
event_type = tool_call_failed
session_id
run_id
turn_id
round_index
tool_call_id
tool_name
provider_id
error_kind
retryable
quality_status
fallback_available
failed_at
```

### Server call capture scope

The Server records calls for admitted MOI workspace Runs and for explicit
`explain` Runs. A workspace is identified by the same authenticated provider
owner and canonical workspace UUID used to assign the Trace tenant. Resume
uses the durable opening and children use their inherited provider owner.
The database still checks session and Run ownership before writing events.

Ordinary native chat and service-only scopes leave call capture off by
default. They incur no call-detail or receipt writes. Enabling body capture
alone never selects additional Runs. An embedding that explicitly sets
`IngestionConfig.trace_all_runs` can record calls outside this default
scope. This does not grant body access, change tenant ownership or enable
explain spans. The capacity probe uses this option for its synthetic owner.

A receipt covers one agent loop. It includes that loop's primary requests,
inline compaction and model judgments made through its bound summary client.
Each child Run owns its own receipt. Standalone inference and control-plane
decisions outside the loop, including delegation slot selection, have separate
owners and are outside this count.

### Server tool call terminals and `agent_tool_call_details`

A successfully ingested Server tool call has one terminal row in `agent_events`
(`tool_call_completed`, `tool_call_failed`, `tool_call_rejected`,
`tool_call_reused`, `tool_call_suppressed` or `tool_call_deferred`) and one
`agent_tool_call_details` row with the same `(user_id, event_id)`. The turn
buffer enqueues them when the tool round is recorded. Later interruption or
eviction from the bounded turn window leaves the queued calls intact.
Queue rejection or a write failure can leave a gap. Check the Run delivery
receipt before treating a trace as complete. Workspace call capture does not require
`explain`. Only explain Runs also persist trace spans.

The terminal `event_id` is derived from the session and the canonical
`tool_call_id`, which is already scoped to user, session, Run, turn chain and
model round. A replay, recovery or duplicate delivery therefore resolves to the
same row: an identical payload is a replay and a different one a collision.
Neither adds a row, an edge, a detail or a session event count.

| Column | Meaning |
| --- | --- |
| `invocation_key` | `ToolInvocationIdentity::storage_key()`, shared with the invocation ledger. NULL when the producer recorded no identity, such as a wire-schema rejection. |
| `provider_tool_call_id` | The id the model sent, including calls suppressed before dispatch. `agent_events.tool_call_id` is the canonical runtime id. NULL when unavailable. |
| `disposition` | `executed`, `unknown`, `rejected`, `reused`, `suppressed` or `deferred`. |
| `execution_ok` | Known executor outcome for executed calls. NULL when the call never ran or its outcome remains unknown. A delivery failure after a successful execution keeps `true`. |
| `failure_stage` | `argument_validation`, `capability_unavailable`, `admission`, `dispatch`, `execution` or `delivery`; NULL when the call did not fail or never needed to run. Derived from typed producer facts only. |
| `error_kind`, `error_message` | Typed `ErrorKind` (snake_case) and the producer error (at most 500 characters). The message is stored only with bodies enabled and is cleared with them. |
| `arguments` | Credential-redacted arguments recorded in the journal. A malformed call with a synthetic transcript placeholder has NULL arguments and status `not_captured`. A genuine empty object remains distinguishable. |
| `result` | Governed result from the tool journal. The model-facing projection can differ. |
| `*_status` | `available`, `truncated` (a prefix of up to 256 KiB or NULL), `artifact` (out-of-line result), `redacted` (sensitive content withheld), `disabled` (body capture off), `expired` (cleared by retention), `not_captured` or `not_applicable`. The body is non-NULL only for `available` and `truncated`. |
| `*_bytes` | Original UTF-8 length when known, including for malformed argument strings and withheld journal previews. NULL if unknown. |
| `batch_id`, `dispatched_in_parallel` | Scheduler batch facts; NULL when execution did not start. |
| `body_captured_at` | Database time the bodies were stored; NULL when none were stored or after retention cleared them. |

With bodies enabled, the tool detail also holds the final text tool message
in `model_result` after tool result budgeting, including pre-resolved results.
This records the local model context. It cannot establish whether a later
request reached the provider. Non-text and unobserved results have no
projection. When `model_result_status` is `same_as_result`, read `result`
and its current `result_status`, including expiry. Distinct text is bounded
and redacted separately. All bodies on the row share one retention timestamp.
With capture disabled the model-facing columns are NULL. Error text is
excluded from terminal metadata.

Journal previews that join the head and tail of a result have status
`truncated` with NULL text. A distinct model-facing result keeps its own status.
An available body preserves an empty string, `[]` and JSON `null` as
distinct values. Recognized credentials in a body suppress the body.
Error previews are limited to 4096 bytes and sensitive values are withheld.
The following settings control capture and retention.

| Setting | Default | Effect |
| --- | --- | --- |
| `ASTRA_TRACE_BODIES` | off | `1` or `true` stores tool arguments, results, model-visible text and error messages. Any other value except `0`/`false`/empty is logged and treated as off. `redact_content` keeps governing only the `content` column. |
| `ASTRA_TRACE_BODY_RETENTION_DAYS` | 15 | Bodies captured longer ago are cleared, oldest first, by the leader-leased runtime sweeper (hourly, bounded batches). Their status becomes `expired`; the execution facts and the terminal event stay. A value that is not a positive integer is logged and uses the default. |

The database clock that stamped `body_captured_at` determines eligibility.
Only a column that held text changes to `expired`, including a stored prefix
or an empty string. A withheld body keeps its original status.

Each hourly sweep clears up to 100 batches of 1,000 rows per table.
Sustained expiry above 100,000 rows per hour in any table can build a backlog.
The window sets the earliest cleanup time. For capacity checks, monitor the
backlog warning and compare the oldest non-NULL `body_captured_at` in each
table with the database clock and the configured window.

The terminal rows themselves follow `agent_events`: session hard delete and the
single-event delete API remove the detail with its event. A QUERY publication
reads the live rows, so a consumer that needs bodies beyond the window must
copy them within it.

A trace per Run joins the 1:1 row; no JSON functions are needed. Include
`session_id` in the join so MatrixOne reads only that session's details
through `idx_agent_tool_call_details_owner_session`:

```sql
SELECT e.run_id, e.event_type, e.meta_tool_name,
       e.tool_call_id, d.provider_tool_call_id, d.disposition,
       d.execution_ok, d.failure_stage, d.error_kind,
       d.arguments_status, d.arguments, d.result_status, d.result,
       e.meta_duration_ms, e.created_at
FROM agent_events e
JOIN agent_tool_call_details d
  ON d.user_id = e.user_id AND d.session_id = e.session_id
 AND d.event_id = e.event_id
WHERE e.user_id = ? AND e.session_id = ? AND e.run_id = ?
ORDER BY e.created_at;
```

A downstream projection can `LEFT JOIN` the details into its events
projection or publish the details separately. A previous QUERY publication
benchmark on MatrixOne `nightly-a310f816` used one workspace of 100k
events and 30k details. It predates the combined model-result columns.
A Run's trace took 8.5 ms with the join and
11.8 ms with a subscriber-side join of two publications; a workspace-wide
count over event columns rose from 21 ms to 34 ms with the join, because
MatrixOne keeps an unused `LEFT JOIN` and reads every detail row; failures
by stage took 24.5 ms through the join and 6.1 ms from a separate details
publication.

Failures by stage within completed Runs count each call once:

```sql
SELECT d.failure_stage, COUNT(*) AS calls
FROM agent_events e
JOIN agent_runs r
  ON r.user_id = e.user_id AND r.session_id = e.session_id AND r.run_id = e.run_id
JOIN agent_tool_call_details d
  ON d.user_id = e.user_id AND d.session_id = e.session_id
 AND d.event_id = e.event_id
WHERE e.user_id = ? AND r.status = 'completed' AND d.failure_stage IS NOT NULL
GROUP BY d.failure_stage;
```

### Server model invocations, `agent_model_call_details` and `agent_model_attempts`

Each successfully ingested logical request leaves one `model_invocation` row in
`agent_events`, one `agent_model_call_details` row with the same
`(user_id, event_id)`, and one `agent_model_attempts` row per physical
provider request keyed by `(user_id, invocation_event_id, attempt_index)`.
A logical request is one `(Run, operation, turn, round, logical_attempt)`;
`logical_attempt` increases for an output-cap continuation or another request
the host issues within the same round. The physical attempts are the HTTP
retries inside that request (at most `LLM_MAX_RETRIES + 1`). A Run that MOI
resubmits is a new Run and gets its own invocations.

The host records the invocation after the provider call stops, including a
failure or cancellation, and the turn buffer enqueues it at once. The event id
is derived from the session and those coordinates, so a replay adds no row.
An inline auxiliary request uses its summary invocation ID as the operation
ID. Its attempts, usage, timing and typed outcome share the Run receipt.
Its input, output text and error messages stay private even with body
capture enabled. It never replaces the active tool batch or input prefix.

Model invocations, suppressed calls and deferred calls use the telemetry
budget. Under pressure this reserves space for execution outcomes, decisions
and lifecycle events. A shed observation counts as a rejected delivery.
The tool terminals of the following tool round set
`parent_event_id` only for an original provider id in that invocation's
request batch and the same Run. Runtime-generated dispatches stay unlinked.
The invocation timestamp is the provider completion time. Its trace duration
rounds up to milliseconds so a derived start encloses sub-millisecond attempts.

Usage is recorded in the detail and the attempts only. `agent_events.token_*`
stays NULL for invocation events; `agent_runs` keeps the only aggregate.
Reasoning text is never recorded.

`agent_model_call_details`:

| Column | Meaning |
| --- | --- |
| `operation_id`, `logical_attempt` | The inference operation and the logical request within the round. |
| `purpose`, `model`, `provider` | `InferencePurpose` (snake_case) and the admitted model and provider. |
| `status` | `succeeded`, `failed` or `cancelled`. |
| `finish_reason` | The provider's raw finish reason; NULL when it sent none. |
| `effective_finish_reason` | The reason that drove lifecycle decisions, only when it differs from `finish_reason`. |
| `error_kind`, `error_message` | Typed `ErrorKind` of a failed or cancelled request and its message (at most 4096 bytes). The message is stored only with bodies enabled. |
| `usage_status`, `input_tokens`, `cache_read_tokens`, `cache_creation_tokens`, `output_tokens` | Qualified usage summed over the attempts. A lane is NULL, never 0, when any dispatched attempt did not report it, so a retry after an unreported failure leaves the total unknown while the successful attempt keeps its own count. `provider_exact` when every lane is known, `provider_partial` when some are, `unavailable` when none are. |
| `provider_response_id` | The response id, or the last one an attempt reported. |
| `ttft_ms`, `duration_ms` | Time to the first stream update and the whole request, across its attempts. |
| `attempt_count`, `failed_attempt_count` | Physical attempts and those whose terminal was not `succeeded`. |
| `first_attempt_error_kind`, `last_attempt_error_kind` | Error kind of the first and the last attempt that reported one. |
| `tool_call_count`, `tool_calls` | Ordered requests before tool admission, including refusals and duplicates. The JSON list holds `provider_tool_call_id` (null for an invalid ID) and `name` (empty for an invalid name). The column is NULL for no calls. Arguments live in `agent_tool_call_details`. |
| `output_text`, `output_status`, `output_bytes` | The answer text uses the same limits as tool bodies. An interrupted stream with provisional visible text has status `incomplete` and the observed byte count. Its text is withheld, including with body capture enabled. `not_applicable` means the request produced no output. A tool-only answer stores an empty string with capture enabled. |
| `body_captured_at` | As for tool call details. |

`agent_model_attempts`:

| Column | Meaning |
| --- | --- |
| `attempt_index` | 0-based physical attempt within the invocation. |
| `http_status`, `upstream_request_id` | Response status and an optional bounded request id. Both are NULL without response headers. Only the status is exposed to MOI. |
| `request_id`, `protocol`, `request_hash`, `wire_bytes` | Identity of the exact serialized provider payload. |
| `dispatch_started` | Whether transport started; a prepared request that never left has `false`. |
| `status`, `error_kind`, `error_message` | The attempt terminal; NULL when none was observed. The message follows the body setting. |
| `usage_status` and the token lanes | Usage the attempt reported, as above. |
| `provider_response_id`, `started_at`, `ended_at` | Response id and the times the runtime admitted the request and saw its terminal. |
| `body_captured_at` | Set when an error message was stored. |

`ASTRA_TRACE_BODIES` and `ASTRA_TRACE_BODY_RETENTION_DAYS` govern these bodies
as well: the sweeper clears `output_text` and the error messages, sets
`output_status` to `expired`, and keeps every fact and token count. Session
hard delete and the single-event delete API remove both tables with the event.

A Run's model requests and their retries:

```sql
SELECT e.event_id, d.logical_attempt, d.status, d.usage_status,
       d.input_tokens, d.output_tokens, d.attempt_count,
       a.attempt_index, a.status AS attempt_status, a.error_kind
FROM agent_events e
JOIN agent_model_call_details d
  ON d.user_id = e.user_id AND d.session_id = e.session_id
 AND d.event_id = e.event_id
LEFT JOIN agent_model_attempts a
  ON a.user_id = d.user_id AND a.session_id = d.session_id
 AND a.invocation_event_id = d.event_id
WHERE e.user_id = ? AND e.session_id = ? AND e.run_id = ?
  AND e.event_type = 'model_invocation'
ORDER BY e.created_at, a.attempt_index;
```

### What a Run delivery receipt proves

Astra publishes one terminal per observed tool call and one event per logical
model invocation. An invocation can have zero or more physical attempts.
Only the client transport can observe those attempts. An HTTP 200 records
receipt of headers, even if the response stream subsequently fails. A gateway
retry that never reaches this client is unobservable. Never infer its count
from a response id, latency or the eventual Run outcome.

The producer counts calls before queue admission. Each original tool
request needs a matching terminal from the same Run and response. A missing
terminal counts as a rejected delivery when the round closes, the next
primary invocation arrives or the Run ends. This includes malformed requests
and whole batches rejected before dispatch. The producer never invents an
execution ID or a tool outcome to fill the gap. Runtime-generated dispatches
also count toward `expected_tools` and have no issuing model.

Private requests reserve their delivery before provider I/O. Sealing stops
new reservations. An abandoned reservation leaves an unresolved delivery.
Duplicate or out-of-range physical attempt indices reject that invocation
before batching. Valid peers can still commit. Only parent events classify
replays. Conflicting detail rows roll back the transaction.

The worker accounts for each delivery once in fixed-size counters shared by
the producing execution. Only explicit measurement probes reserve report
channel capacity and record individual timings. The event queue still
enforces global, owner and session limits.

After the terminal commit and the final call handoff, the winning owner
seals the counters. For a streaming root Run this happens before optional
projections. Sealing performs no I/O. A session batch can contain calls
from several Runs. The worker counts newly inserted calls separately for
each producer. When the batch includes all of a producer's outstanding
calls, it can append that producer's `agent_run_trace_coverage` row in
the same transaction. The insert requires a visible terminal for the same
user, session, Run and generation. A stale producer cannot certify a peer.
Only commit acknowledgement confirms the receipts. If a receipt statement
fails, the worker retries the events without those receipts.

The owner releases the loop state before waiting for delivery. If calls
remain, it requests a flush for that session. This bounded hint respects
admission, retry backoff and busy writers. Only after
all calls settle can it write a separate receipt for an earlier flush,
replay, rejection or unknown delivery. Commit acknowledgement precedes
settlement, so the two writers cannot race. The overall deadline is six
seconds, including at most three seconds to obtain an ingestion permit and
a database connection. Waiting for delivery holds neither.

A timeout increments the worker error count and leaves the Run outcome
unchanged. Diagnostics distinguish waiting for call delivery, an unconfirmed
write and a failed write. A late batch can still commit its receipt after
the owner stops waiting. The worker counts that receipt at commit without
erasing the timeout. Missing coverage remains unknown. Root and child Runs
use the same protocol.

| Delivery state | Meaning |
| --- | --- |
| `complete` | All observed calls were newly inserted in this generation. |
| `incomplete` | At least one delivery was rejected. |
| `unknown` or no row | Missing terminal, replay ambiguity, resumed execution, uncertain delivery, timeout or loss of the producer. |

A receipt describes delivery at commit time. Check current row counts against
`expected_models` and `expected_tools`, verify the attempt counts and tool
parents, and check each body state before export. A later single-event delete
can invalidate an example. Successful delivery does not certify that a
request succeeded, that a tool ran, or that its content remains available.
Session deletion removes the receipts and all child records. A new Run is
never linked by guessing from proximity, session order or equal text.

### Optional model input

For a newly admitted independent root Run, input projection requires an
eligible Trace sender, `ASTRA_TRACE_BODIES=true` and the JSON boolean
`trace_model_input: true` in Session metadata. The server reads the setting
under the existing Session lock at Run start. Missing, false and non-boolean
values disable projection. Changes apply to the next Run. Child and resumed
hosts do not inherit the opt-in. The source column
`agent_model_call_details.input_delta` contains only the pre-client
projection. It does not represent the exact provider wire bytes.

The diagnostic `full_llm_capture` setting and its deployment default remain
independent, with separate access controls. To collect only projected input,
use `{"trace_model_input":true,"full_llm_capture":false}` in Session metadata.
Diagnostics alone no longer enable projection. Enabling both retains the
projection and the complete diagnostic snapshots in the journal and artifacts.

A projection stores the changed suffix of messages, a reference to the
previous invocation in the same Run when a prefix or the tool list is reused,
and the digest of the reconstructed projection. Each sixteenth record ends
a chain. A missing or inconsistent parent invalidates reconstruction.
`input_bytes` measures the projected request before delta encoding. A delta
over 256 KiB has status `truncated`, no partial JSON and no reusable prefix.
Tool parameter schemas retain property names such as `reasoning` and
`metadata`. Credential checks include schema descriptions and defaults.
Private message content or a credential match gives status `redacted`,
with no body or reusable prefix. Only `available` is eligible for
exact reconstruction of the projection. Retention clears input, output
and error bodies. Do not join expired references to another owner or Run.

The source reader must first authorize one owner, session and Run. Fetch
only that scope, including the live session check, then pass its event-id
map to `reconstruct_model_input`. A missing, invalid or expired reference yields
`ModelInputError::InvalidReference` and no reconstructed payload.
No workspace SQL permission grants access to input deltas, snapshots,
reasoning, request identifiers, request hashes or raw provider metadata.
The MOI content permission covers user/assistant transcript text, governed
tool bodies, model output and selected error text. It does not grant access
to the system prompt or the model input.

```sql
SELECT d.event_id, d.input_status, d.input_delta
FROM agent_model_call_details d
JOIN agent_events e ON e.user_id=d.user_id AND e.session_id=d.session_id
                   AND e.event_id=d.event_id
JOIN agent_sessions s ON s.user_id=e.user_id AND s.session_id=e.session_id
WHERE s.user_id=? AND s.session_id=? AND e.run_id=?
  AND s.delete_requested_at IS NULL AND e.event_type='model_invocation';
```

### Local performance qualification

The proposed budget for facts is no missing deliveries under nominal load,
no body bytes, and at most 10% or 10 ms additional P99 (whichever is larger)
for both first text and completed turns. The proposed full-input budget is
at most 25% or 25 ms additional P99 and 256 KiB per stored input delta.
Both tiers must sustain at least 90% and 75%, respectively, of baseline
completed turns per second including drain. These are proposed thresholds
for review. A small development smoke run cannot approve either budget.

Use a disposable MatrixOne catalog with the normal Astra DB test settings.
Prebuild the runtime test binary and run the test separately for each tier
under the platform's process time and peak RSS tool. Use 100 or more samples
per cell on a dedicated machine, alternate tier order and repeat with the
same provider and database versions. Every tier uses the configured SQL
pool, a connected ingestion worker and deterministic streaming responses.
Compare the same workload on a production baseline build before changing
defaults.

- `off` runs ordinary chat with call capture off.
- `mixed` enables `explain` for one in four users with bodies off.
- `facts` captures call facts for every Run with bodies off.
- `input` collects projected input and Trace bodies with diagnostics off.
- `full` also enables diagnostic capture.

The concurrent scenarios use a different user and session per request, with
both short chat and six tool requests per turn. Set `ASTRA_TRACE_CONCURRENCY`
to the in-flight limit (default 32). Choose at least that many samples.
The large-result probe
measures ingestion separately and does not report provider latency. The
repeated-tool scenario also checks each terminal against the issuing model
in the same owner, session and Run. A complete receipt alone cannot prove
that the model linkage survived suppression.

```sh
export ASTRA_TEST_DB_IT=1 ASTRA_TRACE_SAMPLES=128 ASTRA_TRACE_CONCURRENCY=32
for tier in off mixed facts input full; do
    ASTRA_TRACE_BENCH="$tier" cargo test --locked -p astra-runtime --lib \
        db_call_capture_capacity -- --ignored --nocapture --test-threads=1
done
cargo test --locked -p astra-services --test model_call_details_db_it \
    measure_large_tool_capture -- --ignored --nocapture --test-threads=1
```

Record `TRACE_PROBE` and `TRACE_LARGE` aggregate output only. Timings use
microseconds except the delivery histogram's P99 upper bound in milliseconds.
Percentile arrays give P50, P95 and P99. Compare foreground and drained wall
time, the oldest event at dispatch, batch attempt duration including waits,
and separate maxima for receipt settlement and standalone writing. These
maxima can come from different Runs. `batched_receipts` counts receipts
confirmed with a call batch, including late commits. Count one event and
one detail per call, one additional row per physical attempt, and one
receipt per settled Run with observed calls. The body byte count measures
stored values, excluding keys, indexes, database framing and diagnostic
artifacts. The wire size is a provider traffic reference. Neither is the
physical database size.

## Model request attribution and usage

For local CLI child runs, the existing `agent_spawned` journal and Trace event
carry a credential-free `model_configuration` snapshot: effective thinking and
first-output cap at spawn, the requested Offering when known, and a prepared
Offering/model identity when available. `catalog_resolved` means directory
resolution only; `admission_validated` means batch admission passed before
launch. The requested Offering may be inherited, not explicitly chosen by the
user. These are spawn-time configuration facts, never proof that a provider
accepted the request or consumed a particular reasoning level. Actual request
and usage attribution remains with inference evidence; absent evidence is
unknown, not zero.

Agent model calls emit request-local wire/dispatch/terminal observations through
the existing trace projection. They do not synchronously insert accepted and
terminal request-context rows. A process crash may lose uncommitted observations;
missing evidence remains unknown. Trace failure does not reject a completed model
response.

Standalone inference accounting stores content-free accepted/terminal request diagnostics
in `model_request_context_events`. These records complement `agent_events` and
are exposed through the existing owner-scoped request queries and session
observability projection. They do not require full prompt capture.

The accepted row stores immutable request context once. The terminal row stores
only a strict `model_request_terminal_v1` fact: outcome, response identity,
usage coverage and normalized usage, error kind, and measurement source. The
shared reader hydrates the existing full public event from the exact
owner/session/run/attempt/invocation partner, even when the accepted row lies
outside the requested page. Missing or inconsistent evidence is an error, not
an omitted terminal or fabricated usage. Normal terminal writes do not read
the accepted row; crash recovery retains its existing accepted-context lookup.
Topology, provider, purpose and usage remain in the request and terminal
payloads. The table carries the keys and outcome needed for pairing and
retention. The model dashboard aggregates process-local main-attempt,
standalone completion and provider admission calibration counters in Prometheus.
Standalone outcomes count completed requests after provider admission and
distinguish provider errors from ledger errors. Counters reset with the process.
Exact historical usage remains in Run terminal receipts and the inference ledger.

Capacity compaction and expiry share one retention owner. Diagnostics remain
pinned while their invocation is admitted, a physical attempt is open, or any
settlement debt remains, including quarantined debt. Missing or contradictory
canonical ownership also prevents deletion. The 2,048-record capacity and
30-day age are soft limits for unresolved work: diagnostic reclamation must
not destroy evidence still required for accounting or crash recovery.

A terminal append checks the existing event count in the same SQL statement.
When the scope is full, the request appends the fact and runs the bounded
compaction batch. Smaller scopes save one SQL statement on each terminal fact.

Eligible complete pairs are marked and deleted atomically under their physical
attempt locks. Expiry walks old rows using the existing timestamp/event index,
then checks the complete bounded owner/attempt groups. A fresh terminal protects
its old accepted partner. The transient cursor advances past pinned rows even
when no deletion occurs and wraps after a pass; restart safely repeats work.
The existing leader sweeper catches up within page/time budgets, checking
cancellation and leadership between pages. Other cleanup retains its normal
five-minute cadence. No durable cursor or per-request global sweep is added.
Unresolved incidents can retain evidence beyond the diagnostic limits; backlog
convergence still depends on measured service capacity exceeding arrivals.

This storage encoding requires coordinated producer/reader/recovery deployment.
It does not decode old full-context terminal payloads or migrate/delete them.
Stored diagnostics must use this encoding before querying with the new reader.

`ModelRequestContextEvent.route` projects non-secret facts from the admitted
inference plan:

```text
route_id
invocation_id
upstream_model
execution_placement
access_kind
```

The adjacent request identity owns the Offering, configured model, purpose,
session/run/turn/round, and physical request ID. Accepted and terminal events
must agree on route attribution, including recovery after process failure.
The admitted route is required; missing or null routes are invalid records.
Credentials, owner/admission tokens, endpoint URLs, and raw prompt content do
not belong in this projection.

Request diagnostics use one strict current encoding, without historical
decoders, migration or mixed-version support.

Usage coverage is independent of request outcome:

- `provider_exact`: observed usage is available, including a measured zero.
  Full-input budget errors and cache-read share may be computed.
- `provider_partial`: retain observed token lanes, but do not report them as
  a complete input measurement, budget estimate error, or cache-read share.
- `unavailable`: usage and measured diagnostic fields are absent, not measured
  zero-token billing.

Session Audit request usage reads retained physical provider attempts for the
authenticated owner and session. It counts failures, cancellation and unknown
delivery as attempts; each token lane reports a known sum and the number of
attempts that observed that lane. A missing lane is unknown, not zero. This
snapshot is not proof that retained records cover the session's lifetime.

Session Audit tool analytics expose `partial_run_ledger_and_standalone_tool_events`:
Run-ledger and standalone tool-event observations, excluding tool calls embedded
in synced turn envelopes and records still pending on clients. Anonymous records
may overlap. `success_marked_observations` and `failure_marked_observations`
reflect source markers, can include unknown outcomes, and do not partition all
observations: pending and nonexecuted calls may be in neither group. Existing
reconciliation also uses weaker Run/call IDs and can hide independent or
conflicting standalone events. These counts are not verified execution outcomes,
complete source counts, or lower bounds. Even empty analytics reports carry this
scope. Turn details use a null `ok` for an unknown outcome. Their
`tool_calls_may_overlap` flag indicates that carriers without a complete common
identity remain separate observations. Error-fact counts
reflect selected error-marked events and terminal facts; these can overlap or
include unknown outcomes and are not counts of all failed invocations.

Session-list and cross-session token fields are partial event-column sums.
An input column is present only when fresh input, cache reads, and cache creation
are all known; the sums can therefore omit known buckets. Different event carriers
can repeat usage, so these are not deduplicated totals or provider bills.

Inference routes retain optional admission-time price snapshots. Session Audit
prices each retained physical attempt once, including priced retries and failures,
using its retained snapshot and separately observed fresh-input, output, cache-read
and cache-creation lanes. The USD estimate is not a provider invoice or proof of
complete lifetime coverage. Empty ledgers, nonterminal attempts or missing price
or usage evidence keep cost unavailable with `historical_attempt_coverage_incomplete`.
Current catalog prices or a display model name never fill those gaps or reprice history.

Live runtime and feedback cache-read percentages require a positive observed
input-token denominator. With no input measurement they display `unknown`, not
`0%`; an observed positive input with zero cache reads may display `0%`.
This live snapshot is not a durable session or task-tree usage aggregate.
It does not establish whether a provider omitted cache buckets; request-ledger
usage coverage remains authoritative for that distinction.

Accepted events have no provider measurements. Terminal diagnostics with
unavailable usage store nullable token columns as `NULL`. Aggregate request
counters still count those attempts; token sums contain only observed usage
and do not establish complete billing coverage. Consumers estimating cost or
building learning examples must retain per-request coverage and treat missing
or expired diagnostics as unknown. Foreground settlement and recovery share
the same coverage projection.

## Persisted token evidence and audit projections

Canonical persisted token lanes are disjoint fresh input, cache read, cache
creation, and output. Missing or null is unknown, not measured zero. Derived
input and total counts require all contributing lanes. Malformed supplied
counts, contradictory totals, and overflowing known subtotals are rejected at
the shared parsing boundary. An observed but unavailable accounting sample is
distinct from absence of an accounting sample.

The model invocation and attempt tables retain `measured_input_tokens` from
canonical usage for context analysis. It includes cache reads and writes.
Use it on its own, never add it to the disjoint lanes or mix attempts with
invocations. A measured prompt without a full billing split is
`provider_partial`, including an explicitly measured zero. It does not
complete a missing billing lane or qualify the canonical total. The value is
bound in each existing batched insert, independently of body capture.

Journal numeric evidence stays in the existing nullable token fields. Only an
all-unknown sample carries `metadata.qualified_usage: {}` as a presence witness;
this metadata field must not duplicate numeric lanes. Invalid witnesses or
witnesses conflicting with numeric fields quarantine the sample as unavailable.
Run summaries retain `total_tokens: null` when accounting scope metadata would
otherwise erase the canonical empty-sample shape. Recovery requires explicit
nullable qualified and latest-physical usage fields; checkpoints missing them
are rejected rather than inferred from observed subtotals.

Audit turn/detail token fields and session request-usage lanes serialize
unknown values as explicit nulls. Session lane sums use checked addition;
missing evidence or overflow makes that lane unknown without discarding other
lanes. An explicitly examined empty sample set has zero totals, whereas a
missing summary defaults to unknown. A newer cumulative response replaces the
older response; it must not borrow older values to fill unknown fields.

Cost estimates require all four lanes and their applicable prices. Partial
samples count as unpriced, not as free requests. An all-unpriced sample set
omits the cost estimate and per-model map. These counts describe selected
accounting rows, not proof of coverage of every physical provider attempt.
Top-level session SQL token sums remain observed subtotals, not certified
complete totals. Primary and auxiliary attribution must be established before
interpreting a sample as one model's cost.

Workspace/session restoration counters remain observed subtotals. Combining
local and cloud counters does not establish common request coverage or model
attribution. `/ask` must carry that limitation instead of deriving a session
cache percentage. The current-session `/cost` and TUI `/stats cost` view is a
current-rate scenario on those counters, not session billing; missing prices
remain unavailable, and no actual savings or per-turn average is inferred.
Qualified per-turn metrics remain independent of these historical counters.

Live cumulative monetary estimates are nullable through session state,
rollback, TUI and dump projections. A known-empty local state may start at
zero, but attaching a session does not establish historical cost coverage.
Aggregate token counters plus current or fallback model prices cannot qualify
the complete cost of primary, auxiliary, delegated and retried work. Until that
attribution is available, successful and failed turns retain an unknown cost,
not a zero amount or a priced subset. Journal-only exports likewise have no
complete monetary evidence. Current-rate scenarios remain available separately.

## Semantic judgment trace

Server lifecycle observability flushes prepare one annotated journal batch for
local persistence and the existing bounded ingestion sender. Only generic
`TraceSpan` records use this handoff; other event families retain their existing
durable owners. Trusted owner/session and the captured execution generation bind
the process-local sink once; this is not per-fact generation verification.
Generic trace IDs need not be run IDs. Typed semantic readers validate their
own run correlation. Historical facts may flush after waiting, cancellation or owner
transfer without granting the old execution new authority. The owner enqueues
the prepared spans before opening the local journal. The runtime releases
the shared Run map before waiting for a journal write. It awaits file locks
and durability operations on the blocking pool in the same owner scope,
including on interruption. Local I/O failure
does not suppress enqueue or consume the retained buffer; missing/closed/full
ingestion does not suppress local persistence. Exact batch replay retains the
content-addressed storage ID. Changed interruption/eviction annotations change
that ID; semantic readers reconcile equivalent observation identities, while
generic trace readers must not assume annotation-changing retries are unique.
The shared queue prioritizes critical audit traffic. Delivery remains
best-effort. The scheduler groups events by authenticated owner and session.
A batch head containing call details gets its own transaction. Sparse ordinary
events may share a transaction when due or when they fill a batch together.
If a shared transaction rolls back, the worker retries unresolved heads
individually. Event rows, details, causal edges, session counters and end
effects commit together.

By default event batches and coverage writes share a process-local limit.
It is the smallest of the configured concurrency, half the pool, and the
pool maximum minus two. Each term has a floor of one for small pools.
A single connection cannot provide foreground headroom. Multiple workers
over the same pool should use one explicit limiter sized for that pool.
There is no cross-process reservation.

The worker coordinator keeps database attempts and retry timers outside its
receive path. Accepted facts enter a per-owner/per-session FIFO; only one
attempt for that key may be active, and a failed head remains ahead of later
facts for the same session. Runnable owners rotate first, then their runnable
sessions, so one owner with many hot sessions cannot consume every dispatch
turn. `batch_size` bounds one transaction. A sparse session becomes
runnable at an absolute deadline established by its oldest buffered fact;
later arrivals do not reset that deadline. Retry backoff consumes neither a
database slot nor the receive loop. This is process-local dispatch fairness,
not equal SQL execution time or cluster-wide fairness.

Every accepted fact owns one admission lease from before channel entry through
queued, retrying, and in-flight states. Global, per-owner, and per-session
limits apply to event count and retained bytes. Before sizing a large tool
result eligible for compression, the sender checks for exhausted event slots.
It releases the queue lock before encoding and rechecks all limits when
acquiring the lease. The charge starts at the compact JSON size. With body
capture enabled, the queue can losslessly compress a governed tool result
of at least 64 KiB when it fits in half its original size. Only the saved
UTF-8 bytes are deducted from the charge.
Oversized events are still rejected using their original size. SQL batches
also use the original size, so compression cannot enlarge a transaction.
Only a permitted database attempt expands a batch, before payload hashing
and connection acquisition. The expanded bytes are released before retry
backoff. Uncompressible bursts can still exceed the queue budget and must
be reported as incomplete. Lease release is tied to terminal
drop rather than scheduler bookkeeping, so cancellation and closed-channel
paths return capacity as well.

Database attempts use a process-local limiter that can be shared by all workers
over one pool. A whole-attempt client deadline includes connection acquisition,
transaction work, and commit. If an exchange times out, the physical connection
is detached and closed rather than returned to the idle pool; acknowledged
commits remain terminal even if later cleanup fails. The limiter and deadline
do not establish cross-process fairness or database-cluster capacity.
Discarding a timed-out connection can restore logical pool capacity before
the server releases transaction locks. An ordinary shared batch can therefore
delay its peers until rollback. A call awaiting a Run receipt never shares
that transaction with another session.

Enqueue-to-terminal latency uses a fixed-size process-local histogram rather
than retaining per-event samples. A terminal outcome is commit, durable
admission rejection, or explicit shutdown abandonment; retryable attempts keep
their original enqueue timestamp. Shutdown seals the receiver before draining,
so deferred sends that never entered the channel remain pre-acceptance drops.
If the runtime deadline expires, it aborts and awaits the worker instead of
detaching a task that may still own pool resources. Delivery accounting belongs
to the shared admission lease: channel acceptance precedes dispatch, and a
known commit or rejection settles the lease before control returns to the
scheduler. Explicit shutdown failure or final-owner drop counts an accepted,
unsettled delivery as unresolved exactly once across retry clones. Residency
snapshots are not terminal evidence and never add to that count.

Request-classification observations use the existing `trace_span` envelope
with name `semantic_judgment` and a bounded typed JSON string in
`attrs["semantic_judgment.v1"]`. They do not create another usage or execution
ledger. Initial classification and clarification are separate semantic stages,
not a count of physical provider attempts. A classification that succeeds before
planning fails remains a successful classification, not a failed judgment.

The payload contains closed reasons, normalized answer values and provenance,
run/turn/round correlation and a preflight evaluation identity. It excludes raw
provider responses, prompts, tool output, parser error text and credentials.
Trace shape alone is not producer authentication; these facts cannot authorize
execution or settlement. Readers use authenticated owner/session storage scope,
bound bytes before decoding, and exclude conflicting observation or terminal
evaluation identities. Optional database reads use the existing
cancellation-safe connection boundary.

Known preparation failures are not-dispatched facts. Transport failure,
cancellation and timeout do not by themselves establish whether a request was
dispatched; delivery remains unresolved unless response receipt is known.
Classification results do not authorize execution or prove model adoption or
quality improvement. Success does not invent scores absent from the classifier's
result. Unsupported old semantic payloads are rejected rather than migrated.

Trace delivery remains lossy. Successful empty reads do not prove inactivity;
query truncation, display omission and potential upstream loss remain distinct.
Physical attempts and token totals continue to come from the inference ledger.

## Agent event field requirements

Agent event storage should support the following logical fields, whether physically normalized or stored with indexed metadata:

```text
event_id
user_id
session_id
run_id
parent_run_id
turn_id
turn_seq
round_index
tool_call_id
event_type
trace_kind
provider_id
capability
cause_event_id
parent_event_id
created_at
server_received_at
payload_hash
redaction_status
retention_class
metadata
```

`event_id` must be stable and collision-resistant. If the same event id arrives with different payload hash, ingestion must treat it as a collision, not idempotent success.

Durable capture distinguishes `Inserted`, `Replayed`, and `Collision` within the
owning database transaction. Only `Inserted` may apply event counters, parent
edges, terminal-session effects, configuration projections, or manifest artifact
references. An exact retry after a lost commit acknowledgement therefore does
not repeat those effects. Each database attempt uses a fresh write marker;
retries must not reuse a marker from an attempt whose commit outcome is unknown.

Diagnostic capture outcomes govern diagnostic projections and their counters,
edges and artifact references. They do not govern raw conversation durability.
Canonical admission and terminal settlement write original input, applied user
guidance and the final assistant answer directly through the raw transcript
owner. Run events, Context and actual effect receipts retain execution facts.
Tool detail is not copied into raw conversation history.

Raw identity collisions roll back canonical settlement before Context, terminal
status or usage can commit. Exact Run receipt resolution after a lost
acknowledgement also requires matching raw identities, stored content hashes and
Context commitments. Optional diagnostics may be absent or conflicting without
invalidating canonical evidence; replay cannot rebuild absent raw history.

Manifest identity and item identity are tenant-scoped: `(user_id, manifest_id)`
and `(user_id, manifest_id, item_order)`. The manifest digest covers its header
and the complete item set ordered by `item_order`. Every item lookup, join, and
delete must carry the owner. Unknown-reason diagnostics commit with the first
manifest capture and are not repeated by replay or collision.

Identity collisions emit structured diagnostics with owner, event identity and
hashes. The original event row supplies the persisted identity and payload
hash used to distinguish replays from collisions.

The v83 core schema requires capture hashes and attempt markers on event and
manifest writes. Deployments using an earlier table shape require a fresh-schema
cutover; startup rejects missing capture columns rather than assigning empty
hashes to old rows. Hashes include producer occurrence timestamps. Root
execution freezes the turn-start timestamp before its first durable write, then
freezes the terminal offset after execution. Delayed retries and
lost-acknowledgement resolution reuse both bounds, not a later event-buffer
start or the current clock. Content and lineage still undergo full hash
comparison. Configuration
version pushes are the exception: their envelope has a generated delivery time,
so that field is hashed as JSON null and the first stored delivery time is kept.

## Event ingestion unhappy paths

| Path | Required behavior |
| --- | --- |
| Invalid payload shape | Reject or quarantine without poisoning unrelated records. |
| Missing causal fields | Accept only if event type permits; otherwise degraded/quarantine. |
| Oversized metadata | Store summary/artifact ref or reject according to policy. |
| Redaction failure | Fail closed. |
| Duplicate same hash | Idempotent. |
| Duplicate different hash | Collision/poison. |
| Unknown event type | Store only if policy allows extension; otherwise quarantine. |
| Retention class missing | Apply safe default, not infinite retention. |

## Observation metrics

```text
agent_events_ingested_total
agent_events_rejected_total
agent_events_quarantined_total
agent_event_collision_total
trace_events_by_type_total
introspection_requests_total
reflection_requests_total
debug_bundle_created_total
debug_bundle_access_total
debug_bundle_expired_total
```

The retired process-local decision-explainer recorder had no production writer;
its empty `/telemetry decisions` view and counters are removed. The unwired generic context-assembly explanation projection is also retired.
Canonical memory/tool selection and exclusion facts, provider decisions,
durable journal evidence and Explain Analyze retain their existing owners. Retiring unused adaptive/drift
journal construction helpers does not remove decoding of durable event records.

Tool analytics count an observed start as a call. Only a known terminal success
or failure contributes to outcome counts and success rates; pending, unknown
and explicit non-execution (including rejected/skipped calls) are not failures.
Both global error rates and named success rates use only known outcomes; the
numeric rate remains `0.0` when no outcome is known. Duration averages use only
measured samples, including measured zero, and exclude missing durations. A turn's
binary tool brief is emitted only for a known outcome.

Audit model admissions use the scalar captured with immutable Run opening
frames in the same insertion, independently of the current model after Auto
routing. Admission alone is not a provider
request or model-specific token measurement. Cross-session model counts merge
Journal observations and admissions by owner, Session and model. Virtual opening
facts use Run creation time; terminal facts use the immutable C0 `terminal_at`,
written in the existing terminal transaction. Later event appends do not move
that time. Session list date filters continue to select Session creation time.
Root admissions include bound agents and exclude child Runs. Sparse Journal
turn counts retain their sequence high watermark. Mixed Session counts retain
the greater of the Journal high watermark and root admissions; missing identity
cannot establish an exact union of user turns, guidance and retries.

Tool totals merge already-materialized Journal terminals and canonical durable
calls using exact owner, Session, Run and producer call identity. Synthetic
Journal references remain usable for Reflection but carry provenance and cannot
establish a match. A known durable result wins a conflicting Journal result;
a pending or unknown durable result retains a known matching Journal terminal.
Explicit non-execution suppresses a matching Journal execution outcome.
Missing identities leave independent observations. Session membership is a set
union. Error counters remain event-fact counts, rather than deduplicated call
failures. Journal and Run error facts are additive: physical errors and
failed canonical receipts each own their error events; a failed control status
without an error event still affects turn health but invents no event count.
Receipt error projection validates C0 identity and allocation through the canonical
receipt owner, reading only its error frame without loading answers or cold bodies.
The error endpoint also includes stall/verdict anomalies and reports its bounded
returned length, rather than an uncapped global count. Aggregate receipt counts
assume receipts written by their canonical owner; selected corrupt receipts fail
strict list decoding. Independent Journal rows are grouped in SQL; only potentially shared
identities are streamed individually, and error text is fetched for winning
error IDs with the existing preview cap. Approval facts reconcile by owner, Session, Run, request and event kind;
unidentified or conflicting Journal facts remain independent. Tool Journal
partitions and physical tool events share one statement snapshot, so a concurrent
append cannot count one Journal fact twice. Overall observation reads are
sequential and may observe concurrent progress; they are not an atomic lifecycle
snapshot.

This does not add derived writes for embedded tool records in serialized CLI
outbox turns. The raw Journal remains intact; complete tool-level reporting for
that non-expanded input is not claimed by the materialized-terminal reader.

Execution uncertainty is copied from the executor-owned result metadata into the
existing nullable `executed` event field at the route boundary, including the
transport observation. Audit reads that explicit fact before a projected failure
boolean. Arbitrary JSON in tool output or error text is not lifecycle evidence.
Session-list tool counts use the same reducer, restricted to the selected page
of owner Sessions in a batch. Summary and stats omit error ranking and preview
reads. Named-tool responses hydrate only their returned winning error IDs.

Selected Journal turns enrich model and terminal facts from their canonical Run
in one owner-scoped batch with independent physical `run_error` facts. A Run
with multiple Journal roots supplies no Run-only facts to an arbitrary turn.
Run lifetime is a duration fallback only when no measured duration is available;
an explicit zero is a measurement. The latest physical error with a string
message wins over a failed Run's message, then the Journal message. This source
precedence does not infer temporal order between independent producers.

Creation-time Session pages select their owner-scoped page before aggregating
Journal, physical-event and Run facts. Count and numeric-page seeks use the
same Session filters without those aggregates; a model filter still examines
owned model candidates. Aggregate-dependent ordering and minimum-turn filters
retain aggregation before paging. The extra has-more row participates in page
metrics, while tool totals are loaded only for returned rows. No extra query,
cache or stored projection is introduced.

The opening owner captures its initially admitted model alongside the original
frames. Audit model queries read that scalar without parsing the cold opening
body; malformed cold bytes cannot poison another observation. Execution and
recovery continue to validate the complete immutable opening and its hash.

Root turn pages include serialized CLI outbox turns and ordinary Journal roots.
Only returned outbox envelopes are decoded with the existing hash/identity
verifier; their input/output and executed tool records feed the existing display
projection. The has-more sentinel never transfers its serialized body. Embedded
and observed calls reconcile by exact Run/call identity without replacing
unrelated embedded records. Session duration sorting, cursor values and display
all use the same observed span with millisecond precision, excluding Session
idle time outside its first and last observations.

The audit turn number is a display projection of the current owner/session root
set. Explicit sequences retain their values, including repeated logical turns;
unsequenced roots follow their maximum in creation order. List and detail share
this projection, including zero when recorded. It allocates no durable identity:
a later explicit sequence can renumber unsequenced roots. Timeline counts retain
the sparse watermark plus unsequenced observations, bounded below by root count.
List reads retain only previews and display metrics after envelope verification;
detail reads preserve a verified full response over observed previews. Pagination
sentinels decode no unused content, metadata or token fields.

Turn body hydration uses one additional read-only batch for each nonempty page
or detail selection: scalar numbering/keys first, then an owner/session-scoped
primary-key `IN` query for at most 100 selected IDs (one for detail). This avoids
body-join plans that materialize off-page content. Selected rows, not physical
block I/O or the size of a selected envelope, are bounded. A concurrent deletion
may shorten the returned page; its cursor advances through the selected keys.
Ordinary metadata tool calls are decoded once into the typed display projection;
verified outbox turns take their tool records only from the validated envelope.
