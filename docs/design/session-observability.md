# Session observability

> Status: target design contract.
> Last updated: 2026-12-15.

Session observability defines how users, agents, and support tooling understand what is happening in a session without reading raw logs.

## Ownership

This document owns:

- user-visible session/run/task status;
- stream event projection semantics;
- stuck/degraded/blocked explanations;
- observability views for resume, cancel, and reconnect;
- support-grade status summaries.

It does not own raw trace schema, which belongs to [observation-plane.md](observation-plane.md).

## Principle

```text
A session should be explainable from durable projections and structured facts.
```

## Reading tool observations

The first selection report describes the tools offered on the initial
request. The context assembly trace follows the latest observed provider
request. It records visible tools and the runtime's deferred count, keeping
the CLI's manifest preparation time and budget omissions. A reported zero
is distinct from an absent count.

For an ordinary previous run, use a consistent terminal tool ledger for
aggregate outcomes. Its unresolved count measures calls still missing a
terminal result. A failed command with a confirmed result counts as failed
and resolved. The bounded event window reports the number of individual
`tool_call_end` events observed and retained. Without such events it omits
per-event failure counts. Historical tool requests and approval requests
carry identities without their input payloads. Neither proves execution.

The run owner also retains up to four recent failed, rejected or uncertain
tool observations in `run_finished.tool_failure_samples`. These can include
attempts that later recovered. They carry a tool name, round and available
typed failure facts, including a confirmed Bash exit code when available.
They omit arguments, output and free-form errors. Missing samples leave the
cause unknown. Use the ledger for totals.

Background shell notifications report recorded start and finish times in
Unix milliseconds when available. Delivery can lag completion. Use the task
ID to correlate evidence across runs. Arrival order alone establishes
neither task ownership nor whether a process was still running.

## Stream closure and execution outcome

Only the run owner publishes a settled run outcome. A root-scoped
`run_error` is diagnostic evidence while the lifecycle owner settles the
run; it must not release a Work controller or overwrite a later owner outcome.
When an inference response was observed, its terminal error can carry bounded
`provider_http_status`, `provider_request_id`, and `stream_failure_reason`
facts through live delivery, durable replay, the shared CLI stream consumer,
and the ordinary previous-run durable event projection. A settlement failure
keeps these bounded facts alongside its own failure classification.
These facts describe the observed response, not its cause; an HTTP 200 does not
prove a streaming response completed. Arbitrary provider messages and response
bodies are not part of this diagnostic contract.

A verified provider policy decision carries the same reason into the
interruption record and CLI journal. Review the request or contact the
provider before retrying. The recovery block separately explains why
automatic replay stopped. An unknown provider event retains generic
guidance without inferring a policy decision from free text.

If the event channel closes, or the owner's terminal publication grace expires,
the SSE adapter emits an existing error frame with code
`stream_observation_interrupted`, kind `stream_transport` and
`retryable: false`, followed by exactly one `[DONE]`. This closes observation;
it does not manufacture a failed/cancelled run, confirm side effects, or authorize
re-execution. Clients retain the admitted run/request identity and earlier
classified cause. Explicit descendant diagnostics cannot settle the root stream.
Observation loss closes queued tool admission while already-started work remains
under its existing owner and deadline. Actual owner/user cancellation still applies.
A live completed or paused owner terminal still requires its authoritative
`turn_complete` projection.

A durable indexed owner receipt replays the already-journaled answer without
inventing a live completion frame. Both finite replay/error responses and live
streams close with the existing SSE [DONE] marker. The transport observes that
framing marker and releases the HTTP reader at that boundary; it does not
classify root or child execution outcomes. A read error discards any incomplete
frame; it cannot manufacture a completion from trailing bytes. Web sends its
supplemental artifacts before its one downstream completion marker. A failed
post-turn artifact refresh emits a warning; it cannot replace the confirmed
outcome or remove a paused run's resume binding. Accounting prefixes expanded from a
durable terminal have no cursor; only the final owner receipt advances it.
Interruption and a waiting event with execution_live false remain provisional,
so a connection loss before the final projection keeps that root attachable.

An incomplete execution can include a bounded public `reason` alongside its
existing interruption kind. The owner supplies this reason from the observed
runtime boundary; public messages and resume guidance use it without exposing
raw provider or runtime diagnostics. A missing remote execution summary leaves
its model-round count unknown rather than reporting zero, including in local
interruption records and resume guidance. A forbidden Server response preserves
the denial without inferring that credentials are invalid.

Work continuation decoders validate Work control envelopes and reject structural
session identity. The canonical server projector owns the runtime publication
catalog; public runtime observations pass through without a duplicate client
catalog. SDK Work callbacks have an open event union: existing unguarded
switches on event.type may require migration. Use isWorkTurnEventType for each
handled known payload; unmodeled fields remain unknown.
Unknown facts do not authorize actions or settle requests. An inconclusive HTTP
or protocol failure retains the pending request ID for explicit same-turn recovery.
A rejected recovery attempt cannot establish the original request's outcome.
POST timeouts remain unconfirmed without automatic replay; transient GET408/429
responses use the existing cancellable retry budget.

One-shot CLI JSON reports `cache.hit` as true for an observed cache read,
false for a supported zero with complete coverage, and null when unknown.
The harness accepts an explicit null with zero observed reads, including a
completed retry after an unmetered attempt. A missing hit field or a hit
that contradicts the observed count still invalidates the terminal.

When the provider gives inclusive input without a full billing split, both
the qualified receipt and `LlmRoundCompleted` keep it in `measured_input_tokens`.
This total already includes cache reads. The CLI uses the measurement for
`prompt_tokens` and the turn cache percentage. Numeric lane counters are
observed subtotals. Missing counts remain unknown for billing. A gap on any
physical attempt prevents reporting an exact aggregate for that measure.
Session totals from raw lanes are lower bounds.

Live `introspect` session, recent, overview and trace views may include
`prior_retained_run_id`. The hint requires an earlier admitted opening and a
matching model response from the current session in the recent transcript.
It is absent for children and when the evidence is gone. It only locates a
record. The exact server lookup still checks ownership and returns the
execution evidence. No history lookup runs on the ordinary prompt path.

A cache miss with no established cause produces a single cache diagnostic
with the reported token counts. Cache creation alone cannot establish a
prompt change or an inaccurate input estimate. The trace retains the actual
usage and context estimates for comparison.

## Status model

A session status projection should include:

```text
session_id
active_run_id
run_status
stage
current_turn
active_task_summary
provider_status
sync_status
last_progress_at
waiting_for
blocked_reason
resumability
terminal_outcome
```

## Progress semantics

Progress should be derived from durable events:

- model round started/completed;
- tool call started/completed/failed;
- provider decision;
- retry decision;
- cache decision;
- sync status;
- task transition;
- checkpoint saved;
- stream cursor advanced.

The explicit CLI `journal digest` reads the complete authorized profile and
attached account journals. The digest and session audit include manual
`compact` and automatic `pipeline_compaction_audit` events in `compact_count`.
Pressure notices and mirrored step traces do not represent additional
compactions. The digest shows the strategy, affected items and tokens freed
when recorded. Its summary keeps separate bounded recent samples
of tool failures, including child rounds, and conflicting terminal errors.
The digest matches callbacks, rounds and terminal records by invocation,
producer, outcome and full reason before taking the most recent four errors.
Tool samples include names and explicit execution dispositions when known.
Samples retain exact, bounded producer scope when available; inconsistent or
oversized scope is marked as omitted. Omission counts identify truncation.
Reason snippets can contain tool output, so digest exports need the same care
as their source journals. The full focus retains the detailed events.
Terminal usage is decoded by the same accounting
validation as event ingestion; contradictory witnesses cannot certify totals.
Terminal turn usage is the qualified accounting source. Round journals and
step events preserve each measured token count, including zero, and omit
unknown counts. Run feedback publishes a total only when all four token
counts are known. A partial report cannot establish a cache hit rate.
Digest, diff,
and tree's root self totals share the same root `Turn`/`TurnError` accounting;
neither round replays nor child completions add to those buckets. Delegation
completion does not carry qualified usage or execution totals, so tree reports
the root subtotal and marks inclusive child coverage incomplete. An explicit
root terminal zero is authoritative for the root; it does not establish child
usage or executions. Missing
scalars contribute no known executions. Digest's outcome counts may also include
rejected or reused requests, so they need not equal tree's execution count.
The digest counts model proposals and the subset superseded before admission
once per observed round, even if the run ends without a terminal. Conflicting
finish reasons cannot establish supersession. Only execution evidence counts
toward executed calls. When a terminal only has Edge details, it can recover missing Server
calls from the same turn and run if unique invocation identities, local records
and every ledger bucket agree. A conflicting round blocks reconstruction of
that turn and run only. Both digest views resolve a child error's producer
from the same invocation before sampling. Explicitly conflicting producers
remain separate. A safety guard count requires a typed policy denial and
a matching middleware audit for that run, invocation and tool.
For a root error terminal, digest also shows unresolved tool calls observed in
rounds for the same turn and run. A settled receipt in either carrier can resolve
the other carrier's unknown outcome for the same canonical invocation. When
run IDs are absent, a single tool-bearing legacy round can supply anonymous
observations for the turn's sole, empty root error terminal. Competing attempts
or conflicting producer IDs prevent that association. The digest reports such
observations separately from the terminal's execution count.

Diff's `prompt` and `completion` are fresh input and output; its `total`
also includes cache reads and writes and is complete only when all four
buckets are known. Known terminal totals do not
reconstruct missing usage or upgrade a historical last-round snapshot into
a complete attempt total. The JSON
`usage_coverage` and round-conflict fields identify unknown buckets and
excluded contradictions. Root-plus-child observed totals mix sources and are
never a bill or proof of complete session cost. No journal cursor grants
access to another owner's file. The explicit CLI `debug` inspector uses the same
attached profile/account source authorization. Each source retains its own turns,
checkpoints, correction timeline and exported owner identity; ingestion metadata
does not select a storage partition. Debug retains the CLI authentication check
but does not discover skill catalogs or connect MCP providers.

Journal tree and diff label incomplete token and tool counts as unknown or
partial; diff emits no numeric delta for an incomplete bucket. Digest records
observed ring-buffer loss and interrupted flushes per authorized source before
filtering supplemental events. A missing loss marker does not prove complete
coverage. Interruption records include the run and producing layer when known;
older unscoped records remain unattributed.

Long turns retain a bounded window of early and recent diagnostics. Events in
the middle may be omitted; the first retained event after the gap records the
number omitted. The first and latest retained traces also mark
`turn_events_omitted` so remote observers can report known incomplete coverage
without extra trace writes or queries, even if later traces are shed under
pressure. This count includes all turn event types, not just trace spans.
The window is flushed at the existing terminal boundary; an unexpected process
exit can lose diagnostics that have not yet been flushed.
Compaction-cascade alerts describe the onset of sustained pressure; repeated
feedback within the same cascade does not emit the same alert every round.
Compactions recorded during feedback are evaluated with that feedback snapshot.
Round TTFT measures the first text or reasoning update on the same cumulative
provider clock as round duration. A completed non-streamed text response uses
the provider completion time. Request preparation, local tool work and waits
between provider attempts remain separate. The text journal digest shows
observed child input by cache bucket, output tokens and cumulative model time.
Parallel child durations can overlap and cannot be added to parent wall time.

Delegation-group events are not sub-runs. Child model-round token observations
are reported separately from qualified terminal totals; neither they nor
model-returned tool requests establish billing or tool execution. Digest tool
totals carry their own coverage, and an unavailable supplemental journal is
reported without discarding valid local evidence. Replayed terminal records,
including copies differing only in flush-loss annotations, are counted once.
Contradictory terminals are excluded from aggregate accounting; their errors and
identifiable tool facts remain available as partial observations. Conflicting
rounds retain an agreed request count only when their producer scopes agree;
disagreeing request counts remain available as conflicting observations, not
executions. A scalar execution count does not establish success, failure, or
cache outcomes.
Raw terminal reports can overlap or contradict their outcome summaries; they
are shown as reports, not as confirmed execution totals.
Digest reports the validated ledger's failed-execution bucket separately from
semantic failures observed in retained tool records. They can describe the
same calls and must not be added together; a ledger-only failure remains visible
even when individual results are unavailable. Child callback observations
retain their producer scope across authorized journal joins. They do not imply
a parent or make inclusive usage complete.
Incomplete outcome totals report retained producer facts, not inferred
success or failure from tool output. Truncation, redaction or missing output
does not erase a typed outcome; explicit execution uncertainty remains unknown.
Executed calls exclude rejected, deferred, reused and suppressed requests.
Tool calls per round and average rounds require complete counts for the same
root attempts; an unavailable count remains unknown. Tree
output uses `astra-journal-tree-v2`, with unresolved parents shown separately.
Child round observations are attributed only when their asserted parent and
agent agree with an unambiguous started run; missing optional scope does not
by itself contradict a match. Digest groups child rounds by their recorded
scope so conflicting producers are not silently combined.

`journal digest` counts retained model rounds separately for the root and
children, even in summary mode. The text view shows their sum as observed
work. These counts reuse the same deduplicated observations as the tool
request totals. A partial journal can undercount work. Tool proposals do
not establish execution and parallel child durations can overlap.

The digest reports `observed_child_tool_failures` from retained child
rounds separately from root failures. It counts each known invocation once
and excludes duplicate callback reports. Missing rounds can undercount
failures. An error sample or an omission marker is not a failure count.

An internal child reports completed loop iterations in its termination
receipt when available. A replaced producer cannot contribute its count
to a different committed run generation or event position. Retries within
an iteration can produce multiple model observations. Do not derive the
iteration count from model requests or tool calls.

`journal diff` reports known executed tool calls from terminal `tool_count` or
a consistent outcome summary, with unowned per-call execution evidence retained
separately. Its ordered tool
sequence includes executed records only; rejected, reused, suppressed and
deferred records are not executions. Aggregate-only turns and unresolved
executed observations without sufficient identity make the sequence incomplete.
Runtime failures preserve the available producer run scope. Reconciliation
requires explicit matching run and turn namespaces; call deduplication also
uses the producer-frozen canonical invocation identity (owner, session, run,
turn chain and invocation ID). A terminal summary does not relabel its embedded
records. Different chains within one run remain distinct; round numbers do not
identify invocations. Missing or malformed optional identity preserves the
observation without proving replay. A reused turn number, a sole surviving
call-ID witness or an identical unscoped payload does not establish ownership.
Unscoped rounds and errors remain separate observations, as do contradictory
execution facts. Incomplete totals use the strongest independently supported
lower bound from noncontradictory terminal reports or distinct invocation
identities; overlapping observations are not added as if they were independent.
Unidentified executed terminal detail
cannot establish that an external observation is additional coverage; matching
the aggregate numerically does not resolve that possible overlap.
When canonical invocation identity establishes duplicate observations, round-internal call
order takes precedence over a standalone error's persistence position.
An executed canonical invocation shared by separately counted terminal buckets,
or by an orphan observation and a terminal bucket, prevents completeness.
Terminal counts and retained observations remain available without adding
potentially overlapping evidence as distinct executions.
Invocation identity alone does not supply a missing canonical position. When
relocation crosses terminal detail without a comparable position and reverses
terminal-relative order, ordering is incomplete even if all identities are known.
Order between independent concurrent producers remains the journal projection; it is
not a reconstructed physical execution timeline.

Legacy `llm_round` records without `session_id` can inherit a file's session
only when that same authorized source contains an explicit matching session ID
in the inspected records.
Every explicit event ID and conversation cursor must still match the requested
session. A primary file cannot bind an unattributed supplemental source; missing
IDs on other event types and unanchored round-only fragments remain invalid.

## Stuck detection

A run may appear stuck because of:

- model TTFB;
- provider offline;
- tool timeout;
- permission wait;
- plan-mode block;
- sync degraded;
- owner lease issue;
- stream disconnect;
- task waiting for child run.

The projection should expose the specific reason and next action.

Repeated tool requests can be normal monitoring or verification, including
when their results change. The existing repetition observation remains
advisory evidence, subject to the model's configured delivery policy. The
threshold observation itself does not produce a user warning or pause the run.
Automatic policy feedback presents bounded heuristic observations and their
limits, rather than instructing the model to stop searching or synthesize.
If that auxiliary observation cannot be continued, the runtime discards its
stale state, records the reason in trace, and exposes an unavailable observation
through the existing advisory and introspection channels. Tool, permission,
verification, and run outcome authority remain with their respective owners.
Tool activity continues on its existing progress path.
Loop observation counts are not bridge failures: an introspection snapshot
must not present them as a bridge circuit breaker. Bridge diagnostics are
omitted when no authoritative bridge snapshot is available. The current loop
guard state remains available in the stall snapshot, including as evidence for
distinguishing a changed state from an unchanged introspection result.

The CLI/TUI publishes an interruption as a separate lifecycle warning even
when the model emitted no answer text. A notice-only fallback stored in the
final result is not evidence that a text delta was displayed. Completed tool
output and any partial model text remain visible; the warning does not become
a model-authored answer or change the canonical paused/recovery state.

A safe provider recovery publishes its scheduled attempt before waiting again,
without inventing task progress or adding an assistant-authored history message.
On Responses disconnects, diagnostics retain a bounded transport reason and
the provider request ID when available. For a confirmed failed root stream the
CLI explains that the run stopped and keeps the diagnostic below the next
action. Run totals require a complete ledger. When only local receipts exist,
the CLI labels the observed outcomes and makes no claim that every call has
settled. Without a confirmed terminal the client treats the run as potentially
active.
When recovery is exhausted, live and replayed interruption projections carry the
same provider cause, factual completed-call/checkpoint counts and explicit next
action. A zero-tool recovery does not erase preceding tool evidence. Selecting a
different model still requires ordinary authorization and admission.

Each `LlmRoundStarted` retains the exact durable invocation identity and logical
attempt index. It is closed by `LlmRoundCompleted` or typed `LlmRoundFailed`,
including pre-dispatch rejection, streaming interruption and cancellation. A
known completed provider response stays completed if its durable receipt later
fails; that separate settlement failure does not authorize its output. Failure
traces retain safe kind/stage, actual dispatch facts, latency and qualified usage
when available. Terminal trace usage is qualified from that invocation's canonical
attempt facts before emission, including pending receipt settlement. Earlier
logical continuations contribute to turn totals, not this invocation's trace.
Missing usage stays unknown. They do not store raw provider
errors, prompts or reasoning. Capture readers recognize failure events in both
raw and persisted artifact envelopes. Normal `StepIncomplete` on a tool-round
yield is not a failed task; final run errors close the actual current step.

## Stream events

Stream events are transport projections of durable or near-durable facts. They should carry enough information to repair UI state after reconnect.

Model output and reasoning carry `model_item_id`, the identity of their physical
model message, separately from run, request, and transcript receipt identities.
Live buffering, deferred delivery, durable projection, and replay preserve that
identity. It is observation metadata, not provider-facing prompt content.

A durable assistant item retires only live fragments with the same model item
identity and a represented part: output does not retire unpersisted reasoning.
Equal text from different model items remains distinct. Missing identity is not
permission to reconcile by text, completion status, or the latest commit cursor.
This reconciliation uses the existing transcript page; it requires no extra
database lookup. Parent and child views apply the same identity contract.

Tool terminal projections preserve execution facts independently of display
previews. `executed` describes this call: `false` means no execution, `true`
means execution occurred, and explicit `null` means execution cannot be
confirmed. An absent field supplies no execution fact. A `reused` disposition
can carry a receipt from an earlier execution without executing this call
again. Live delivery, replay, and size-bounded projections preserve these
distinctions. A shortened preview is not an authoritative receipt; control
identities remain exact or are explicitly omitted, never shortened into a
different identity.

Pure single-edit argument validation and invocation normalization author their
own no-execution fact before target binding or content reads. Invalid, mixed
single/batch, and identical replacements retain the original error/recovery
evidence, with `execution_started=false`, `execution_fact=not_executed` and
`disposition=rejected` through CLI and server execution, durable terminal
replay, and canonical callback journal recording. Such rejection does not
replenish provider recovery. A missing target, failed content match, unchanged workspace or
`ToolInvalidArgs` kind alone cannot establish that execution never began;
later failures retain their source-owned facts.

Cancellation retains its typed cause and the execution owner's facts. An
undispatched call is rejected with `execution_fact=not_executed`. A local
search that returns after cancellation retains its captured output and reports
that execution started. A lost terminal after dispatch retains uncertainty
about execution. The Edge delivery path derives possible side effects from the
tool contract, so a read-only tool can have an unknown outcome without possible
state changes. Replaying an unresolved invocation reuses its recorded tool
contract. Argument-dependent built-in effects remain conservative when only an
argument hash is available. The CLI digest includes attempts with a known
cancellation in its failure details, including those whose execution outcome
remains unknown. Undispatched and unknown executions stay outside ledger
execution failure counts.

CLI and headless tool batches use a cancellation-aware wait for shared
execution capacity. Headless admission uses the earlier of the step and run
cutoffs. An expired or cancelled admission settles without dispatch, even
when a permit was acquired before the cutoff. The transport handoff rechecks
admission. Known invocation receipts and terminal Edge callbacks do not wait
for execution capacity. Receipt lookups have their own concurrency limit.
After concurrent admission stops, receipt queueing, hot lookup, and
archive recovery share one short receipt budget. A read
that cannot establish the outcome preserves the cancellation or deadline cause
and leaves execution unknown. When cancellation interrupts a remote wait,
the existing dispatch settlement and any exact receipt read share one short
budget. Unconfirmed receipt persistence does not erase proof of non-delivery.

A tool's concurrent batch identity comes from the scheduler that dispatched
it. Multiple calls in one model round can span several independent batches or
serial boundaries. A concurrent batch identifies scheduling and does not
measure time overlap. Headless records the handoff to the admitted transport.
A missing terminal receipt preserves known batch
membership. Callback records without a scheduling observation leave
the batch fields unset. The digest reports `parallel: null` when it has no
scheduling evidence.

A step starts before plan preparation. Only distinct `LlmRoundStarted` events
count as model requests. The recorder carries this count across handoffs.
One loop iteration can make zero requests or several attempts.
`ToolCallStarted` opens a lifecycle slot. On actual
transport handoff the runtime measures dispatch and records
`dispatch_started_at_ms` with the terminal event. Pre-dispatch delay includes
preparation and scheduling. A replay or admission rejection has no new
dispatch. If a route fails before handoff, Explain closes the admission
with the failure reason and leaves tool execution time unset.
For fresh Edge requests, the start and terminal events carry the same
server dispatch time keyed by call ID. Event creation times can be much
later because the server records the pair when processing a receipt.
Use the authenticated receipt's elapsed time for Edge execution duration.
It does not establish when the client started on the server clock.
Summed tool durations may overlap, so neither subtracting them from elapsed
time nor comparing them with it establishes the dominant phase. Missing or
unknown execution durations remain unknown.

When the server delivers Edge calls, the existing `tool_execution` span
includes four elapsed totals in milliseconds. `edge_request_commit_ms`
measures guarded request commits, `edge_dispatch_admission_ms` measures
durable dispatch claims, and `edge_projection_ms` measures publication.
`edge_receipt_drain_ms` covers collecting receipts, including replay waits.
Concurrent waits share one interval. These totals cover selected server
operations and do not attribute time to individual SQL queries or clients.
A zero can mean no work or less than one millisecond. An absent breakdown
means no measurement.

For validated tool-result callbacks, `target_lookup_ms` measures the
server lookup even when it fails. After a successful lookup the log
includes the run and callback IDs, `tool_status`, `client_reported_ms`
and the client's `execution_fact` when supplied. A preflight refusal can
still have a client duration. Use the execution fact to distinguish it
from work that started.

`dispatch_delivery_ms` measures the durable delivery attempt, including
failure and late delivery. An exact replay resolved locally has no such
measurement. Success records the delivery route. A failure records the
HTTP status and any structured error code. Callback processing can overlap
the receipt wait. Do not add these times to the phase total.

The turn journal keeps the opening input and applied guidance separately.
History, timeline and digest order guidance by event index and deduplicate
by intent ID. The timeline shows each input. A bounded preview shows the
input count and latest instruction when guidance was applied.

Malformed non-critical stream events should be isolated when possible. Identity or cursor corruption should fail closed with structured error and should not corrupt durable run state.

Execution inspection reports persisted run totals. Those aggregates can lag
while a run is active and are not a live count of completed tool calls. Error
guidance describes the failure category; the run's recovery state determines
whether a retry is actually in progress.

Edge callback HTTP failures are reported independently of tool execution and
durable run state. A generic HTTP rejection, including a proxy/WAF HTML block
page, is not evidence of a lifecycle contract violation. HTTP 409 alone, JSON
shape, and English detail text do not establish an invariant failure. The
Server projects typed outcomes into stable `error_code` values:
`edge_callback_payload_conflict` identifies divergent immutable callback
payloads and retains contract classification; `run_interaction_authority_lost`
and `run_interaction_superseded` identify recorded interactions that did not
resume execution and remain ordinary HTTP conflicts (`InvalidRequest`). Unknown
or uncoded 409 responses also remain ordinary conflicts. Neither recorded
outcome authorizes local execution; only the existing approval acknowledgement
gate can do that. CLI diagnostics retain the HTTP
status and available request ID, omit HTML/markup pages, and bound other response
previews. Live stderr, returned callback errors, and final detach messages use
the same API error formatter. Detachment is distinct from confirmed Server run
cancellation; existing surface-specific settlement and recovery remain
authoritative. An ambiguous acknowledgement must not be treated as proof of
rejection or used to justify re-executing a completed tool.

## Session capture downloads

For a session with exchange capture enabled, `astra session capture download`
saves the JSON content of the authenticated latest artifact in one request.
The CLI checks the session, kind, artifact ID and payload availability before
writing a private file. Missing or expired content leaves the destination
untouched. `astra session capture latest` shows the enclosing record.
These captures can contain sensitive prompts and tool output.

## Request context and failed-turn usage

Context occupancy uses the latest provider request's measured input when
available, including a reported zero. Otherwise it uses the Server's final
wire budget estimate or, before that is available, the CLI admission estimate.
The latest prepared Server budget and any measured input for that request
travel on the root terminal receipt, which is used for live completion and
replay. At turn settlement the TUI reconciles from that evidence even if
progress was sampled out on the Server or client. An admission estimate
from a failed fetch cannot replace stronger evidence shown live. An older
trace can only fill an empty footer.
Compaction invalidates the previous sample for estimating pressure on the
rewritten history. The sample and its request-specific limit survive a
same-version execution handoff and remain reportable until a replacement wire
budget is prepared. If the restored run is cancelled or times out while waiting
for execution capacity, its terminal event retains that request context and
qualified usage for replay. The same owner-fenced transaction advances the run
summary counters. Provider input received before interruption can still measure
that request when the attempt observer qualifies the sample.
The history and other admission estimates remain diagnostic components and
need not add up to the measured or Server-estimated total. A failed CLI turn
records qualified usage through the same token fields as a completed turn.
Unreported lanes stay unknown. The local runtime checkpoint marker describes
CLI state and does not establish Server resume authority.

## Tool results and runtime guidance

Tool result documents and runtime-authored guidance are distinct evidence.
Recovery, quality, duplicate-observation, and pre-tool context annotations must
not be appended to `ToolCallRecord.result_full`: doing so can turn complete JSON
into an invalid document and break typed consumers or artifact recovery.

The journal retains `runtime_advisories` beside the result. Canonical tool
messages retain the same per-call guidance in `_astra_tool_result_advisories`,
including across continuation and compression. Executor-provided metadata cannot
author this reserved runtime field. Guidance is rendered only on disposable
provider/display projections; projection consumes the internal marker exactly
once and canonical-suffix checks use the same projection. Model-facing content
may contain explanatory prose; the canonical result document remains unchanged.
This adds no volatile singleton, global cache prefix, or separate replay state.

Oversized guidance uses the same immutable artifact store and bounded
`introspect(artifact, offset, max_bytes)` recovery as oversized output. Artifact
identity includes the document kind: ordinary result and runtime guidance for
the same run/call cannot overwrite one another. Ordinary result handles and
paths are unchanged. Only result-kind descriptors can authorize `result_full`
or result compaction. The journal retains `runtime_advisory_artifact` beside
the bounded guidance preview; full guidance remains in that verified artifact,
not in every future prompt or journal row.

## On-demand child tool activity

Ctrl+G reads tool activity from existing `agent_run_events` through
`GET /sessions/{session_id}/runs/{run_id}/activity`. It displays this section
separately from canonical conversation items; C1 `item_seq` and C3 `event_idx`
are independent cursor domains and do not establish a shared chronological order.
`A` loads older activity; `R` refreshes the conversation and latest activity.

For an open child conversation, the live view renders a bounded tail while
keeping the full received item available to search and export. Expanding an
item shows its sanitized Markdown source; inline and separate reasoning can
be inspected explicitly, while the ordinary preview stays collapsed. When new
output arrives during expanded reading, the displayed snapshot stays stable
and indicates that newer output is available; `End` returns to the live tail.
Search and export use the latest received content. Missing live events remain
gaps rather than being inferred from the preview, and durable history replaces
matching live items by their model identity.

Large recorded tool outputs use bounded previews; expanding one activity collapses
the previously expanded activity. Search and export retain the full available text.
Live tools keep their logical identity when a deferred carrier resolves. Delegation
shows a compact control receipt, including safe failure details, instead of the
child prompt or result. A recorded pair alone does not retire that live receipt.
An unpaired recorded call is a request with its result not loaded; only matching
live evidence can mark it running. Covered live requests retained to supplement a
result-only page are best effort and bounded to 128 entries and 512 KiB per open
view. Eviction may discard a request that was never recorded; older history is
not guaranteed to contain it. Uncovered live results and diagnostics remain
separate evidence and are not included in this fallback budget.

The authorized child's immutable root is the C3 source. The API checks both
Run scopes and pages the root stream, selecting only tool presentation events
whose embedded Run identity exactly matches the child. The page's
`source_run_id` identifies the index domain. This is always partial coverage:
the optional live sink may drop events, and its gap notification is live-only.
An empty page does not prove that no tool ran; a reported completion is not an
invocation-ledger proof.

The owner/session/run index serves a contiguous descending slice of at most
65 raw rows, including non-tool facts. The first 64 scanned rows determine the
next exclusive `before_event_idx`, even when filtering yields no tool events.
Rows are displayed in ascending index order. Each payload is bounded to 32 KiB;
oversized or malformed tool facts remain explicit unavailable entries. Gaps and
compaction observations remain visible. Missing result status is unknown, never
an inferred success. Existing immutable `(user_id, run_id, event_idx)` identifies
a fact; `event_id` alone is not a uniqueness guarantee.

Opening or paging this section adds a bounded indexed read, with no trace copies,
new tables, execution-time writes or recurring whole-tree poll. Authentication
and owned-session checks retain their existing boundaries. Partial and cancelled
runs remain inspectable from the same facts; this projection cannot authorize
replaying their operations.

## Resume and reconnect

On reconnect, the client should rebuild from:

- latest run status;
- transcript cursor;
- task projection;
- provider status;
- sync status;
- recent trace summary;
- artifact manifest.

Browser disconnect is not cancellation.
An SSE or WebSocket send failure, malformed observation payload, or exhausted
observer read retry closes that attachment without changing durable run status.
Only an explicit authorized cancel request may cancel the run; the client can
reattach using its durable event cursor.
An internal CLI stream failure does not cancel the Server run. The local
session execution lease covers local tool execution and canonical partial
commit; after those finish, it is released with the request. A still-active
remote run remains protected by Server session-slot admission. An unconfirmed
local execution or failed owner cleanup is not treated as a clean stream
failure and retains its local exclusion until its own authority settles.

At the start of interactive recovery, the CLI explains that it reattaches
in read-only mode. A new local tool call requires a follow-up message.
Historical tool requests never trigger a stop instruction or a second
execution. Replayed interaction requests prompt a check of the Run's
current wait. Child prompts may be absent from the root journal.
After the first verified attachment, the CLI follows confirmed Session tree
reads across reconnects and backoff. Ready root frames take priority over
status checks, so a historical prompt cannot hold up a buffered answer.
For each observed interaction the CLI compares the Run GET's event count
minus one with the Session tree's journal watermark. A Run's own status
that needs no input supersedes waits through that index, even if the
stream missed the resume. An inherited pause only masks the child's
status and cannot retire its approval. Later and sibling waits remain visible.
A confirmed terminal root ends interaction checks, including pending child
reads, even in a truncated tree. The CLI continues reading the original
stream for the reply and terminal receipt.
A `run_resumed` event retires earlier checks for that Run. For child events
without an index, tree reads that started before the resume are ignored
for that child.
The CLI coalesces pending hints by Run within the Session tree limit and
checks up to two Runs concurrently. Inconclusive reads, overflow and stream
gaps use the existing Session observer's coalesced refresh.

Confirmed Run totals replace provisional counts on success and failure.
The footer uses executed calls from a complete tool receipt when available
and otherwise retains the count observed live.
When a matching Explain Analyze publication confirms a complete replay,
the turn footer derives primary and auxiliary usage from the replayed facts.
The CLI preserves the completed reply, validated tool outcomes and applied
guidance in the local transcript and journal even if continuation fails.
Only a matching Server revision can advance the active conversation, with
the Server's messages and cursor including any compaction.

When the Server definitively rejects a new TUI message because a Run or a
transient writer still owns the Session, the TUI holds that unadmitted message in
memory and signals its existing Session observer to refresh. This coalesced wake
uses the observer's normal rate limit and backoff; it may trigger an additional
read but adds no separate polling path. The Run tree includes a derived
`run_execution_active` hint from the same rows: a live executor lease and a
durable active child still count even when the displayed status is terminal.
While a message is waiting, a visible active Run triggers a coalesced refresh
at the normal active-Run interval; without a queued message the existing
observation cadence is unchanged. An incomplete tree cannot prove the absence
of an unseen Run. The hint does not cover writers or reservations, and the
Server still decides admission. A queued input subscribes to confirmed releases
through the existing scoped observation stream, including when the release races
the busy response. Other observers do not receive these notices. Admission
notices and capacity hints use separate bounded buffers for local and peer
delivery: a lost admission invalidates observation, while a lost capacity hint
falls back to the existing safety read. There is no ordering guarantee between
the two types, and a hint cannot grant admission. The first two busy rejections
can request a coalesced refresh. If a notification is lost, a
lease expires, or the stream is unavailable, later retries use existing safety
reads and may wait for the normal 15- or 60-second observation cadence. Each
retry repeats the existing admission SQL. The release itself adds no SQL, while
establishing the observation stream and reauthorizing a delivered notice use
the existing authentication and session-resolution paths. The input remains
queued until admission, cancellation, or a non-retryable failure. Stopping the
wait returns it to the composer. A 401 refreshes only the owner bound to the
rejected bearer. Proven temporary credential and Run-tree failures keep the
message queued. Native credential rotation uses its existing durable intent.
Messages queued during an active turn retain that turn's login and Session
through handoff. If either changes, unsent input is kept for review instead of
being automatically sent under the replacement authority. A confirmed token
rotation for the same login continues normally.
Legacy credentials record the same uncertainty in their existing credential
file and coordinate refresh across updated processes that share that file. A
stalled legacy refresh has a bounded HTTP deadline. If its outcome cannot be
established, it is not replayed and the user must sign in again. Independently
copied credentials on another machine are outside this local fence. This path
neither cancels the earlier Run nor
replays its message or tools. The snapshot is a retry hint, not proof that
execution or external effects have settled. A lost executor stream is not
reattached by this mechanism. For restored Sessions, a rejected stale cursor
uses the existing continuation refresh before retry; that cold path reads the
canonical history from the Server.

When a credential file is temporarily locked before a TUI turn starts, the
already-bound login is retained while its credential is checked without
blocking the terminal. The pending input remains in memory and retries after
the lock becomes available; the user can continue typing or stop the wait. A
stopped wait restores the unsent input. A replacement login is not adopted by
that pending turn, even when it belongs to the same account. Before refresh
dispatch, cancelling a credential read does not leave a worker waiting on the
file lock. An already dispatched refresh retains its settlement owner. The
same wait covers a sign-in connection failure that proves the refresh request
did not reach its issuer; an unconfirmed refresh is never retried.

CLI stream output, live guidance, and tool lifecycle events share their
delivery order. If an observer remains unable to receive events, the client
stops the physical stream with an explicit observer error; the error does not
assert that remote work stopped or that already-started tools had no effects.
Partial execution and the durable run remain available for reconciliation.

The one-shot `--stream-events` file records a secondary copy. If a write
fails, the CLI stops writing and drains the bounded channel so the primary
stream can still process identity changes and terminal events. The command
reports the file error alongside any execution error at settlement.

Transcript progress is described by item sequence and committed cursor.
Physical page counts, page high watermarks, and page lag are not exposed.
The committed projection may honestly lag canonical context until its evidence
has been materialized and the contiguous cursor promoted.

A Session fork installs a validated shared prefix and child canonical head without
copying parent display rows or allocating historical child runs. The child's
first own run advances from turn N to N+1 through the existing canonical terminal
transaction, which commits Context, raw transcript and terminal status together.
Repeated activation cannot rewind a continued child.

Nested forks use the existing canonical lineage owner. Each ancestor read remains
within its validated owner, isolation domain, branch, generation and pinned
sequence. Deleting an intermediate Session removes its live head and execution
authority while existing fork records and pins retain history needed by prepared
or active descendants. Bounded bottom-up cleanup releases those records and
node-local payloads after the last dependent descendant is removed.

## Local journal write failures

Session and step-event writers hold an exclusive file lock across each JSONL
append. If a short write is followed by an error such as a full disk, the
writer rolls back the failed batch under the lock and syncs the repair.
This lets a buffered writer retry the batch without duplicating records.
Canonical compare-and-set writes preserve complete records for exact commit
verification and remove only the unfinished record. A failed durability
fence does not authorize truncation.

After freeing space, use `astra --resume <session-id>` to continue from the
last verified conversation. Check for tool effects before repeating an
interrupted request. If cleanup could not be confirmed or an older journal
already contains malformed data, preserve the original files for inspection.
Session writers refuse to append onto an unterminated tail, and local resume
still requires a complete privacy-boundary check.

Journal content redaction omits context assembly events on both successful
and failed turns. These diagnostics can include message and memory previews.
An in-memory trace may still be available during the live session.

## One-shot local content privacy

`astra --no-journal-content chat ...` (or `ASTRA_JOURNAL_CONTENT_REDACT=1`)
intentionally omits the local canonical conversation commit. A successfully
completed turn remains successful if its content-redacted terminal record is
durably settled. The record and final JSON report
`local_continuation: "omitted_by_policy"`; plain output warns that this turn
cannot be recovered or automatically resumed locally. This is distinct from a
canonical commit and does not grant a canonical cursor or claim recoverability.

The local terminal record retains redaction markers and operational counts,
without model/tool content or raw diagnostic sidecars. No CSL snapshot is
written and no profile last-session pointer is advanced. Local recovery and
automatic resume reject older journal/CSL/checkpoint state after that boundary.
File-edit undo entries remain in memory for the running process, but their
before/after content is not persisted to file checkpoints under this policy.
Previously written checkpoints are left unchanged.
Automatic cloud-list selection also skips locally marked sessions. A local
journal read failure cannot prove the absence of this boundary, so local
recovery and automatic selection fail closed rather than using an older
snapshot. A successor commit must also pass canonical replay before clearing
an earlier omission; a JSON-shaped record alone is insufficient. A legitimately
missing journal still permits existing recovery sources.
In one-shot chat, an explicitly selected, authorized Server canonical
ResumeBundle remains the Server's authority; a later complete canonical local
settlement can restore local recoverability. TUI restore of a locally marked
session is rejected before turn admission with guidance to use an explicit
one-shot Server resume. Ordinary unmarked TUI restores retain their existing
behavior. This switch controls local persistence, not Server
retention or the stdout/event output explicitly requested by the caller.

Privacy settlement uses the existing journal execution lease, owner checks,
base-cursor comparison, file-generation checks, fsync and exact-record readback.
Actual append/durability failures, uncertain settlement and invalid continuation
still fail closed. The stdio app-server requires durable local thread
continuation and rejects this policy before admitting a turn.

## Recovering a stdio chat action

The [stdio v1 contract](external-agent-stdio.md#recovery-and-flow-control)
owns the wire fields and host delivery rules. The authenticated API and
account determine `actionScope`. The host binds a dedicated Server Session
to the caller and passes the original UUIDv4 `actionId` to the CLI. The CLI
supplies it as `client_action_id` on `POST /chat/stream`. Server admission
keys on the authenticated user, Session and action. It compares the request
with the original admission and permits at most one executor. The winning
request retains its own workspace context even if branch or dirty state
subsequently changes.

After uncertain delivery the host keeps the scoped key and frozen request.
Observation reads the existing Run stream by that key, even if neither an
RPC reply nor a Run ID reached the host. A visibility miss cannot establish
non-execution. Preserve earlier admission evidence. A changed account or
API leaves the action pending. Observation never submits, resumes execution
or requests Stop.

An explicit `turn/interrupt` can request Stop on the current attachment or
during recovery. When no Run is visible,
`DELETE /chat/actions/{action_id}?session_id=…` arbitrates Stop against
admission on the existing opening key. Verify the Session and action in the
receipt. Only `stopped_before_admission: true` confirms that Stop won and a
delayed admission must roll back. If admission won, obtain the matching
Run binding, cancel that exact Run and follow its actual outcome. A missing
receipt keeps Stop pending. Neither a local acknowledgement nor a lost
stream establishes cancellation.

Use the durable stream cursor to replay indexed facts and final text across
Server owners. The direct stream can settle a matching root terminal once
the HTTP response confirms the original action. The Run's recorded
`text_done` and available usage survive loss of a later execution-summary
frame. Recover missing evidence through the same action key. An incomplete
tool ledger leaves effects unconfirmed while the recorded answer remains
available.

The owner pod can also supply a bounded live preview. A snapshot replaces
the current `model_item_id` preview and subsequent updates carry only new
text. A new item replaces the preview and reconnect starts with a fresh
snapshot. Defer text that could contain private or tool markup until the
canonical answer and tool facts settle. Preserve recorded answer text
verbatim, including literal markup and introductory prose, in the final
receipt and local continuation. Neither preview updates nor their cursor
are stored in SQL.

A scoped thread resume binds the authenticated Server Session before its
first turn or after history exists. Observation and Stop require no local
execution lease. On local continuation write failure report the repair and
request a thread refresh while retaining the confirmed Server result. After
refresh the next admission can use canonical Server Context even while its
local continuation is unreadable. Preserve the local projection until its
continuation can be verified.

## User-facing diagnostics

The stdio app-server forwards system diagnostics as `warning` notifications
with a `message`, including uncertain tool outcomes and unsaved turn history.

A user should be able to answer:

- Is it running, blocked, waiting, cancelled, or complete?
- What is it waiting for?
- Is Edge/CLI/server/MCP provider available?
- Did sync finish?
- Can I resume, retry, reconnect, or cancel?
- What changed since last visible output?

## Test obligations

- Offline provider produces visible blocked/degraded status.
- Malformed stream cursor does not corrupt active run state.
- Browser disconnect does not imply cancellation.
- Cancelled tasks disappear from active task board projection.
- Resume reconstructs status without stale UI cache.

A failed canonical terminal commit emits a live-only, root-scoped
`run_error` with `error_code=canonical_persistence_failed`. It preserves partial
answer text and advises reopening the Session to inspect recorded state before
retrying. This notification is not a durable terminal or evidence that an
uncertain transaction committed or rolled back; the canonical recovery owner
still decides that state. No successful completion is published from this path.

Web keeps one genuine text/reasoning projection for the selected message in its
existing user-scoped chat state across observer connections. Reconnect initializes
the browser from that projection and resumes at its captured cursor; rendered
text and failure diagnostics never substitute for raw parser state. One observer
may write that projection at a time. Conflicting observers or missing/ahead
continuations return an explicit observation error without failing the Run or
replacing the saved answer. Replay-only observation remains independent. This
state has the same process lifetime as the Web chat projection; it adds no durable
or cross-server transcript guarantee.

The Web continuation cursor is the next event not represented by the selected
message's genuine projection. Backend status polling updates control status,
not parser progress; a durable event count is only a starting boundary when a
new queued message is admitted. Public control responses expose a continuation
cursor only for a matching Session, root Run and assistant projection. Resume
uses that server-selected assistant, including a completed paused message;
missing local bindings are refreshed once and reported as unavailable rather
than creating a browser-only assistant.

Web admits live Run observation only from the committed selected binding. Resume
and queued input publish that selection; the existing lifecycle owner registers
POST creation and admits GET observers using one chat/session/run/message lease.
Replacement and unmount retire only observation, fencing late callbacks, queued
patches and retries. Cursor and status progress do not replace a live observer.

Deferred-input conflicts refresh the selected observation only while the initiating
chat/session/run/message still owns it. A conflict never implicitly starts a new
Run. Unconfirmed submissions report an error and retain the Composer draft for
review and explicit resubmission; only accepted input receives queued feedback.

Plan-review approvals derive bounded correlation IDs from the Session and tool
invocation at the existing approval producer. Native invocation IDs are unchanged;
the review ID and its durable event keys fit the existing interaction columns.

Stop uses the same selected chat/Session/root/assistant binding as observation.
The request requires the initiating Session, root and nullable assistant; a missing
or malformed binding is rejected, and a changed binding is a conflict before any
cancellation is dispatched. A runtime-only root has an explicit null assistant
and never completes another message by fallback. After dispatch, cancellation
continues only against its captured root; delayed responses, reconciliation and
rollback cannot mutate a successor binding or newer root facts. Browser cleanup
belongs to the initiating operation, and Stop status reads never overlap.
Reconciliation follows the committed cancelling lifecycle independently of ACK
latency, including roots without an assistant message. The `cancelPending`
response flag describes the bounded acknowledgement wait, not execution
settlement. A scheduled or in-flight status read occupies the same operation's
single reconciliation slot until it settles.

When a committed Stop outcome restores the same attachable binding, live
observation recovers through the existing bounded GET retry owner. This includes
reconciliation after a pending cancellation is rejected, not only an HTTP error.
The handoff preserves the budget and cursor, never replays the turn, and leaves
paused/terminal outcomes to their existing lifecycle semantics.

Failed and cancelled child outcomes retain available assistant output separately
from the failure or cancellation reason. A user cancellation keeps its origin
and no-respawn instruction even when it includes partial text; partial text is
never a successful result. The existing terminal journal carries this text in
its redacted `full_text` field. A cancelled Run emits its retained partial
`text_done` in the same generation-fenced terminal event batch, without another
per-tool write. Explicit result reads may refresh incomplete terminal evidence;
preview staging continues to read the existing parent-owned result without SQL.
Late same-run counters can update an archived terminal even when its status and
event frontier are unchanged. Accounting coverage follows actual provenance:
observed counters are `partial`, and absent accounting is `unknown`. The
current child result wrappers can contain fallback counters, so even a terminal
zero does not certify that no resources were used. No additional provenance
state is inferred from those wrappers.
