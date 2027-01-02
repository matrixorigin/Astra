# Runtime lifecycle

> Status: target design contract.
> Last updated: 2026-07-07.

Runtime lifecycle owns sessions, runs, turns, tasks, plan mode, cancellation, resume, recovery, and durable projections. It does not own tool routing or provider selection; those belong to the capability system.

This document defines the target lifecycle contract. Current code can be evaluated against it, but should not redefine it.

## Principles

- Lifecycle state is durable, not UI-only.
- Web, CLI, Edge, and Server share the same lifecycle semantics.
- Plan mode changes execution policy, not agent intelligence.
- Cancel, delete, archive, pause, blocked, and resume must have explicit transitions.
- Recovery correctness depends on durable state, checkpoints, transcript, and events.

The run's provider-work window and final-answer window share one absolute
deadline. Inference-ledger settlement may end a provider request before the
work window reaches zero. After the existing single safe recovery, a proven
run-work deadline with no visible text or selected tool enters the existing
final settlement boundary. Ordinary provider timeouts and uncertain delivery
do not grant that transition or another tool-execution attempt.

A provider attempt that ends with affirmative no-delivery evidence may reserve
one safe recovery per executed-tool progress epoch. Preparation and reconnect
do not consume or replenish that reservation; dispatch consumes its pending
request. A transient provider error event requires provisional reasoning and
explicitly empty text and tool calls. On a Responses body read failure or
premature EOF, an observed response ID can establish that inference began even
when the model exposes no reasoning summary. The decoder must also confirm
that the stream stayed before visible or tool output. A selected tool, argument
fragment, unknown output event or malformed frame prevents this recovery.
The selected route's admitted thinking capability controls the recovery
request. Only positively supported thinking suppression uses the short recovery
slice; low effort, mandatory thinking and preserved exact controls retain the
ordinary provider budget, always clamped by the run's original deadline. A
recovery cannot start host continuations or silently switch models.

A tool-free response with an explicit output limit may use the existing single
output continuation. When there is no replayable assistant item, the next
request carries only the limit observation alongside the retained history.
Another limit ends the attempt with the `output_limit` interruption. Diagnostic
details report the actual continuation count and whether any visible text arrived.

Scheduling the recovery publishes a lifecycle observation before the next
provider wait. If that bounded recovery also fails, the interruption retains
its provider cause and existing progress/checkpoint facts, and requires an
explicit provider retry or authorized model selection. Its only remedy must not
be another indistinguishable instruction to continue. This observation grants
neither execution authority nor another retry. A repeated clean provider terminal
with no actionable delivery uses the existing interrupted-completion path with
`EmptyCompletion`, preserving intervention guidance through run finalization.
Actual provider and settlement errors retain their error outcome; stale
interruptions cannot mask later failures or cancellation. Final error exits close the
current inner step through the shared finalization owner, including admission
and guidance failures; they do not create a step if none began.

Server Runs that exhaust automatic provider recovery settle as `failed`, retaining
actual partial assistant text in the canonical transcript and Context. Diagnostic
interruption hints do not grant durable resume authority. Failed settlement uses
the existing C0 transaction, including cancellation arbitration, accepted-input
disposition and exact owner retirement; it adds no separate pause protocol or
query. A `wait_and_retry` hint has a nullable `delay_seconds`: null means the
provider's recovery time is unknown; a number describes a known local delay.
An explicit new user message starts a new Run. Real input/approval waits,
debugger pauses, confirmed handoff custody and ownership fencing retain their
existing owners. A failed Run does not confirm unknown external effects or clear
their admission debt. Shared stream consumers retain observed partial text and
usage only after accepting the exact root's classified Failed terminal. That
failure closes client admission without fabricating a successful completion,
tool receipt or another provider request; malformed or missing terminal evidence
still fails closed. CLI errors remain failed through the final text/JSON boundary;
recovery hints cannot promote them into resumable completions. Failure reports
retain observed qualified usage and model identity without polling Run accounting.
Totals lost with the stream remain unknown locally; C0 remains the final accounting
owner, and explicit Run queries remain available. Guidance disposition and exact
cancellation/effect settlement keep their existing owners.

A server stream ending in completion or a debugger pause can project visible
assistant replies to applied mid-run guidance in its terminal event. The projection carries up to 16
items and 16 KiB of text from the retained history. It requires a matching
run, guidance chain and model item, and excludes the final answer, provider
replay, reasoning and tool payloads. The CLI reconciles only its own guidance
slice after validating the terminal receipt. Its journal restores those
replies alongside the corresponding guidance without a second history read.

A sequence of single-tool rounds can produce one batching observation.
An active work-unit wait suppresses it. The prompt does not grow with a
round-by-round counter or repeat the opening request. On append-only
providers, advisory evidence and decision feedback share the feedback
snapshot. Adding or clearing a hint leaves the Git context in place.

## Source API retirement

The unused `LoopDispatcher` source API is retired; production hosts invoke the
canonical agentic loop directly. CLI source APIs for the old registry completion
algorithms, command-usage cache, table/not-found renderers, Git snapshot helper
and disconnected session-end preference push are also retired. Their dedicated
self-tests did not provide a product entrypoint. The current TUI menu,
journal projection, error formatting and preference pull/outbox paths remain
the owners of those supported interactions.

CLI admission publishes capability, workspace and model-selection facts;
Server owns model-round preparation and continuation. The former client
model-request constructor, tool-result continuation parameters and their source
APIs are retired. CLI retains callback delivery, permission filtering, health
statistics and recovery projections. Its continuity checkpoint records zero
local remaining rounds rather than guessing a Server allowance; authoritative
execution budgets and interruption details remain Server-owned.

The unused in-memory session-state delta accumulator is also retired. Session
lineage, canonical journal append/replay and cloud synchronization retain their
existing owners; no parallel mutation log is provided. The unused
`find_stale_sessions` scanner and `StaleSessionInfo` source APIs are retired;
startup maintenance still uses the owner-scoped maintenance entrypoint.

Tool-result persistence stores one immutable document per run, call and document
kind. Typed journal descriptors bind recovery to exact bytes; a display envelope
alone does not authorize materialization. The former run-less persistence,
call-id-only readers and URI generator are retired source APIs. There is no
mutable call-id replica or fallback read; existing descriptor reads, atomic
publication and same-byte retry remain the supported path.

Retired storage APIs are `maybe_persist_tool_result`,
`persist_tool_result_with_replacement`, `maybe_persist_tool_result_unconditional`,
`maybe_persist_tool_result_with_descriptor`, `read_persisted_result`,
`read_persisted_result_window`, and `session_tool_result_artifact_uri`.

Tool-stream ingestion uses provider requests or the authoritative Server summary
for tool counts and names. The former Edge-result count and name-closure inputs
are retired source API parameters. Completion-action constraints are checked
before dispatch. Interception preserves the provider batch order and rejects
dispositions without a corresponding provider request instead of reconstructing
requests from admission outcomes.

Host turn responses carry the provider observation, timing and error only.
Tool callbacks enter through admitted invocations and match exact provider
request IDs. Tool-round indices, assistant messages and stall signatures come
from those provider requests. The assistant message retains text emitted with
its tool calls so the next inference can see progress already shared. The
text remains intermediate output and does not establish turn completion.
Callbacks do not create additional tool slots or replacement identities. A
callback without a request ID cannot establish execution custody or recovery
evidence.

A successful declared check records the executed command and its successful
exit. It does not prove that the workspace stayed unchanged or that a different
executor could not write concurrently. Known concurrent mutations retain the
freshness barrier.

Tool outcomes record what the executor observed: whether execution started,
output, exit status, and any reported uncertainty or partial effects. Neither a
zero exit status nor a command's language or framework proves task correctness.
Ordinary shell calls do not create project-validation debt, a repair budget, or
a second Work settlement gate. Canonical Work retains assignment and settlement
ownership; a task that can be answered from its context needs no unrelated tool
call to acquire delivery authority.

Only explicitly declared authoritative checks create runtime check obligations.
The normal Bash tool executes the exact declared command with its declared
`workdir`; no separate verification mode or whole-workspace scan is needed.
Executed, positively classified results satisfy those checks. Executor-reported
workspace changes invalidate earlier check ordering; opaque shell commands do
not manufacture change facts. This records observed invocations and known
changes, not global workspace immutability or guarantees about other processes.
The model uses the tool results and user acceptance criteria to choose further
inspection, correction, or a truthful final answer.

A pre-dispatch capability rejection remains a rejection with no execution or
verification success. It does not create a separate observation/retry state.
Explicit checks and canonical Work settlement use their existing admitted
round allowance.

An incomplete execution remains a terminal failed Run with preserved partial
output. Its owner-stamped terminal carries the existing sanitized interruption
record so thin clients can present the actionable continuation notice without
inventing a protocol error or treating the partial as success. The existing C0
terminal receipt owns that sanitized record for both committed live output and
cold replay; a winning cancellation clears it. Claim and exact-commit recovery
bind the record to the same public error identity and terminal outcome. Public run errors
and stored error summaries use that record's user message; detailed runtime
reasons remain in the owning checkpoint and trace. Clients accept this partial
closure only when the failed terminal, root identity, generation and interruption
agree. Missing or conflicting evidence and actual classified errors retain the
normal failure path.
Failed-run usage retains its reported tool count. Missing aggregate result
classes remain absent from the existing class-count map, rather than measured
zeros; harness criteria cannot satisfy a zero-failure assertion without an
observed class count.
A shared callback transport does not merge parent and child accounting. Rejected
or expired invocations report non-execution at their owning boundary, including
local binding admission. Delivery failures and unposted binding refusals retain
child-scoped local observations when stream consumption returns; these records
certify neither Server settlement nor a complete root result. Local binding
reconciliation is synchronous, so refusal callbacks cannot delay unrelated
invocations. The existing unposted-refusal protocol limitation remains: Server
may wait for its timeout or another terminal boundary. The local marker is not
crash durability while the stream remains open. Journal diff retains observations
with incomplete coverage when invocation identity cannot reconcile them.
Cancellation is checked at dispatch boundaries, including after local approvals
and earlier callbacks; already-started settlement retains its existing owner.

## State hierarchy

```text
session
  run
    turn
      model round
      tool call
    tasks
    checkpoints
    events
```

## Session

A managed MOI Runner terminal sets `OPENSHELL_TERMINAL_STARTUP_FILE` to
a private startup file. The CLI reads it once and binds the endpoint and
terminal credential for the life of the process. The endpoint must be an HTTP
origin. Saved MOI logins and local
profiles cannot replace that binding. A different credential gets a separate
local history. Start a new terminal when the authorization expires.

The CLI skips Edge registration and workspace preparation for these turns.
The terminal binding does not authorize cloud preferences, outbox delivery,
or remote skill discovery. The CLI keeps local and bundled skill discovery
and skips the remote catalog for this binding.
The CLI keeps the local journal and leaves pending records untouched without
prompting the user to sign in for cloud sync.
Astra revalidates the credential through MOI for model discovery, session
creation, resume and chat. Each turn gets a new role-bound grant. The Server
uses only the model gateway and keeps tool and skill selection empty, even
when MOI returns additional workspace capabilities. Image input and the
selected thinking mode follow the same model admission contract as other
CLI turns.

The CLI and Server derive the same session owner from the terminal credential.
This lets a terminal resume its own conversations across requests with different
authorization IDs. MOI must allow the session lookup, resumable list and resume
routes, as well as the bounded session and run cancellation and settlement
routes. Initial interactive session creation and `/clear` each reuse their
creation reference when retried on the same session attachment.
A new credential starts a separate session history. `astra doctor`
checks the bound terminal through one page of the model catalog.

A session is the continuity boundary for user-visible conversation, context, memory references, provider bindings, and task board projection.

A session may span Web, CLI, Edge, and multiple devices. Surface changes do not create a new backbone.

Each CLI SSE invocation publishes its server-verified session and run identity
before terminal output, including resumed sessions. A previously installed
session id does not bind a new stream observer or authorize timeout cleanup.

One-shot CLI chat registers SIGINT and, on Unix, SIGTERM before admission. The
first interrupt stops local work and uses the captured owner to cancel only the
observed exact run, within a bounded settlement window (also bounded by any
request wall deadline). Only Ctrl+C counts as a second interrupt, because
`timeout` can deliver one SIGTERM twice.
It drains the existing turn and commits the existing canonical partial before
publishing an interrupted JSON result. Its nullable `interruption_reason` field
preserves the typed reason, including `user_interrupted`, independently of any
observed partial text. Cancellation acceptance alone does not
prove execution settlement. Missing run identity, failed settlement, a drain
failure or a second interrupt produces an unverified failure instead of a
successful terminal result or automatic replay. A setup interrupt before stream
admission sends no run cancellation. After native callback shutdown, a positively
unsettled local workspace owner blocks resumable partial publication, even when
the exact Server run has settled. A request-scoped reference published by the
ordinary SSE executor factory follows that same executor's active worktree;
the native delivery executor is checked independently. Neither can substitute
for the other. Observed partial data remains available as an explicit failure,
and a closed stdout pipe cannot turn a positively unsettled local owner into a
successful exit. Absent local evidence does not create settlement authority.
Secondary root-drain, native-shutdown or event-output cleanup failures append
their causes to an existing failure without replacing its typed evidence or
observed partial text. Any such failure vetoes resumable partial and closed-pipe
success, even when the original failure class is cancellation.
Both interrupt listeners remain armed through native shutdown and event-writer
settlement, including cleanup after ordinary stream completion. A late first
interrupt establishes the same bounded deadline and returns unverified failure;
a second interrupt vetoes partial recovery even if cleanup later succeeds.
Cleanup retains its existing join and abort authority within that deadline.

CLI session exit commits the local journal end and workspace boundary before
optional remote maintenance. A failed local write remains observable and
retryable; an ambiguous sync result is retried against the journal rather than
an independent process-wide completion flag. Remote governance and consolidation
share one bounded deadline, including authentication transitions.
Canonical continuation, owner/cursor/root checks and the execution lease remain
the recovery authority. The CLI has no manual history-edit/checkpoint frontend.
Only the root execution publishes the local session checkpoint timeline.
Delegated warning checkpoints remain in memory; they must not replace the
parent session recovery artifact.
Recorder observations live in the event journal and active execution cursor;
there is no separate CLI recorder summary or profiling history. Checkpoint file
numbers are allocated from the persisted session timeline at publication.
Startup retention maintenance runs on a blocking worker with a captured owner
path and protects the explicit resume target, including compressed journals.

Run state/event transitions and delegation outcomes use the execution owner's
captured generation. The obsolete unowned CAS/delegation source APIs and the
test-only alternate approval submission protocol are retired; tests use the
same fenced transition and atomic batch registration as production.

## Run

Database-backed fresh root admission commits the Run identity, owner generation,
initial lease and immutable opening in the existing Run transaction. The opening
holds the exact original user input. Ordinary Agent turns acquire no Controller
writer or turn reservation and write no admission transcript, audit input mirror,
event counter or derived Session execution-slot row. The opening identity and
hash bind commit-acknowledgement recovery to that transaction. Observation grants
neither execution authority nor capacity.

Current-request sizing happens before the transaction. Opening captures the exact
Context base and reserves its process-local capacity without materializing history
under the fence. After commit, immutable history preparation uses that captured
base and permit. Each attempt owns its RAII permit; a lost claim or rollback drops
only that permit. Canonical lifecycle/Session/Run locks arbitrate actual execution
and effect custody. No workspace, provider or tool operation occurs inside the
transaction. Execution starts only within the original committed owner lease
window. Prior-history restoration excludes the current Run's opening input, which
becomes history for subsequent Runs.

Fresh root execution also restores exact immutable inputs from earlier interrupted
roots admitted against the same unfinished Context turn. This includes a first
Run with no canonical head and an executor fenced after tool rounds. Root identity,
Session, branch and authority epochs remain checked; explicitly revoked Context is
not reintroduced. The immutable Run admission stores an indexed recovery scope
(turn and authority epochs) on the existing Run row. After the opening transaction
releases its Session fence, recovery planning binds that captured scope directly
to its index. The locked admission read performs only its existing occupancy and
capture checks; it does not join historical Runs to a dynamically computed scope.
A healthy root adds one body-free scoped metadata lookup, whose base-table reads
are independent of retired history. Only a nonempty recovery plan reserves its
transfer/decode and actual input-token cost and then loads complete, hash-validated
openings in one query. Old turns and
ineligible epochs are excluded before either budget applies. At most 200 recent
inputs, 32 MiB of stored openings and 256 KiB of serialized input are recovered,
in admission order. Inputs outside that window stay in their immutable openings;
a required runtime observation explicitly reports incomplete accepted-request
history and unknown external effects. The model must explain missing context and
obtain the needed details before acting, rather than claim complete recall. This
bounded recovery does not block the next Context commit or poison the Session.
Recovered inputs are part of the new Run's delta, not its already-committed prefix;
its normal atomic terminal commit
advances the turn and prevents duplicate recovery. Idle compaction preserves the
unfinished turn. This recovery remembers accepted requests; it does not recreate
uncommitted assistant/tool messages, infer external effects, or adopt executable
checkpoint custody. A required runtime observation exposes that execution history
is unavailable and external effects are unknown, requiring verification before
repeating actions. Tools must obtain fresh execution authority as usual.

Selected Web detail reads use `GET /sessions/{id}/transcript?scope=conversation`.
The transcript owner composes committed root/runless history and immutable root
opening inputs by Session/Run/source identity. Early failure or cancellation
requires no additional write. Root selection and raw rows share one SQL statement
snapshot; Session metadata and artifact enrichment retain their existing separate
read boundaries. They do not determine Run completion or execution authority.
Raw scopes and their sequence cursors remain unchanged; projected opening inputs
have no raw sequence. The conversation read selects at most 200 historical roots
plus the current root, budgets serialized historical input at 256 KiB, and retains
the selected input exactly within the existing opening-size limit. Display history
is limited to 200 items; the live assistant placeholder is additional. Failed
Runs project their public outcome from the same statement snapshot, including
roots reached only by the raw-history window. The terminal receipt identifies
the exact partial assistant row; completed intermediate replies stay complete.
A failure without that visible row becomes a stable display notice without a
raw sequence. Notices count toward the existing display limit. Public error
detail is limited to 256 characters before transfer and charged conservatively
against historical input admission; omitted detail retains failed status and a
bounded generic message, and reports truncation. These are read projections,
with no new persistence or per-Run lookup. Limits bound
returned work, not rows examined by the database.

Every selected detail refresh obtains this bounded view, including idle and warm
pages. It does not enumerate the owner's Runs. An active Run initializes the
existing stream parser at cursor zero even with empty raw history. A valid warm
parser retains the entire in-flight conversation, including deferred guidance,
until its actual stream terminal. Recovery discards responses if the Session, Run,
assistant or parser binding changes during a read. Selecting another Run retires
the previous stream writer before publishing that selection. No freshness state,
input mirror or second lifecycle is introduced.

The Web synchronous messages endpoint uses the same message, parser and writer
lease as streaming requests. It claims that lease before admission awaits and
binds the acknowledged Session/Run before observing events. Detail refreshes
preserve this owner; Stop, deletion and successor selection retire its mutation
authority. Observation loss after admission keeps the existing continuation for
reconnection rather than treating the Run as failed or dispatching another turn.

The shared loop exit owns terminal rendering, SessionFacts and the final
checkpoint. Canonical Context retains conversation input. Models manage memory through explicit tool calls; Session lifecycle transitions do not schedule extraction. Execution/tool phases return outcomes;
they do not independently finalize the same turn. A retained input wait keeps
its unfinished execution and is not a terminal settlement. SessionEnd is emitted
once at that shared boundary, after cancellation and final text normalization.

A run is a durable execution attempt inside a session. It owns status, owner lease, checkpoint lineage, current stage, and terminal outcome.

Common statuses:

```text
queued
running
waiting
paused
blocked
cancelling
cancelled
completed
failed
archived
```

A run may be resumed when its state and checkpoint indicate resumability. Resume must not guess from UI state.

Authenticated CLI session continuation reads the Server-owned canonical resume
bundle. A local replica cannot override Server ownership, deletion, or a failed
restore request. Local-only continuation remains available without Server
authentication; clearing a stale remote pointer does not delete the replica.

An interactive attachment restored from a Server canonical bundle sends its
expected cursor with the model-turn admission request. The Server compares it
with the head captured under the existing owned Session and Run-opening fence.
A match adds no resume request or SQL statement. The Server still materializes
and validates its canonical conversation before executing the Run. The CLI
uses its leased local journal for its replica, and advances the attachment
cursor from the accepted Run's committed terminal receipt.
Explicit restore and stale recovery hydrate the visible transcript. Successful
turns extend it with their streamed output. The Server remains the source of
model context, including changes made from other surfaces.

A background wake continues the latest human goal from the admitted Server
history. The runtime delivers the update through required context, and the
transport envelope does not become a conversation message.

A typed pre-admission rejection for a stale cursor or an inactive owned Session
allows one bounded continuation refresh and one retry under the same local
lease and owner binding. Authentication is captured before acquiring the lease.
Continuation and attached bearer recovery share a cancellable wait with a
30-second deadline. A captured owner may refresh its own bearer after a 401. An
explicit environment bearer has no profile refresh authority. An ambiguous
send, failed authorization, missing or deleted Session, or invalid continuation
does not authorize an execution retry. The CLI retains the draft on rejection.

Explicit restore still returns the full resume response. Recovery uses
`continuation_only=true` to hydrate the canonical bundle without diagnostics,
workspace metadata or checkpoints. Server feedback is validated against the
accepted Session, Run, model and terminal receipt. Local journal numbering is
independent of the Server's canonical cursor.

The local snapshot supplies one turn allocation for the local journal, tool
mutation/rollback scopes, checkpoints and traces, plus the canonical commit
base. Journal session-start/end markers describe attachments to the same session
ID; they do not reset terminal turn allocation, display history or usage.
Recovery retains all successful and failed terminal facts, including a first-turn
failure before any canonical commit. Historical untyped turns follow the same
rule; the highest recorded turn remains allocated even if an older process
restarted its counter. A genuinely new session gets a new ID. Display history
never substitutes for canonical conversation messages.
Session state and the workspace's sidecar ordering counter are seeded from
that local journal during explicit Server canonical restore,
starting at zero for a replica with no local turns. After remote reads, restore
holds the captured owner's execution lease while reading the current local
head and merging metadata under that owner's workspace lock. Already committed
local trace and workspace fields are retained. The live context-trace cache keeps
its producer-assigned local turn alongside the trace. Journal recovery orders
that cache independently from workspace repair, so a delayed sidecar cannot
replace newer live evidence; display trace IDs and the current session head do
not determine trace freshness. The Server head must not suppress
subsequent local workspace or context-trace projections. Server cursors are never advanced as local cursors.
Deferred local journal, workspace, checkpoint and CSL projections use the
owner captured by the turn's journal; switching accounts before a worker runs
does not redirect those writes. A completion for a detached owner or session
is not reattached to the current client state.
Ordinary local and fresh attachments do not perform this additional request.

The shared CLI stream entrypoint heap-pins its execution future for all callers.
Admission bookkeeping keeps the inner execution independently heap-pinned;
boxing only an outer async wrapper does not bound that wrapper's poll stack.
Interactive cancellation settlement likewise heap-pins its state at its owner,
so its inactive branches do not enlarge ordinary tool-callback poll stacks.
Interactive cancellation and drain continue to await that same owned future;
dropping it releases its state within the caller's existing lease scope. This
bounds embedded caller state without changing execution or settlement ownership.

Explicit interactive user cancellation uses only the accepted run identity on
that physical response. If it is not yet observed, cancellation first drains
for that identity and then cancels the exact execution. An already-observed
run is cancelled alongside local drain so a blocked callback cannot consume
the entire cancellation budget before the remote request is sent. If the CLI
confirms that admission was never dispatched, or receives a typed pre-admission
rejection, cancellation returns without a remote-active warning or another wait.
Each physical admission attempt checks cancellation and publishes sticky
dispatch evidence after asynchronous credential preparation, with no intervening
await before sending. Stopping while credentials are pending cannot start a
new admission when they resolve; an earlier dispatched attempt remains ambiguous.
A dispatched request whose identity remains unknown is still unconfirmed;
absence of a run header alone is not proof that nothing was admitted.
Non-idempotent start transport retries require a proven pre-send connector
failure or an HTTP 429 rejection. A lost response does not authorize replay, and
successful HTTP headers do not settle an unidentified Run. EOF or truncation
before authoritative stream identity/rejection retains unknown-execution
guidance and recovery evidence.
The opted-in shared SSE owner stops before tools or approvals from that same
chunk; zero-grace hosts keep their existing chunk handling.
Drain and exact-run cancellation share one existing ten-second deadline;
a second interrupt may force an unverified exit. Cancellation uses only the
run identity observed on that response, never an active-run lookup by Session.
Unconfirmed identity or execution settlement remains visible with explicit
recovery guidance. An ordinary transport or callback detach does not gain
user-cancellation authority.
On Unix, process SIGINT follows the TUI shutdown path and ends local
observation. Raw-mode keyboard Ctrl+C requests an explicit stop through the
active turn's token. When an explicit stop and a response failure are both
ready, the CLI settles cancellation only if the response has yet to establish
a terminal or pre-admission outcome. Once the bound root Run has an owner-stamped completion, cancellation,
or classified failure, the CLI finishes local processing without another
cancellation request. Missing local receipts still surface as failures. A clean
one-shot interrupt or wall deadline can still return its observed partial output
after exact-run settlement and local cleanup.

Server recovery preserves the opaque execution handoff checkpoint and fences
its custody to the adopted owner generation. It does not reconstruct execution
of the original run. Continuing a session in a new run consumes canonical
conversation history under that new run's admission and ownership; retaining or
adopting a checkpoint alone does not authorize executing its saved tool calls.

## Turn

A turn is the user/agent interaction unit used for context, prompt, trace, and tool sequencing. Tool calls inside a turn inherit provider decisions from the capability system.

When a current request supplies an empty `message` and a nonempty `user_intent`,
the intent is its human prompt. Initial conversation history and the task profile
use that same effective input. A nonempty `message` remains the prompt text.

Run intent submission and status lookup accept the request-bound Provider
authentication used by other Run control routes. Provider control requires
the authenticated Provider and scope to match the immutable Run admission.
The Session scope is checked separately. An unbound ordinary Session still
requires a matching Run owner.

Queued run intents use persisted event indices, including gaps, rather than
positions within a filtered control page. A page with a missing or invalid
durable index is rejected in full: no intent is delivered and its cursor stays
unchanged. Malformed intent content with a valid identity remains individually
diagnosable.

After durable acknowledgement, a guidance batch freezes semantic evidence on
its exact combined canonical user message and preceding response. An earlier
turn's source or the batch's last individual input cannot own its observations.
Failed acknowledgements and replay without new guidance retain the prior source.

After guidance is applied, the normal model request projects one boundary before
the active Run's first retained guidance. Its runtime frame identifies the
boundary by its one-based occurrence among matching user text blocks, including
literal copies in human inputs and blocks grouped by the provider. The runtime
counts those occurrences using the selected wire protocol. Responses joins the
text parts of each message into a single block. The preceding
human input is the opening when retained. Canonical Run provenance survives
compaction and recovery, and missing inputs use compacted context.

The boundary and frame are wire-only and count toward the active request budget.
Append-only requests place the frame after the first retained guidance. The
first guidance extends the sent prefix, and subsequent guidance in the same
Run keeps that projection stable. When the Run ends, the next request omits
both blocks. This can lose exact prefix reuse at the former boundary, while
retaining the original conversation and avoiding context growth from completed
Runs.

The model uses the canonical conversation and tool results. It can answer a
follow-up in an interim update while continuing with tools, and honors the
user's latest scope, replacement, or stop instruction. Guidance remains a
human-authored message. The primary model and existing runtime settlement
checks decide when the Run finishes.

Signed provider guidance requires the Run's Session to have an authenticated
provider scope proof or fork manifest. The control lookup reads the Session ID
from the Run row and verifies the existing Session binding. Legacy unbound
Sessions retain ordinary conversation and existing control behavior.

When newer guidance supersedes an interaction, resolution releases
only that exact live wait under its original owner, generation and lease. The
resolution receipt remains `superseded`: an old answer, approval or provider
response is not applied or treated as resumed decision authority. The owner
consumes the durable guidance before admitting a fresh action. Stale frontiers,
lost ownership, cancellation and terminal runs never grant this wait release.
An Edge approval reader that observes the shared `superseded` receipt before
its guidance poll wakes takes that same supersession continuation path; it
does not classify the receipt as lost authority or replay the old decision.
An `authority_lost` receipt still fails closed.

### Bounded continuation and completion

Task profiles and persona hints size internal execution slices for roots and
children; they do not limit the lifetime of the user's task. The shared loop
renews the existing iteration boundary before a slice can trigger final
reporting or child cancellation. Cumulative charged iterations are preserved
in checkpoints. Waiting for input does not charge model iterations, and a
restored input wait can cross a slice boundary without cancelling its children.

Explicit caller limits and administrator configuration can impose a total round
or wall-clock limit. Admission intersects round ceilings and freezes the effective
limits, including final reporting and explicit Work settlement; slice renewal,
activity, retry, reconnect and recovery cannot expand them. An omitted total time
limit stays absent. Children retain the parent's original execution deadline
when present; restoring a remaining
duration cannot create a new clock window. Per-operation timeouts, cancellation,
capacity admission and execution-health checks remain independent.

The existing infrastructure circuit breaker retains its independent absolute
model-round ceiling (1000 by default) as a final runaway-execution backstop.
Loop-level provider retries count toward that ceiling but do not repeat the
preceding tool round's behavioral observation. One logical round can contain
multiple physical provider attempts. Signature observations advance only for
settled tool rounds; slice renewal and recovery do not reset them. Attempted
signatures remain eligible for repetition detection even when a call is not
executed. Read-only streaks require settled or reused observations classified as
read-only by the existing tool registry; unobserved, unknown or unclassified
calls make the batch inconclusive.
A rejected, suppressed, reused or deferred write is not evidence of a new
mutation, and an unknown outcome is not treated as a confirmed mutation.
Reaching the ceiling stops before another provider call,
cancels unfinished children through the canonical runtime cancellation owner,
and checkpoints an incomplete result. Repetition advice alone never establishes
that a legitimate long investigation has stalled.

Ordinary conversation does not acquire a runtime requirement to mutate a
workspace, execute a matching completion action or perform a post-mutation
observation. The model reports the work and its verification limits. Explicit
caller-declared verification hooks and canonical Work validation keep their
own contracts. No prose, generic successful tool or inferred task profile can
settle an unknown external effect, pending child or newer Work owner.
When workspace custody permits continuation, an unknown tool result is delivered
to the model with its execution facts so it can inspect the outcome using
permitted tools. The invocation ledger does not
automatically redispatch it, and a later observation does not rewrite that
invocation as successful. Completing an agent turn is not confirmation that
the uncertain operation succeeded; workspace ownership remains a separate gate.

The runtime reserves reporting/settlement space inside an explicit allowance.
When it cannot fit, it preserves partial text and tool facts and closes with a
truthful incomplete result. Useful output is not erased to narrate an internal
completion obligation. Old execution snapshots containing the retired renewal
protocol are unsupported; no history migration or compatibility decoder is
provided.

Deferred-tool admission has a separate bound for a missing selection. If
three consecutive tool rounds consist entirely of the same `invoke_tool`
request rejected before execution with `reason=target_not_selected`, the
last round records `retryable=false` for each call and ends the turn as
`execution_incomplete` with reason `tool_not_selected`. The first two rounds
allow the model to select the tool or change approach. The runtime counts
a batch once and compares the parsed target name and arguments. Provider
retries and background notifications do not consume or reset attempts.
A different request, another rejection cause, an admitted sibling or a new
user instruction applied mid-run resets the streak. Same-execution
handoff retains the count and argument digest. No tool restriction is
inherited by a new turn.

Repeated tool signatures establish a repeated request pattern, not unchanged
results or lack of progress. Signature-only advice must preserve legitimate
verification, pagination, evidence recovery and authorized waiting. It must
not claim that earlier content remains in context, prescribe workspace edits,
escalate to task termination because prior advice was repeated, or add a tool
to retry caution solely because its name recurs. Independent tool-health
evidence remains available to the existing recovery policy.
Repeated calls within a batch likewise do not establish reward manipulation
or low task value. They must not create a separate risk score, retry-cautioned
tool list, or extra correction pressure without independent outcome evidence.
Read tools may report overlapping delivery for the same captured content, but
must not infer current prompt coverage or require stopping from read counts.
Requested file ranges do not prove delivered content. The argument-derived
read-overlap metric and its configuration, harness verifier and policy signal
are removed. The filesystem executor may report which numbered lines it
previously produced for the same captured bytes, without claiming they remain
in model context. Exact observable-result identity and `round_activity` remain
advisory evidence; persistence of a signal does not prove ignored feedback.
Policy feedback schema v4 includes current, bounded recovery evidence from
TurnGuard alongside behavioral observations. One pre-provider policy projection
owns model-facing signature/operation repetition feedback; post-tool policy
evaluation retains health, audit and checkpoint responsibilities without a
second policy prompt producer. The existing breaker separately records its
pattern observations at settled tool boundaries and delivers any advisory
through the existing volatile context lane.
Recovery snapshots survive same-execution replay and are refreshed at tool
boundaries, including clearing recovered pressure. They are not reconstructed
from historical warning events or suppressed by optional semantic judgments.
Repeated-operation counts use full authoritative argument identities within the
existing bounded window. They do not prove unchanged results, lack of progress,
or that a previous observation can be reused. Partial argument previews cannot
establish this identity; introspect and reflect have no separate reuse rule.
There are no compatibility aliases or legacy continuation conversions.

The runtime harness follows the same boundary: signature repetition is a
warning observation, never a Fatal/Block or Pause condition. Actual configured
budgets, safety invariants and critical-verifier failures retain their existing
enforcement. Empty tool-call sets do not constitute repeated tool activity.
Read-only streaks and historical range overlap likewise remain observations,
not pause or forced-finalization conditions. Overlap does not prove unchanged
contents or that earlier results remain in context. Explicit debugger pauses
retain their separate control semantics; benchmark profiles need no exception
to the observation-only rule.

Progress does not discharge explicit verification or canonical Work obligations.
Their validation remains bound to the actual final state and provider authority.

### Execution failures and task resolution

Semantic request classification distinguishes valid decisions, unresolved
necessary facts, conflicting facts, malformed responses, and provider failures.
A successful provider invocation is not proof of a usable admission decision.
Uncertainty retains bounded field evidence and may receive one clarification
on the explicitly configured judgment Offering within the existing admission
deadline. This per-turn budget is not reset by trusted skill loading. The
complete clarification must satisfy the same confidence and dependency rules
and preserve already determined necessary facts; partial evidence is never
merged into execution authority. No implicit main-model fallback is permitted.

Mutation completion scope describes the resources the current request actually
requires changing, not its subject, referenced paths, executor location, or
previously completed work. Workspace and external scopes put all required
changes on the corresponding side of the bound-workspace effect boundary;
mixed requires changes on both sides, and an unclear target/boundary remains
unknown. Effect-owner domain is independent of this scope. Read-only references
create no mutation obligation. All judgment carriers share this semantic
contract. External-only scope does not create a generic delta-receipt completion
obligation or authorize a recovery write. Current desired state may be established
without a new mutation. Mixed scope retains its bound-workspace obligation; Work,
explicit verification and typed workspace owners retain their existing checks.

The same distinction applies to delegated agents and fanout children: inferred
read-only task intent does not create an execution permission ceiling. Children
retain explicit parent permissions, read-only agent profiles, and physical
workspace authority; those restrictions remain effective regardless of intent.

Mutation classification concerns requested task-resource effects, not runtime
checkpoint, audit, trace, usage or scheduling writes. Explicit Astra Work
tracking, board and graph changes remain obligations of the Work lifecycle and
plan, verified by their existing Work owners; they do not by themselves require
a workspace or external task-resource mutation. Read-only verification plus a
requested Work board can therefore be both `read_only` and Work `required`.
Separately requested workspace or external changes retain their mutation and
scope obligations, with or without Work. This producer distinction does not
change unresolved-scope completion handling or any authorization/receipt gate.

The auxiliary classifier is optional. With no configured judgment Offering,
the primary model uses normal typed admission carriers without an auxiliary
call. An explicitly configured ordinary LLM or Jev uses the same existing
`judgment_model` contract and routing; none is not an implicit ordinary-LLM
configuration. No new router or fallback model call is introduced.

Absent or unreliable auxiliary output supplies no admission authority. Timeout,
abstention, malformed output, internal contradictory classifications and other
auxiliary failures therefore preserve the same primary typed-carrier baseline.
The runtime retains their diagnostic cause, bounded evidence and clarification
state; it does not invent a complete decision, mutation scope or completion
obligation. A valid negative topology decision remains distinct from unavailable
auxiliary evidence. A conflict with trusted runtime workflow/Work state is also
distinct from internal auxiliary conflict and remains a rejection.

Tool visibility and lifecycle admission share the canonical fanout-proposal
predicate. Proposing a carrier is not authorization: existing permissions,
effect boundaries, readiness/capacity, active Work custody, trusted topology,
canonical delegation, cancellation and completion gates remain authoritative.
Direct parallel spawn batches do not become an alternative fanout carrier.
Missing auxiliary facts that these existing carriers and gates can establish
must not become classifier-only prerequisites. Unresolved mutation locus and
receipt obligations retain their existing owners; baseline admission does not
default a target to workspace or erase an outstanding completion obligation.

Diagnostics must not claim that no work happened earlier in the turn merely
because the current dependent call was rejected. Raw classification payloads
remain opt-in debug material rather than ordinary lifecycle facts.

Tool results retain their source status, exit semantics, output, and invocation
identity. Classification uses supported evidence; an unknown cause stays unknown.
The Agent interprets the impact on the user's task. A later unrelated success
must not clear a failure, and changing a command does not prove equivalence.
An executed validation-shaped command can retain exact-operation failure debt
without proving a successful validation when its arguments have ambiguous
execution semantics. An ambiguous success clears only its own failure debt;
named Work validation still requires a proof-eligible validation, with one
bounded direct revalidation opportunity or a truthful failed/blocked settlement.
A declared custom verifier is separate: its exact successful verify receipt
resolves its own failure without inventing a named validation obligation.
At each completion boundary, the current Work attempt's validation projection
collects operation debts, freshness and recovery targets together. It is
short-lived evidence rather than another persisted state or global cache.
Reopening an action window does not itself replenish its mismatch or repair
budget; only the corresponding typed transition may reserve a dependent round.
Argument proof follows the tool's option/operand boundary: a TypeScript `@file`
is opaque only when parsed as a top-level response-file argument, not when a
known value-taking option consumes it as an ordinary path or package name.

Tool failures are execution facts, not automatically unmet task obligations.
Return their typed outcome and diagnostic to the model through the normal tool
result path. A failed exploratory command, repeated failure, later observation,
or missing recovery assessment must not itself reserve a model round, require
a submission tool, or replace the final answer with a request to continue.
Runtime policy may advise the model using the existing bounded evidence window;
that advice does not grant execution or terminal authority.

The model must distinguish observed conclusions from unavailable evidence and
failed required checks. A cleanly completed conversation can deliver a report
with explicit limitations; it is not a receipt that every command succeeded or
that every requested effect was verified. Raw failures remain in journals,
trace and usage accounting even when another approach answers the question.

Concrete execution obligations keep their existing owners: permissions and
provider admission, canonical Work settlement, explicit verification hooks,
typed workspace completion evidence, unsettled execution ownership, and child
completion obligations. Question identities are advisory correlation only and
never grant waiting or completion authority. None can be discharged by assistant prose or an
unrelated successful tool. Their interruption status is separate from useful
partial assistant output; runtime diagnostics must not overwrite that output.
On ordinary tool-bearing Chat turns, native calls to names absent from the
request receive a paired `tool_not_offered` rejection before carrier resolution
and Work admission, even if their arguments are malformed. Valid siblings keep
their own decisions. Three consecutive batches containing only the same set
of absent tool names reach the existing tool-selection bound. Argument changes,
reordering and duplicate names do not reset it.
Such rejections grant no execution authority and cannot reset provider deadlines.
Degraded text, standalone summary calls and mandatory text-only settlement
retain their separate filtering and recovery contracts.

An advisory read-only evidence window ends at a trusted partial mutation or
an LSP invocation without a verified `dry_run: true` argument. Unknown
arguments establish neither a successful write nor a read-only preview.

Ordinary complete provider responses without an action reach this same completion owner:
it waits for dependencies before applying the existing bounded text-only
settlement. Transport failures and mandatory convergence retain their provider recovery path. A child
finalization fence preserves any prior typed interruption and never manufactures
assistant text from a lifecycle notice.
An executed, failed side-effect-capable invocation with cancellation, timeout or
unknown-outcome evidence remains execution-incomplete until its owning lifecycle
reconciles it. Settled process ownership does not prove success of the operation.
A pre-start rejection or proven read-only timeout does not create this side-effect
obligation or grant an automatic recovery write.

Durable Edge completion references bind the authenticated invocation identity,
selected executor and accepted result hash. Local-only delivery grants no such
proof. Result bodies retain lossless text so normalization cannot change the
accepted hash. Durable admission failure must not downgrade to local delivery;
in-flight or terminal dispatches are observed rather than re-executed. Callback
replay compares original content without replacing the first accepted reference.
These facts serve journals, recovery and deterministic verification, not a
second model-assessment ledger.

## Tasks

Reply-only plan drafting is an informational outcome, not a request to change
the workspace or establish durable Work. Quoted goals remain data. Explicit
execution, saving, tracking, or graph edits retain their effects even when the
requested response is a plan or JSON. A request to establish tracked Work without
execution may defer activation; merely returning a plan does not establish Work.

Work admission counts user acceptance units, not execution phases. Observation,
verification, reporting, and settlement for one result belong to that task;
a separately requested report deliverable may itself be a task. Initial tasks
and admitted graph mutations together must respect explicit user task-count
constraints unless the user explicitly revises them. Graph mutations represent
requested additions, cancellations, or replacements, not merely steps described
as happening later. Do not duplicate a requested mutation in the initial tasks.
Semantic admission rejections identify the field path, violated rule and
observed size or index without copying field contents into the diagnostic.
These diagnostics do not relax validation or change the repair policy.
An optimistic Work-context mismatch is a retryable non-execution rejection:
the proposed graph mutation has not started and carries no possible side
effect. Refreshing the canonical context may safely retry without leaving an
unresolved execution failure in the turn outcome.
An invalid dependency operation against that current context is instead a
non-retryable proposal rejection: correct the edge changes, not the context.
It carries the same explicit non-execution evidence; no graph change occurred.

Task identities are not execution-order authority. Admission retains explicit
`after_initial_tasks` prerequisites as dependency edges; omitted prerequisites
leave tasks independent. Replacement inherits the replaced task's precedence.
The same field on a graph mutation is a separate application trigger: its
referenced initial tasks must be delivered before the mutation is committed.
The immutable establishment decision retains these triggers beyond establishment
completion. Scheduling, including settlement's automatic successor allocation,
must apply due mutations before selecting another task or declaring completion.
Accepted graph revisions mark applied mutations, so recovery replays the same
operation and item identities without repeating semantic admission even after
terminal proposal rows leave the bounded proposal queue. Settlement and resume
receipts publish the durable graph revision and canonical task states, including
retired declarations, even when a mutation committed before replay. A failed
post-commit receipt read resumes through `run_next_work_item`; its receipt must
restore the board even when the graph is already complete. These receipts read
one canonical snapshot after settlement or task allocation so the live board
observes cancellation and replacement together with successor assignment. The
accepted `propose_work_plan` receipt also exposes bounded `applied_mutations`
arrays for added items, revised source revisions and declaration states, and
dependency additions or removals. Those arrays describe the accepted proposal
at its recorded graph revision; they do not guess a revised item's target
revision because shared item identities may allocate different successors on
sibling branches.
`start_work` result separately reports declared task count and any already
applied admission graph changes, so a server-applied addition or revision is
visible as a completed change and is not proposed again by the model.
The `settle_work_item` receipt narrows that field to the admission changes
whose trigger was the exact settled attempt and item revision. That association
is committed under the branch lock before reconciliation, so a crash between
settlement and proposal application replays the same receipt instead of
claiming an empty change set or attributing a later trigger's change to an
earlier attempt. Resume and `run_next_work_item` receipts expose the bounded
cumulative accepted set, while the settlement receipt remains an exact
per-attempt explanation. If a pre-association accepted graph revision is
recovered, the receipt says
`applied_admission_mutation_attribution: "unavailable"` and publishes the
cumulative set with `applied_admission_mutations_scope: "cumulative_recovery"`;
it never guesses
which current attempt caused that historical change.
Terminal-cut recovery uses the same exact marker; a legacy accepted revision
without one stays recoverable only through an explicit repair path and cannot
silently assign terminal ownership to a current attempt.
Initial-candidate references are not aliases for arbitrary later replacements;
conflicting retirement/prerequisite lifetimes are rejected before establishment.

The canonical schema now includes the durable trigger-association table and a
composite `work_graph_revisions(owner_id, work_id, patch_ref, revision)` index.
Fresh installations receive both from the schema manifest. Existing databases
must provision both through the repository's schema migration process (or use a
fresh-schema cutover) before deploying a binary that verifies this contract.
Bootstrap may create a newly absent table from the manifest, but it fails closed
with an explicit cutover error when an existing Work table has an incompatible
shape, such as a missing mandatory index. `CREATE TABLE IF NOT EXISTS` and the
manifest's index declaration are not an in-place upgrade mechanism for an
existing Work table.

Before the next model call, an owner/session/run-validated active primary Work
binding receives a bounded `work_evidence_context.v1` snapshot through the
existing required runtime-context lane. It carries the delivered-settlement
requirement and at most eight recent journal call identities, dispositions and
success flags, stopping at a Work lifecycle carrier. It does not copy arguments
or result bodies, invoke a judge, read storage, or change tool authority. The
snapshot is rebuilt each boundary and removed when the active binding cannot be
validated; hosts without an executor or an optional semantic judge still run.

This first stage deliberately reports settlement readiness as unknown. Journal
execution identity does not bind each result to an exact Work attempt; a missing
lifecycle boundary after recovery or window truncation cannot prove absence of
evidence. Even a successful result cannot prove semantic coverage of
`expected_result`. Recent calls are therefore explicitly a journal suffix, not
attempt-attributed proof. The existing Work start/continuation context owns the
expected result, and settlement admission remains the only owner of its gate.
The projection makes the requirement and reusable observations available before
a rejected settlement or another inspection; it neither auto-settles nor promises
that the model will avoid all redundant calls.

Tasks are durable work items projected into UI boards.

```text
created -> active -> completed -> archived
created -> active -> blocked -> active
created -> active -> waiting -> active
created -> active -> cancelled -> deleted
cancelled -> archived
deleted -> archived
```

`deleted` hides a task from active projection but preserves audit lineage.

Required invariants:

- Cancelled tasks do not remain forever in the active board.
- Resume cannot resurrect deleted tasks as active.
- UI cannot invent transitions not accepted by the durable state machine.
- Terminal runs must not leave non-resumable active tasks.

## Plan mode

Plan mode is a policy overlay. Plan persistence owns authoring state and active
session bindings. Execution attempts, cancellation and custody remain in Work
and Run; there is no separate plan-step attempt audit.
An active plan remains owned by its current session. Another session must
wait for that session to finish or release it; deleting an active plan is
likewise rejected. A failed binding acknowledgement leaves the write guard
unavailable until the current binding can be checked.

Allowed by default:

- read-only context and status;
- introspect and reflect;
- task planning and non-mutating plan edits;
- provider/status diagnostics.

Blocked by default unless explicitly approved:

- file writes;
- shell mutation;
- git mutation;
- external side effects;
- write-shaped MCP calls.

A denial must explain policy and continuation options. It must not pretend the tool does not exist.

Server root executors share the host’s plan authoring and resume-context handles
through the same construction path for Run and SSE entrypoints. Entering plan
mode refreshes the next provider request and the host permission gate. Finishing
authoring clears the complete plan hint, including its multiline guidance, while
other turn-start facts remain fixed. Explicitly requested or policy-required
review needs a trusted decision; Auto or Bypass can otherwise continue under the
existing authorization. Model tool arguments cannot approve a plan.

A live Server control watcher owns cross-pod pause/cancel polling and updates
shared execution flags. Model boundaries consume those observations without
another status query. If the watcher exits, boundaries restore the ordinary
control read. Permission choices use the existing control wake watermark to
refresh a round-local snapshot; the exact durable owner must still acknowledge
every newly applied choice. A failed read or closed notification channel keeps
authoritative refresh available.

Root message inboxes activate when an admitted `agent` or `agent_fanout` call
needs messaging/delegation. Ordinary chat and unrelated read tools create no
mailbox subscription, empty poll, or mailbox cleanup writes. Late child messages
retain their existing transport identity and are consumed by a later messaging
turn; they do not inject unsolicited context into an unrelated ordinary turn.
Existing child result/status readers remain available.

Guidance admission is owned by the active Run and its execution lease. There
is no separate input closing/reopening journal. A final boundary applies input
already observed through the existing wake path; the atomic terminal
transaction returns any later accepted but unapplied input to its submitting
client. The client keeps its original identity and can queue it for the next
turn. A terminal Run rejects new guidance while exact retries still reconcile
an earlier committed acceptance. If both same-identity submissions remain
unconfirmed, later messages stay in the existing turn FIFO. A matching Applied
event releases that FIFO; uncertainty alone neither closes Run admission nor
permits replay under a new identity. At turn settlement, an unresolved message
remains visible for explicit recovery. A Plan command deferred behind earlier
guidance becomes eligible after that guidance is applied; its permission change
must apply before its planning instruction. Explicit next-turn entries remain
ordered barriers, and later input does not overtake the deferred command.

## Cancellation

Cancellation is a state transition with cleanup obligations:

- stop new unsafe tool dispatch;
- settle in-flight tool results as cancelled, failed, or ignored according to provider semantics;
- update task projection;
- persist cancellation reason;
- expose resumability status.

Hard stop is reserved for safety or consistency boundaries. Prefer precise degraded states when possible.

Server-local MCP invocations propagate the admitted run cancellation token to
both the ordinary MCP client and stateless Agent Binding HTTP calls. Cancellation
sends `notifications/cancelled` with the exact JSON-RPC request id. Agent Binding
exchanges use distinct request ids while retaining their business `call_id`
across provider-interaction rounds. Cancellation closes admission to later rounds.
Transport preflight distinguishes cancellation before dispatch from an attempted
RPC. If no exchange was dispatched, cancellation releases the unused workspace
authority without quarantine. A previously dispatched interaction round retains
its settlement obligation even if the next exchange is cancelled before dispatch.
The notification does not settle the invocation: the original response remains
owned and polled, including when the notification fails or its HTTP response is
delayed. The ordinary client currently negotiates MCP 2025-11-25, whose
[cancellation contract](https://modelcontextprotocol.io/specification/2025-11-25/basic/utilities/cancellation)
does not promise a response after cancellation. Retaining the receiver only
preserves the chance to observe a racing completion; it does not require a
cancelled provider to respond. A correlated tool response is reported as the
provider's result; it does not need an Astra-specific workspace receipt. A
notification acknowledgement, connection closure or token alone cannot prove
completion. When a dispatched call loses its result, report the outcome as
unknown and retain its invocation identity without automatically sending it again.

Agent Binding HTTP admits a result or provider error only from a JSON-RPC 2.0
response with the exact, typed protocol request ID of that exchange. SSE
notifications and other request IDs cannot settle it. A missing/mismatched ID,
malformed envelope or disconnected transport retains unknown-outcome handling;
even a response carrying `astra.workspace_effect.settled` cannot discharge a
different invocation. Correlation does not independently prove provider
cleanup or make a cancellation acknowledgement into a completion receipt.

An earlier unresolved tool call does not by itself prevent a new Run after the
previous Run and its owner are no longer active. The new Run and streaming
client receive a general advisory from the existing admission result; it does
not infer which call or effect is involved. Available tool details remain in
the conversation and execution history. No extra query is needed. A new
invocation has a new identity and can overlap the earlier operation,
which may still be running; the model should inspect the current state before
repeating a potentially effectful action. Binding changes, controller operations
and deletion retain their own stricter admission rules.

When the active owner settles a cancelled Run, it commits the available
conversation Context together with the terminal. Recorded tool results remain
unchanged; a valid call whose result was lost receives a provider-compatible
message saying its outcome is unknown. If the Context authority changed or its
size budget prevents storage, cancellation may still settle without that turn's
Context. The terminal and exact-run cancellation response expose
`context_not_saved` when known; an absent value means the result is unknown.
Interactive and one-shot clients warn about a lost or unconfirmed Context. An
executor crash before settlement, or an owner that has already been fenced,
cannot promise to save its in-memory history.

Web projects the same Context observation separately from assistant text. It
retains the exact-run cancellation response even after Stop closes the stream;
an acknowledgement without execution settlement remains unconfirmed. Once the
existing Stop reconciliation observes a terminal, the bounded conversation
read projects its receipt within the original Stop response budget. A slow
read leaves saving unconfirmed and does not retain a terminal active slot.
Cold history attaches that observation to the
recorded terminal assistant, or a display-only cancellation item in the same
Run when no assistant is visible. Historical cancellations remain attached to
their own Run after a successor starts. This extends the existing snapshot
projection, without another ordinary execution query or persistence owner.

The MOI receiving boundary is outside Astra. Matrixflow
[PR #18920](https://github.com/matrixorigin/matrixflow/pull/18920) adds protocol-ID
propagation and authenticated, process-local cooperative cancellation; it does
not establish remote execution settlement. Astra's sender and response
validation cannot prove that the provider has stopped. An unknown outcome
retains its invocation identity and is not automatically redelivered; a later
distinct invocation may overlap the earlier operation.

### Session cancellation convergence

`POST /sessions/{id}/cancel` accepts cancellation through the canonical Run
control path and reports the current execution-settlement observation. Its JSON
retains the Session fields and adds required `execution_settled` and `runs`
fields. Each run entry contains `run_id`, its observed `status`, and
`execution_settled`. HTTP 202 with `status: "cancellation_requested"` and
`execution_settled: false` is pending, including when the run list is empty.
Only HTTP 200 with `status: "cancelled"` and `execution_settled: true` reports
convergence. Pending responses do not write a cancelled Session projection.
After acceptance, clients use `GET /sessions/{id}/cancel` to observe settlement.
The exact-run equivalents are `DELETE /chat/runs/{id}` and read-only
`GET /chat/runs/{id}/cancel`. Observation uses the same owner-scoped settlement
proof, not the ordinary display status. Clients use bounded backoff within one
absolute deadline. An acknowledged mutation is retried only when the read
returns the typed `cancellation_recovery_required` conflict, asking the
canonical command to reconcile retained authority. Once a Session read proves
physical settlement, one final POST commits the durable cancelled Session
projection. GET remains read-only throughout. A deadline, missing proof
or storage failure cannot become cancellation success.
Pending responses may include `execution_blocker`, the typed result of the
latest canonical idle proof. Missing proof is not an inferred blocker or
success. The database Run store publishes all currently active Runs' existing
cancellation markers in one owner/Session-scoped atomic write, with a bounded,
cancellation-safe database attempt. An ambiguous acknowledgement fails closed;
retry is idempotent. This precedes settlement discovery, so slow pages cannot
starve later intent. The command bounds best-effort convergence to one second after publishing
intent. If discovery reaches that bound, it performs one separately bounded
read of the exact owner/idle proof; read-only observations never repeat broad
history discovery. The Server does not
repeat cancellation writes or hold an HTTP request in a polling loop. Storage
and remote settlement can remain pending; callers retain their absolute deadline.

Active-run enumeration is insufficient: terminal runs can retain live
executors, owner leases, tool invocations or canonical turn authority. Retries
rediscover that retained authority and preserve the targets observed while
waiting. The coordinator owns one fenced Session execution-settlement proof,
including active Run status, live execution leases, unresolved invocations and
unfinished execution-binding switches. Run statuses remain truthful when
completion wins a cancellation race. Per-provider request settlement markers are
not ordinary Agent execution debt.

Normal Server completion commits its Run-owned canonical context, exact raw
conversation, terminal Run facts and owner retirement through the existing atomic
settlement owner. It does not acquire or release a Controller writer. Orphan
cleanup fences the actual Run generation and effect custody; terminal status or
lease expiry alone cannot prove that an external effect stopped. The standalone
Controller lease/reserve/commit APIs retain their own exact authority contracts.

Cancellation invokes the existing terminal tool reconciler promptly. A
prepared invocation with no dispatch attempts becomes a durable rejection;
dispatched or unknown outcomes retain their safety obligations. Lease expiry,
disconnect, terminal status and cancellation intent cannot prove external
effects stopped. `execution_settled: true` requires this Session to have no
remaining execution debt for its own cancellation or binding transition; it
does not reserve the checkout against another Session or prohibit a later
explicitly admitted turn. Session history and execution bindings are retained,
and the executor lease—not a database claim row—serializes conflicting
physical operations.

## Recovery

Recovery uses:

- latest durable run status;
- checkpoint;
- transcript;
- C2/C3 facts;
- artifact manifest;
- provider binding projection.

Prompt cache artifacts are not recovery correctness inputs.

Local checkpoint recovery validates the checkpoint and its owner-scoped journal;
it does not replay tools or reconstruct the original Server execution. Unknown
side effects require explicit acknowledgment before continuing the conversation,
or the user can abort. This acknowledgment cannot bypass checkpoint or journal
integrity checks. Ordinary audit recovery can report a bounded or degraded tail;
crash recovery requires a complete journal window since its checkpoint.

### Provider chat session lookup

`POST /sessions` accepts authenticated provider requests with a required
`client_session_ref` (an exact, nonempty string, at most 255 bytes), plus the
existing optional `agent_id`, `title` and `metadata`. Authentication covers the
request method, route and exact body. Provider requests create an empty session;
they do not start a model or import history. First-party creation without a
client reference retains the ordinary creation path. The interactive CLI supplies
a per-creation reference when presenting a MOI bearer token. The server still
checks the credential purpose, including rejecting Edge registration for
provider session creation.

The canonical session owner derives a 64-byte session ID from a domain-separated,
length-delimited SHA-256 of the verified provider, subject, scope, user and client
reference. The existing `(user_id, session_id)` primary key and session write
fence serialize creation across replicas. An immutable `provider_creation_hash`
column compares the canonical original creation payload: matching repeats return
the same session (HTTP 200), while a new session returns HTTP 201 and a changed
payload returns HTTP 409 `session_creation_conflict`. Mutable titles/metadata and
run state never replace that original hash. Both creation paths share the same
insert/read-before-commit implementation; a replay bypasses new-session quota
denial and is not counted as another creation. The existing durable deletion
fence remains authoritative and cannot be cleared by idempotent creation.

For authenticated provider requests, a confirmed missing session before run
creation is reported as HTTP 404 with `error_code: session_not_found` (including
the SSE error envelope for `/chat/stream`). The session owner distinguishes
absence from an owner-hidden 404; only a failed owner lookup requires the
additional existence check. A healthy lookup retains its original query path.
Foreign sessions, generic 404s and storage failures do not grant permission to
recreate a session. First-party session APIs retain their hidden-not-found
contract. This error does not assert that an earlier run did not execute: the
provider must also preserve its own task/run execution identity when deciding
whether the current operation can be retried.

For an authenticated provider cancellation request, a confirmed lifecycle 404
is returned with `error_code: run_not_found`. The lifecycle owner continues to
hide whether the run is absent or belongs to another user. A provider may use
this exact code to settle an already-requested local cancellation because the
remote run cannot be cancelled; it must not infer the same result from a generic
404, an authorization failure, timeout, or malformed response. This code never
authorizes replaying the original run.

## Migration roadmap

Runtime lifecycle migration should proceed in stages:

1. Define canonical lifecycle states and transition table.
2. Ensure all surfaces consume durable projections rather than local UI state.
3. Make cancellation/delete/archive idempotent and projection-safe.
4. Ensure checkpoint/resume correctness for model, tool, and provider boundaries.
5. Add recovery tests for browser disconnect, Edge offline, owner lease expiry, and cancelled task cleanup.

## Lifecycle unhappy paths

| Path | Required behavior |
| --- | --- |
| Browser disconnect | Preserve run unless explicit cancel. |
| User cancel during tool call | Stop new dispatch, settle in-flight call, update task projection. |
| Resume after compaction | Rebuild from checkpoint, transcript, tasks, provider state. |
| Deleted task in old UI cache | Durable projection wins; task remains hidden. |
| Owner lease expired | New owner may recover without double-executing non-idempotent side effects. |
| Buffered answer exists | Resume through current authorization, custody and Run execution guards; cached events never authorize completion. |

The legacy webhook and schedule trigger APIs are retired. They did not admit a Run: webhook firing only returned `fired: true`, and stored cron expressions had no scheduler consumer. Executed work uses the existing Run admission and lifecycle boundaries.

Run control submits zero, one, or multiple supplied events through the same
atomic status-and-event batch store boundary. The store owns status CAS, typed
cancellation authority, interaction closure, guidance return, Work outbox and
commit-outcome recovery. Session-guarded resume still performs its blocking-run
and open-settlement checks in its dedicated atomic store operation.

The shared model boundary always records the provider attempt, including a
Work lifecycle carrier substituted after a real provider response. The unused
`ControlPlaneTurnBoundary` source API and its providerless path are retired;
there is no separate no-provider accounting mode. Embedded provider errors
still restore leased volatile authority, while successful responses commit it.
Manifest owner and request-identity validation remain unchanged.

The Server semantic task owns both Work classification and optional observations
of the latest canonical human message. Full admission observes both in one
request; an already-bound or ordinary continuation uses three observational
questions without manufacturing a Work decision. The `always` auxiliary
policy enables observation-only requests. Work admission retains its own
boundary policy. Judgment effects settle before
provider context construction. Only the first successful canonical source marker
applies feedback or changes WorkingMemory, using the frozen message text; hard
capability restrictions survive re-anchoring. The same task owner handles deadline,
cancellation, usage and phase receipts. Observation failures never change Work
admission status, capabilities or graph ownership.

Semantic effects are published by the Server-owned pending task through the
canonical message marker. The unused synchronous Intent/Delegated judge outcomes,
optional-intent wrapper, mandatory-sidecar opt-in, and separate scenario/profile
projection are retired. Work control still uses its existing admission and owner
fences; lifecycle phase outcomes retain their independent meaning.

Server semantic phase facts are emitted only by actual pending tasks. Work and
user observation use distinct purpose slots within a model round; these slots
are not provider retries. A skipped dispatch does not create a synthetic timed
admission. Cancellation and completion use the same slot as task startup.

The source-only turn core/tool event writers, activity writer, and reflection
state/lesson writer assembly are retired. Canonical loop append and atomic
terminal settlement own raw conversation history and canonical Run facts in one
transaction. GET `/chat/runs/{run_id}/projection` renders the existing public
snapshot from canonical Run/events and checkpoint metadata. There is no stored
display projection, mirror hash or POST projection-repair API. A checkpoint
summary may advance between display reads; only the exact checkpoint owner can
admit resume. Lost-ACK terminal resolution retains exact generation, outcome,
usage, event/batch identities and raw/Context evidence, with no display dependency.

Terminal evidence admission reads exact run metadata and its cancellation
marker under the session/execution/run locks once. Settlement consumes those
transaction-owned facts; a root's already-locked marker is its complete
cancellation lineage, while children still validate and lock their ancestors.
Agent model requests reuse the Run's local cancellation, pause, execution-lease
loss and original deadline controls. They do not create a durable per-request
owner, provider WAL or settlement debt. Main and auxiliary calls use the same
transport observations. Offering authorization and durable tool invocation
admission remain mandatory; losing model output on a process crash may require
a user to resend or continue.

The completed stream follows the atomic durable terminal and canonical
conversation commit. After remaining derived consumers and hooks, the owning task
drops its resident context and interaction senders, then drops its process-local
capacity permit. There is no distributed capacity release or expiry repair.
Agent cleanup does not query or retire per-model WAL payloads because Agent
execution no longer produces them.

The Explain Analyze graph is produced only for a root run that explicitly
requested it. Ordinary runs retain canonical Context, raw conversation history,
Run lifecycle/recovery events and real effect receipts. Optional database model,
tool and Context diagnostics use the existing ingestion owner only for explicit
root Explain; ordinary execution and children do not capture duplicate rows or
run a separate diagnostic repair transaction. They do not create the product
graph stream, persist its typed facts, or publish a graph artifact. Resume carries the run's
durable Explain request so recovery cannot accidentally change that capture
policy. Delegated child runs do not inherit the root's Explain request.
Hook DB writes and auxiliary events keep their existing
owners. Removing the unused snapshot-link updater does not remove context
snapshots or their introspection reads. Automatic request/response attribution
requires exact owned capture identities; it must not infer links from the latest
snapshot or event timing.

Explicit context snapshot creation binds its exact owner/session/event in the
snapshot INSERT. A snapshot anchored to an accepted `llm_response` records that
same response identity for introspection; other anchors do not identify a later
response. Within its bounded recent-snapshot window, context trend counts each referenced
response once even when multiple snapshots share it. This does not introduce automatic capture or reconstruct
request identities.

Execution-slice guidance is assembled through the canonical context pipeline.
The retired journal-based resource policy did not control execution capacity;
admitted resource limits and canonical settlement retain their existing owners. Runtime config
and handoff facts reject the retired `budget_policy` field, and pending context
rejects the retired `self_status` kind. Provider output ending with `length`
still receives the terminal truncation marker outside exploratory tasks.

### Isolated process cleanup

Timeout, cancellation and startup failure retain the existing process owner
through cleanup. Leader reaping polls the actual exit status with a fixed
cleanup deadline; it cannot depend solely on a process-exit signal waking an
asynchronous wait. Failure to reap or settle descendants cannot certify a
settled scope. Supervised invocations receive owner cancellation and the
existing settlement grace before any forced helper kill; a forced helper kill
never authorizes a receipt. Abort guards retain supervised provenance while
an owner is handed to a worker, and output pumps use the existing bounded
drain on error as well as timeout. Operation timeouts and sandbox authority
are unchanged.


Server conversation continuation uses the canonical Context admitted for that
Run. An absent head is an empty conversation; neither CSL nor raw transcript
projections are alternate prompt-recovery authorities. The Server no longer
loads, repairs, or persists a second CSL conversation projection. Advisory step
checkpoint state may warm a continuation with canonical history, but cannot
reconstruct same-Run execution custody. Explicit Run resume retains its exact
checkpoint and generation validation.


The production history-work baseline records the canonical Run event watermark,
completion, owner/model correlation and actual provider usage. It no longer
measures a duplicate display frontier or projection lag. Its report contract is
`astra.history_work.production_baseline.v5`; process captures use
`astra.history_work.production_process_capture.v4`. Older report shapes are
rejected rather than interpreted as current evidence.

Ordinary Server Run admission uses process capacity, weighted resident-work
admission, and the selected model/provider's existing authorization. It does not
consult or update the daily `resource_usage` token mirror. Qualified usage is
committed on Run with its canonical terminal. A global daily token quota is not
a Server chat admission guarantee. The resource governor remains the owner of
explicit Session-creation limits; per-turn budgets, provider admission, policy,
approval, and side-effect custody are unchanged.
