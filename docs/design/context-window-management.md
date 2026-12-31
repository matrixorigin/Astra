# Context window management

> Status: target design contract.
> Last updated: 2026-12-29.

Context window management defines how Astra uses finite model context without losing task continuity, provider state, audit-critical facts, or prompt-cache stability.

Unused standalone request and compaction circuit-breaker APIs are retired.
They were not connected to provider forwarding or compaction execution. Active
loop limits and Memoria failure handling remain with their production owners;
this retirement does not change their admission or recovery behavior.

## Request measurement and recoverable overflow

Runtime and pipeline text/JSON estimates use the shared wire estimator. The
Responses inference owner first authorizes and opens route-bound continuation
items and applies the selected reasoning-retention policy. Replay is measured
once instead of adding both canonical content and its private saved wrapper.
Diagnostics separate provider-visible text, tool schemas, opaque reasoning
bytes and transport metadata. Opaque data has no known token conversion. The
runtime records its byte length and leaves its token contribution to the
provider. Request body byte limits remain independent.

Loop admission, model changes and request preparation use the catalog window
minus the resolved output, protocol and summary reserves. A positive operator
cap can reduce that limit. Zero disables only the operator cap. A model with
no usable input is rejected before it can replace the active model. Automatic
routing also preserves the baseline model's effective input budget. The
configured compression threshold applies once to usable input. A warning
starts ten percentage points earlier. A changed output allowance also
changes the input budget, even when the model and raw window stay the same.

History reduction uses the same message token estimator as request preparation.
Reserve the actual system, schema, framing and retrieved memory costs once.
For an unchanged request prefix, automatic preparation adds the local estimate
of appended messages to the measured input, including cache reads and writes.
A failed attempt can protect more history from editing without extending
the prefix covered by the last measurement. Retries still count the unmeasured
suffix. A request with unknown usage keeps the pressure sample for unchanged
history but does not inherit the previous request's accounting or terminal
usage. A handoff without a reliable measured prefix uses the larger of the
local estimate and the applicable measurement until fresh usage arrives.
Rewriting history invalidates the pressure sample
while retaining its accounting record. Run totals track cumulative usage.
A pressure warning records an upward threshold crossing. Cache diagnostics
compare request prefixes to distinguish cache creation from a cache break.

When consecutive measured requests for the same run, agent, offering and
model have identical system and tool prefixes, a drop of at least half
from 16,384 or more cache-read tokens is reported only if new cache writes
cover the missing reads. This diagnostic records counts and leaves the cause
unknown. It adds no request content. Oversized fork snapshots can skip JSON
serialization when the strings alone exceed the byte cap. A later, smaller
history remains eligible for capture.

For Responses auxiliary requests, prefer declared low effort, then explicitly
supported suppression. Without an effort inventory, preserve the model default.
This does not rewrite the user's reasoning choice. When a failed summary is
followed by a reduction, the reduction notice includes a bounded reason, never
the provider body. A history artifact is a recovery source, not a model summary.

Request preparation can omit superseded controls without changing stored
history. Its observations remain available in structured diagnostics. The CLI
keeps those observations out of the transcript. The server reports a summary
as such only when it installs the canonical rewrite. A CLI or TUI attached to a
Server run shows that report, and pressure warnings, as they stream, including
when the turn later fails or is cancelled. The CLI includes confirmed root
history savings and wire reductions in the turn's compression trace.

On same-run reconnect, the CLI keeps the original request snapshot and its
measured token usage. A root reduction first seen during replay marks that
snapshot as compressed, even if the run fails. Replay never creates a missing
snapshot. Warnings, duplicates, child runs and notices after root settlement
add no savings. The Server assigns each user-facing notice a `compaction_id`
before live delivery and persistence. On reconnect the CLI uses the run and
that ID to skip repeats, even when only replay has a journal index. For older servers the CLI uses an available index. An unindexed legacy
notice may repeat. A congested TUI can skip advisories without interrupting
the answer. Stream JSON retains strict delivery.
Plain CLI diagnostics use a bounded stderr queue and
may be dropped if the consumer stalls, preserving answer delivery on stdout.
Summary preparation and
installation use the same mechanically reduced history, keeping references to
duplicate observations and their evidence together. A summary must preserve
the protected suffix and distinguish previous results, their scope and
outstanding gaps from the most recent attempt.

Preparation-time and streamed context-window errors enter the same bounded
request-loop recovery. A rewrite installs only a useful isolated candidate;
stronger tiers may run without submitting an identical failed request. The next
attempt rebuilds and measures the complete request, including preserved runtime
constraints and output reserve. Savings alone do not prove fit. Exhaustion
preserves progress and explains that the protected request must change or use a
larger authorized model. Historical overflow counters never disable a later
request; restored diagnostic history is not retry authority.

## Principles

- Context is a scarce runtime resource.
- Recent transcript is not automatically more important than unresolved constraints.
- Provider/tool state must be compact and structured.
- Compaction must preserve recoverability and attribution.
- Large tool outputs should become artifacts or summaries, not raw prompt bloat.

Server summaries prefer the newest quarter of messages (at least four when
available), budgeting up to a quarter of usable input tokens for that tail.
A completed parallel batch that exceeds this allowance can move into the
summary together. Required user messages, active tool results, authority and
their dependencies remain protected even when they exceed the allowance.

## Explicit session compaction

During a run, an admitted `compress_context` call returns `requested`. The
agent loop coalesces successful requests from the same batch and runs the
existing manual compaction pipeline before the next inference. If ownership
changes before that step, the pending request travels with the execution
checkpoint. The model receives a one-time outcome with estimated savings,
unchanged history, or unavailability. If the optional summary is unavailable,
the task continues under the usual budget and cancellation checks. A request
alone creates no compression audit or rollback entry. Only actual reductions
count toward compressed turns in session and context displays. Multiple
reductions in one user turn count once. Recovery uses the same journal
evidence as the context dump. Session configuration rollback cannot undo a
conversation rewrite or rewind queries, corrections and traces. If a model
immediately repeats an unsuccessful request without other tool work, Astra
skips the redundant manual attempt. Automatic pressure handling stays active.

The CLI command [`/compact`](../reference/slash-commands.md) asks the Server
to reduce the history of an idle, bound Session. An authenticated
`POST /sessions/{session_id}/context:compact` accepts a version 4
`client_action_id`, the selected Offering in `model_selection`, an optional
`requested_model_policy` and an optional `attached_session_cursor`. The CLI
resolves a restored choice or the Server default before sending the action.
A confirmed reduction is attributed to the completed turn in the Server
cursor. When a local journal is attached, the background command appends
one compaction audit after resolving any transport retry. This local audit
is best effort and never causes the Server action to run again.
The route determines the operation. Sending the same
words in chat has no special meaning. The Server accepts no replacement text,
tool grants or client history in this request.

The existing Run admission fence checks the Session, cursor and model. An exact
replay attaches to that Run. Live delivery, reattachment and settled replay
all require an explicit terminal receipt for the bound Run. A closed stream
without that receipt leaves the outcome unconfirmed.
A busy Session, stale attachment or pending
interrupted input must be resolved before a new action. An opening with no text
or images carries the Context grant but does not enter the input recovery index.
A failed compaction can therefore be retried with a new action ID. Interrupted
text and image-only requests still require continuation first. The operation bypasses
the automatic pressure threshold and skips the normal agent loop. It performs
exact deduplication and can request one complete-input summary with tools
disabled. The same dependency and pairing rules govern automatic and manual
rewrites. A short history can qualify. Before inference, the runtime compares
the cost of the removable messages with the mandatory summary headings and
message envelope. It skips inference if even that minimum cannot save tokens
or if only a previous summary could be replaced. The completed replacement
must still reduce the actual history estimate. The existing artifact fallback
requires an authorized reader. No cross-session memory is written.

The terminal receipt carries `context_compaction` with comparable estimates
for conversation history alone. An `applied` response includes the committed
`canonical_context_cursor`, `run_id`, `tokens_before`, `tokens_after` and
`messages_removed`. An `unchanged` result leaves the cursor and generation
intact. Replacing one long message may save tokens without reducing the message
count. The raw transcript stays available. Progress, step events and pipeline
audits use the same compaction kind, including `manual` for explicit requests.
Only the terminal receipt confirms a commit. After a lost response, recover the same action before submitting a
new one.

### Handoff provenance and cost

The trailing summary request belongs to the runtime. The runtime quotes a
single unpaired text request when it fits in 1 KiB after redaction and
quoting. If that request already has a paired answer, the handoff keeps
the model's account of what was completed. Multiple inputs, prior summaries,
long requests and multimodal requests also keep the resolved goal and
exclusions. The original history supplies exact wording.

### Previously answered questions

A successful, uninterrupted run can bind its final text reply to its opening
input by run ID at canonical commit. During compaction, if the final reply is
removed together with the intervening rounds, the opening keeps its exact
text and provenance. The provider sees the question once, as quoted
`[User]` evidence in a `<conversation-history>` block alongside the answer.
Adjacent answered exchanges share one block and one instruction.
A summary, tool, control, ordinary assistant or other raw message stops the
run. The live request, in-run guidance, controls and retained tool groups keep
their existing roles. Unmatched, interrupted, multimodal or legacy turns
without completion evidence do not acquire an inferred answer.

Short answers use `[Assistant]`. The existing summary inference can supply
a one-line `[Assistant Summary]` for a pairable long reply in the spill prefix.
Reply labels and attachment use the same retention mask and run-pairing rules.
A literal assistant label in the summary input suppresses only the colliding
generated label. Only the model summary can supply notes. They must be direct
`[Reply N]` lines in top-level `Current State` paragraphs, so nested inline examples stay in
the global summary. Code samples, quotations, lists and examples in other
sections do not supply notes. Mechanical archive previews skip terminal
answers that already appear in the history block. They still include unpaired
progress updates and tool observations. A missing, ambiguous or oversized
note produces `[Answer omitted]`. Unpaired notes stay in the global summary
without their internal reply indices.

The intent judge and active turn frame can use the nearest retained answer
as a bounded, labeled preview for a follow-up. An omitted answer provides
no preview and ends the search. Only an actual assistant message can serve
as a feedback reference.

Answer text is limited to 160 estimated tokens per reply. Measure both
histories with the summary at its actual position, including the leading
preamble when needed, shared wrappers and escaping. Start with omission markers. Restore replies newest
first, charging an upper bound on the extra tokens each rendered reply adds
over its marker. The total increase must fit both 1/16 of the input budget
and 1,280 tokens. Accept the rewrite only if the resulting request is
strictly smaller than the original.

On repeated compaction, only genuine global summaries use the leading
summary-evidence position. Answered exchanges remain assistant evidence at
their original history position, with a wire-only user preamble when the
first would otherwise be an assistant message. Runtime identifiers stay
out of provider requests.
Compaction makes no additional inference or storage reads for these associations.

The `compaction_summary` trace span reports the trigger pressure, input limit,
history size in messages, elapsed time and measured usage for a pre-turn
summary. The preceding measured request, when available, describes a
different point in time from the trigger, which includes fresh history.
Auxiliary usage is included once in the run total. The model receives
pressure bands so small changes in the estimate do not append another
context snapshot.

## Mechanical rewrite ownership

Canonical history stays in its original JSON representation. Cheap mechanical
compression eliminates only strictly identical tool outputs with typed links to
retained evidence. A disposable request projection also collapses repeated
artifact-backed full results, keeping the earliest complete evidence so later
observations do not rewrite previously sent result bodies. It does not change the
canonical history, skip tool execution, or add persistence. Request-local cleanup
also removes superseded inactive runtime controls using the existing authority
and dependency rules; expired
mailbox and child-result frames remain evidence. Pressure does not authorize
clipping unique tool results or
deleting completed rounds behind a fixed marker. Semantic summaries and the
existing durable context-history artifact owner replace history; request-time
and final-wire fallback preserve unique evidence when those owners cannot make
a useful replacement.

Before assembly, the fallback system prompt estimate is bounded by half the
usable input budget when that budget is known. This keeps a fixed allowance
for optional catalogs from forcing a summary on short histories. Tool selection,
pre-turn pressure and introspection use the same estimate. Measured prompt
cost, schema cost and history are counted in full. The final request still
has to fit the provider's input budget.

### Recovery after a semantic summary

Manual, pre-turn and request-time summaries use the same session history reader.
The model supplies the topic guide, including decision rationale, corrections,
temporary exceptions, confirmed actions and pending work. The runtime reuses
an admitted immutable manifest when it covers the removed prefix. Otherwise,
if the session store is available and the replacement fits, the runtime can
save one bounded public snapshot with a two-second timeout within the
execution deadline. A new recovery link requires an admitted reader and
room in the summary. Saving the snapshot alone grants no read access.
Ordinary turns perform no archive queries or additional inference.

The source includes the preceding summary. A linked summary replaces the
old reference list with the latest source and, when the budget allows, one
shortcut to the earliest linked snapshot. The shortcut comes from an earlier
summary footer and needs no separate archive read or write. Use it for early
evidence. For intermediate details follow the latest source back through
earlier summaries with authorized, paged `introspect` reads. Each read checks the
current owner and session. Historical approvals cannot authorize actions.
The provider view shortens links from canonical summaries to
`artifact://session/context-history/ref-<16 hex digits>`. The reference is
derived from the full URI. Before tool policy and deduplication, the runtime
resolves it against the current conversation's summary links. Missing or
ambiguous references fail closed. Stored summaries, request-only links and
pagination cursors retain full identifiers. No lookup table is persisted.

Check current run and tool records before acting on an old receipt. Report gaps
when a read fails and avoid repeating actions to reconstruct a result.

If the reader, storage or link budget is unavailable, a useful summary can
still carry the previous references. Details omitted from that summary may
be unrecoverable. Memoria is independent of this path. The stable system
prefix is unchanged. The summary and recovery guidance use the existing
history and volatile context placements.

### Artifact fallback under pressure

The pre-turn owner uses the session-scoped database history artifact and its
admitted introspection reader. Server-local per-tool microcompaction files are
not a canonical cross-instance recovery contract. Automatic artifact storage requires
remaining pressure after exact deduplication and must succeed before
replacement; ordinary low-pressure turns add no database work. A typed provider
context-window rejection also reaches this same artifact owner when exact dedup
cannot make progress. Both request-preparation and streaming failures use the
existing bounded retry, canonical permit and current reader admission. Failed
or cancelled salvage preserves the selected provider error and the live source;
a late stored snapshot is evidence, not proof of rollback. The artifact
stores the complete public history snapshot, including retained targets of
typed duplicate references, so a later summary cannot strand earlier evidence.
It uses the existing bounded artifact format and reader authorization.
The public transcript omits typed advisory context and feedback snapshots.
Canonical history and summary inputs keep those frames. The public view retains
human messages, tool evidence and required controls. The ledger retains internal
tool run IDs. Plain tool results omit that field in the public view, while
artifact descriptors keep their run binding. Check visible user messages for
corrections first, since a snapshot can predate them. Its byte offsets refer
to the serialized public transcript. The first page distinguishes a later
user turn from an incomplete message when it stops after a tool result.
For large manifests the first page can list up to eight distinct tool names
from the snapshot. This index excludes linked history and is omitted if the
complete list would exceed its bounds. It requires no extra history reads.

History reads return at most 16 KiB of transcript per page, even when callers
request more. Follow the returned UTF-8 byte offset or use `find` to locate
specific evidence without loading the entire transcript. A literal search
returns up to 2 KiB by default, including a short prefix before the match
so that a status stays with its subject.
For long transcripts, an initial sequential read that already contains tool
results can stop before the next user request or an incomplete message.
An initial page can stop at an earlier history link. The adjacent earliest
link stays on the same page when it fits. Follow the link for older
evidence or continue from the returned offset for subsequent bytes.
If summary, storage or reader authority
is unavailable, history remains intact and the existing context-window error
reports that the request cannot fit.

The current tool batch settles before the next preparation performs pressure
recovery: exact deduplication, optional semantic summary, then durable artifact
storage, with a fresh pressure estimate between steps. There is no post-response
compaction branch that can abandon selected calls. A physical input measurement
floors pressure until an actual history replacement or model/reasoning change;
a new primary attempt must provide its own sample. Rewriting history invalidates
that floor without changing raw or cumulative usage. No projection calibration,
extra SQL, saved schema, or additional history hash belongs to this decision.

After a replacement, the local estimate may omit opaque provider input. A
subsequent typed context-window rejection uses bounded recovery; unavailable
summary/reader/storage can still produce a truthful terminal error. This
graceful wind-down rail is not a strict provider quota or a proof of physical fit.

For cache-capable runtime requests, adaptive optimization keeps full current
tool schemas across pressure tiers. Genuine authority changes still apply
immediately; uncached and explicit-limit callers retain pruning. Historical
summaries use the existing assistant evidence projection, preserving the stable
system prefix. A leading summary reuses the auxiliary summarizer's wire-only
historical-evidence user preamble for strict provider message ordering; it never
becomes canonical human history. These request-shape contracts do not guarantee
provider cache hits.

A rewrite prepares one isolated candidate and installs it only after useful
progress. Callers do not clone the result back into a temporary and then return
another copy. The canonical commit, bounded request retry limits and durable
artifact-write-before-install ordering remain with their existing owners.
Futile-compaction counts are diagnostic; they do not disable future requests. Estimated savings include new boundary and
metadata costs; they are not provider-reported token usage.

Automatic summary compaction is required turn-continuation work and uses the
normal inference admission path. The latest provider input measurement informs
the next pressure check until history is replaced, including when local text
estimates omit opaque provider state. A successful summary can replace completed tool rounds within a long
human turn, while preserving user messages, active runtime controls, and the
latest unfinished tool continuation. Old provider continuation items leave
with their summarized rounds; retained rounds keep their original binding.

Active runtime authority and its real human anchor remain in their original
order. Under pressure, older completed tool rounds within that same human turn
may be compacted while active controls and their immediate dependencies remain
intact. Provider user-role tool-result envelopes do not start a new human turn
or expire authority; an expired control must not become active after its expiry
witness is removed. Invalid or unanchored authority is retained conservatively.
An incomplete tool group retains minimal evidence of the unknown result across
canonical projection and compaction. It blocks another model request until a
new human turn; unmatched calls and internal evidence are never sent upstream.
If required context alone exceeds the window, the result remains truthfully
over budget; compaction cannot delete controls to manufacture progress. Tool-call identities,
opaque extension fields, ordered non-text blocks and artifact recovery handles
survive every mechanical path. A no-op cannot silently normalize these fields.
Each physical provider retry is measured again after appending its retry
control and any replayable response. Request-local compaction preserves that
pair. Only an output-cap control explicitly marked `has_partial_response=false`
can stand alone with its human input anchor. If required input alone cannot
fit, the request fails without installing a partial rewrite.

Typed duplicate-output dependencies survive canonical commit and continuation
restore. The shared validator checks unique invocation identity and
original result attribution before the canonical projection removes incidental
metadata; malformed or mismatched links cannot acquire authority through that
projection. Provider requests still strip this internal bookkeeping.

## Repeated pre-turn summaries

The loop warns the model after two consecutive pre-turn summaries without
progress and interrupts after three with `compaction_convergence_stopped`.
Request assembly and turn preparation can cross both thresholds between
provider calls. In that case, the next request carries the warning and the
loop gives the model one chance to respond before enforcing the stop.
The warning stays pending across failed request preparation until a provider
attempt produces an assistant decision. Applying new user guidance clears
the previous objective's warning and counters. Other budget advisories and
child results remain pending. Existing overflow retry limits, deadlines and
round limits still apply.

New user guidance, confirmed workspace changes and newly delivered evidence
can reset stagnation. A visible artifact preview counts only for its displayed
content. A new recovery handle adds no evidence and a preview cannot establish
a complete read. For each immutable artifact and literal search, the loop
tracks the byte intervals delivered across cursors. Extending a page or
filling a gap adds evidence. Moving the search start to return the same hit
or searching a suffix already known to have no match does not. When a retry
produces the same bytes in the same run for the same operation, its new handle
shares that coverage. Each read still requires its own verified handle.
Changing a wait policy or byte limit alone adds no evidence. For a paged
task result, the returned end cursor and sanitized page length locate the
delivered bytes. Implicit and explicit reads with returned cursors share
coverage. If capture is incomplete, the cursorless recent tail and the
retained file have independent coverage, even after the task finishes.
A live fanout group exposes one document per revision.
Changing the window cannot add or remove slots from that document.

Aggregate and individual child reads share coverage for each slot and report
version. Exact tool-outcome reads track the selected child invocation and
returned byte ranges. Moving a cursor within covered bytes does not reset
the guard. Filling a gap or extending coverage does, even if the new bytes
repeat earlier text. This accounting does not acknowledge result collection
or certify a child's completion.

Live stdout and stderr are clipped separately. The CLI records each skipped
prefix in the combined display so a visible stderr tail cannot cover unseen
stdout. The runtime maps visible ranges through these gaps and excludes
the hidden middle of a preview. Alternating two old pages adds no evidence.

Live and retained searches use the resolved task ID and exact search literal
as their progress key. Whitespace in the literal remains significant.
Changing the context width or byte limit alone adds no evidence. Searches
count all matches but track only displayed line bodies and context, separately
for stdout and stderr. The CLI encodes their positions
as gaps from the preceding span in each sanitized stream and in the rendered
page. The runtime excludes bytes hidden by its final preview before merging
coverage. A rolling match outside the page cannot reset coverage of a visible
stream. A new visible context line counts even if the match count stays fixed.
The runtime drops the per-line coordinates after settling the round. Only
merged coverage is needed for later comparisons. These coordinates do not
enter the prompt, session journal or retry key.
Exact retry arguments still include the requested context width.

New output, a changed task revision, a task transition or a new child
report can advance the investigation.
Poll timestamps and unavailable inspections do not. For an unchanged Bash
result the display label, timeout, yield time and cache bypass flag do not
reset stagnation. The command, working directory and other inputs still
distinguish observations. Retry decisions keep the exact arguments.
An interrupted, failed or cancelled child can leave useful findings. A
successful read of new findings counts as progress while the child outcome
stays incomplete. A first notification with only a retrieval reference gets
one chance to reach the model. The reference and its replay add no progress.
For a long direct child report, the displayed child identity, outcome and
sanitized beginning and end of the report count. The preview keeps a bounded
stop reason and error detail when they fit alongside the report and any
user cancellation instruction. A change confined to
the omitted middle, the duration or the status fingerprint adds no evidence.
The preview cannot acknowledge collection or satisfy a complete read.
Oversized child lists keep a bounded JSON preview of complete control rows.
Only the displayed children contribute evidence. The original list, including
descriptions and activity, remains available through the result artifact.
Large task lists sample both ends of the ordinary tasks and recoverable
fanout groups separately. When the controls at both ends fit, they take
priority over display attributes such as the command and title. This keeps
task IDs, status and output previews available even for long commands.
Elapsed and inactivity durations do not count as evidence, but the appearance
of an inactivity warning does. For a stable task snapshot the loop tracks
the visible slices of the sanitized log. A larger request can switch from
an inline result to a shorter preview and still expose a new tail. The
omitted middle remains unseen. Only the renderer's omission marker is
excluded from comparison. Identical-looking text inside a log remains evidence.
Five summaries without a workspace change can prompt a reminder but never
stop a productive read-only investigation on their own.

## Budget zones

| Zone | Purpose |
| --- | --- |
| Stable contract | System rules, tool protocol, provider decision schema. |
| Active objective | Current user goal and constraints. |
| Runtime state | run/task/provider/sync state. |
| Relevant history | compressed transcript and unresolved decisions. |
| Retrieved memory | bounded cross-session facts. |
| Tool evidence | selected result summaries and artifact refs. |
| Reflection | strategy and uncertainty when allowed. |

## Eviction priority

Prefer evicting:

1. duplicated assistant phrasing;
2. stale intermediate tool output;
3. resolved subtask details;
4. low-confidence memory;
5. old verbose reasoning summaries;
6. raw data already stored as artifact.

Preserve:

- active objective;
- user constraints;
- pending tasks;
- blocked/degraded reasons;
- provider bindings;
- safety constraints;
- artifact references;
- decisions that affect future correctness.

## Compaction output

Accepted history summaries carry a versioned `_astra_history_summary` marker
through canonical replacement and continuation restore. They retain their
existing system storage role, but the shared summary input projection passes
them as historical evidence: assistant context in the shared complete-input
summary request. Inline requests precede that assistant evidence with an auxiliary user task preamble, preserving the
user-first conversation shape required by providers such as Bedrock Nova,
including after resume. The preamble is never persisted as
human conversation history. Stable instructions and
runtime-owned controls never qualify as historical summaries. Resume also
recognizes the exact pre-marker compaction envelopes already persisted by Astra.
Both summary prompts ask for verified findings with their supporting evidence,
the revision or scope checked when known, open questions and the next useful
step. A handoff needs the required Markdown headings and body text with
at least one letter or number in any language. Code examples count as body
text. Headings, formatting and comments alone cannot replace evidence.
The local artifact synopsis lists file
operation targets. The paired result is the evidence of an actual change. Summary
requests use the complete supported public history, without ordinary message
excerpt caps. A context-limit rejection returns without retrying on a
history with dropped rounds. An unsupported or omitted semantic row cannot be
certified by a successful partial-input summary. Successful summaries carry
forward typed history-summary artifact handles deterministically; the model
does not have to reproduce those handles. Artifact spills also retain prior
summary evidence and recovery handles; the existing net token reduction check still
decides whether the candidate can replace history. This is an input continuity
contract, not a guarantee of a model's semantic fidelity.

Successful request-time summaries also become the loop's canonical working set
when the summary plus bounded history saves estimated tokens. The existing
rewrite proof and existing Run checkpoint or terminal Context commit own this
transition; no separate
summary cache, memory write or checkpoint table is involved. Later pipeline and
pre-turn pressure measurements therefore see the accepted representation plus
newly appended history, rather than repeatedly summarizing the original input.
An unchanged or still-fitting working set performs no further summary inference;
new history that requires actual compaction can produce the next generation.
Summary inference is independent of optional Memoria retrieval. It runs only
when enabled, history exceeds the concrete budget and a useful replacement is
possible. A summary is never clipped after validation; an oversized or
non-reducing result leaves the source unchanged.

Acceptance requires a valid admitted canonical rewrite permit and input matching
either the exact canonical source or the shared pipeline's validated
provider-placement projection. If that projection re-homed append-only
authority, its active human-anchored suffix must survive unchanged and is restored
in canonical history. A stale/unrecognized projection, invalid tool pairing,
non-reducing candidate, failed summary or cancelled in-flight operation cannot
install a replacement. Request-local exact-duplicate elimination and final wire
budget validation remain available; they cannot discard uncovered evidence to
manufacture a fit. On the first canonical turn without an admitted rewrite proof, a successful summary stays request-local and preserves the
existing provider WAL prefix. Prior summary generations are consumed as evidence
and replaced by the accepted summary, not accumulated. Resume uses the ordinary
canonical continuation path and retains that summary without another inference.

Exact-output deduplication is distinct from deciding that an observation is
obsolete. A repeated path, tool name or read argument does not prove equal
content: files can change, ranges can differ and providers can change ownership.
The shared compaction layer may reference another result only when the complete
call name, arguments, plain-text output and result metadata match. Provider and
canonical invocation IDs identify separate calls, not different observations.
When results carry artifact descriptors, both descriptors must be bound to their
own call and run, identify identical bytes, and the retained full result must
match those bytes. Final request assembly projects both plain-text and
artifact-backed duplicates at every pressure tier. The over-budget pass uses
the same projection before sizing a summary. Crossing the budget therefore
does not switch earlier observations between full text and references.
Request-local projection retains the first full result and
derives reference identity and savings from the existing prefix, including for
anchorless restored histories. This projection does not rewrite earlier results
on retries or later messages. Canonical rewrites still require their authority
anchors. Provider-visible references always include the provider call ID and
its occurrence through the retained result. If a link no longer resolves on
restore, report the missing evidence and retain the source's identity-bound
artifact handle when one exists; normal reader authorization still applies.
Each call/result pair is retained; the runtime never merges executions or
upgrades their outcome. Ambiguous IDs, structured/array
payloads and already-compacted output are not candidates. A reference must save
both bytes and estimated tokens. Budget truncation does not infer tool semantics
from names or output prose. The mechanical pipeline records this as `duplicate_tool_output_elimination`
in its existing outcome and compaction event. Savings are estimates; this is
not a semantic read-equivalence claim.

A compaction should produce:

```text
summary
open_questions
active_constraints
completed_work
pending_tasks
provider_state
sync_state
artifact_refs
risk_notes
```

These are outputs of actual context rewriting, not a generic completion message
written after a database scan. Per-call manifests can share `post_compaction`
across several model calls; neither their count nor a scan of all session state
certifies a rewrite. Verify preservation at the canonical rewrite boundary.

## Prompt cache interaction

Compaction should update dynamic blocks without changing stable contract sections unless the agent contract actually changed.

Successful completion is not a compaction boundary. Canonical terminal commits
retain complete tool call/result groups, including selected deferred contracts,
just as interrupted turns do. New turns restore this canonical history, not the
display-only user/answer pairs. The shared context optimizer owns pressure-based
eviction; a verified compaction rewrite is the only authority to replace an
admitted prefix. A resumed assistant/tool suffix may continue the existing user
turn without copying or rewriting its immutable prefix. Checkpoints restore
runtime metadata, but do not substitute for the canonical commit in regression
tests of cross-turn continuity.

The latest human request remains in canonical history even after many tool
rounds. Runtime focus guidance contains a bounded rule, not copied current/prior
requests or a second `active_goal` representation. This keeps constraints intact
without multiplying large inputs after the budget pass; telemetry owns turn and
round identity independently of the prompt's focus instruction.

## Context snapshot evidence

`ContextAssemblyTrace.history` describes observed CLI admission input before
Server-side request assembly. `null` means unobserved; an object with an empty
`turns_retained` list and `total_tokens: 0` means observed empty input. Group
ordinals are local input ordinals, not canonical session-turn identities.
`total_tokens` is an estimate of that observed slice.

This snapshot supplies no pre/post compaction ratio, affected-turn list or
pipeline-stage history. Runtime compaction events, step facts and audit remain
their owners. A positive compression-trigger flag is evidence of a trigger,
not a reconstruction of the rewrite. Session marker lists identify turns with
recorded markers; they do not count all compactions or prove absence.

For a known context-history or tool-result handle, `introspect(artifact=…, find=…)`
locates the first case-sensitive literal at or after the byte offset.
The window can include up to 256 bytes before the match, capped at a quarter
of the page. It starts no earlier than the requested offset and prioritizes
fitting the literal. The literal is limited to 256 UTF-8 bytes. Search uses
the same authorized content as paging. Tool results are searched during
digest verification.
A default history search normally returns up to 2 KiB. When searching from
the beginning, a match in the opening turn can include its tool results up
to the ordinary 8 KiB page limit. An explicit byte budget still applies.
Use the original message or tool result for exact values. Generated summaries
can misquote them.
A miss applies only to that artifact. Continue with the returned offset and omit
`find`. Explain artifacts support paging only.
