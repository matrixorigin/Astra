# Background work user journey

Status: target journey contract; launch and observation behavior does not by
itself establish full asynchronous request settlement.

Background execution is a presentation and scheduling choice. It is not
permission for a parent objective to forget its children, report unobserved
results, or require the user to remember how to resume orchestration.

## Product invariant

One user request remains one work unit until the runtime reaches one of these
honest outcomes:

1. an answer grounded in the terminal child results;
2. a visible, actionable wait such as approval, user input, or executor
   reconnect;
3. an explicit user-owned background handoff with a durable result reference;
4. a visible failure, interruption, or cancellation with recoverable state.

The model is never the authority for whether a child started, is still
running, or completed. Those facts come from the runtime projection.

This document separates the public launch/observation contract from the
remaining journey obligations. A passing schema test or a handler returning
`launched` does not validate parent-idle continuation, request settlement,
restart recovery, or cross-surface delivery. Those behaviors require the
runtime and end-to-end evidence described under Verification gates before
they can be claimed as supported.

## Current local shell execution contract

The selected CLI/User Runner executor owns a shell invocation from launch to
settlement. Foreground and background waits share its task id, process, original
deadline, cancellation endpoint, capture and workspace custody. Ctrl+B, an
accepted parent instruction, or an explicit `yield_time_ms` releases a
foreground wait. Without these, a non-interactive call waits for completion;
`stdin=true` returns a task id immediately when no yield time is specified.
No process/pipes are adopted by the TUI and no new invocation
is launched. A surface without a retained shell task owner waits for the
command to finish; independently owned agent/fanout controls can remain available. Ordinary
composer input still addresses the parent. Capability introspection reports
`shell_task_controls` separately from agent and fanout task controls.

A failed inference ends the current run and closes admission for new Edge
calls. Astra cancels and drains active invocations, including pending input
prompts. Jobs whose task handles have already been returned keep running
under their existing deadlines, even during another callback. Check their
status with `/tasks` or `task_output` before starting another copy. The launch
scope also stops on explicit cancellation, policy denial, contract violation
or exhaustion of execution budgets or resources. A provider rejection,
including billing and authentication errors, ends only the foreground work.

An explicit provider error without a more specific classification is recorded
as `provider_failure`. It preserves partial progress for continuation and
does not authorize automatic replay. The request ID and sanitized stream
reason remain available for diagnosis. Live and reconnected clients use the
same validated root-run tool receipt on failure. A receipt must match the
run and its execution generation. Without a complete receipt, local tool
observations remain a lower bound. A successful child launch counts as a
tool result and does not imply that the child completed. When a failed turn
loses live confirmation of agent status, the TUI points to `/agent` for
the retained output and latest status.

When reconnecting to a failed run, the CLI replaces the disconnect diagnosis
with the confirmed terminal cause. The error journal retains only the bounded
provider metadata projection. The CLI offers `/model` as an option and
never infers retry intent from consecutive user messages.

After a failure, `/session status details` shows the last turn's local
model and tool diagnostics without another model call. In a server-backed
session, a user can also ask why the last run stopped. The model can query
`introspect` with `explain.target=previous` for the preceding root run, or
select a specific run by ID. Ordinary runs expose the safe terminal fields
without requiring an Explain capture. This query is on demand. No failure
summary is added to the system prompt. If the provider remains unavailable,
the local command still works with the retained last-turn record.

Retaining output for a completed foreground command does not turn it into a
background task or create a second completion notification. The task panel
orders its bounded retained history by active work, actionable results and
then settled history, newest first within each group. Failure notification and
model-delivery attention remain independent; viewing a row acknowledges neither.
Every retained output remains selectable. Stable event times and dimmed history
separate old failures from current work without another registry. After a
turn ends, later background results are shown to the user and carried into the
next user input without automatically starting another model turn. Results that
arrive while a turn is active remain available at its next model boundary.
A terminal shell observation returned by `task_output` carries the same
lifecycle revision as the local task registry, independently of output bytes.
Once delivery is acknowledged, the TUI still displays the event but does not
send its preview again, even if it was queued before the acknowledgement.
A missing handle or a wait timeout is not a delivery acknowledgement.

On the first turn, shell and local agent history follow the session identity
accepted by the active turn. Binding flushes any pending shell history without
waiting for the assistant to finish. A genuinely unbound, unsettled shell
still triggers a warning. A later conflicting identity cannot redirect writes.

`task_output` returns a structured observation with separate task status,
terminal flag, output and available execution facts. An observation can
succeed even when the task fails. For a normal command exit, successful reads
return the requested bytes and exit facts without replaying the notification
preview in each window. The model receives the sanitized page and its cursor
together when they fit the requested window (8 KiB by default, up to 64 KiB)
plus 8 KiB for framing, subject to the tool and round budgets. Larger encoded
results retain the normal bounded preview and recovery path.
A failed read can still report the owner's failure
summary. A truncated preview is distinct from an incomplete capture.
Literal searches preserve leading and trailing spaces in a nonblank,
single-line pattern. They search the redacted output, reserve space for
the match before optional context and count matching lines across both
streams even when the returned page is truncated. Searches use the same JSON
observation as reads, including available execution facts even for zero
matches. `matching_lines` counts matches in the searchable scope. `truncated`
describes the returned excerpt. Live or incomplete capture notes and stream
warnings stay outside the output byte budget.
Shell output windows and literal searches omit the task title, which can
contain the original command. The local task panel and `task_list`
provide task labels. The tool observes a bounded snapshot or waits for a
terminal event. Independent observations may run concurrently. Input,
cancellation and approval boundaries preserve ordering. Ordinary completion
waits return status on timeout and leave the task running. For interactive
shells or explicit tail requests, the CLI can also sample recent output
within the remaining wait budget. A separate snapshot can still read
progress without consuming it.

Short observation waits can be shorter than the time needed to deliver a
request to the CLI. The Server allows up to five seconds for dispatch when
the run has room, keeping the requested wait and receipt reserve separate.
The CLI still applies the original wait cap and absolute cutoff. Queueing,
replay and cancellation cannot extend the run deadline or restart the task.

An execution timeout ends the command's budget. Omitting Bash `timeout`
uses the same command-class default at admission and execution, subject to
resource limits. An explicit timeout overrides that default. Yielding and
waiting do not extend it. A confirmed command timeout is reported separately
from uncertain process cleanup and partial capture.
For completion, use `block=true` or `timeout_ms`. For an immediate snapshot,
omit both or set `block=false`. A successful read can report a failed task,
an unknown outcome or unconfirmed cleanup. For interactive shells, a live
activity preview defaults to 1 KiB. Explicit windows and completed output
retain their ordinary budgets. A timeout waiting for a newer revision
returns the status and revision without repeating the old output.
For interactive shells, `wake_on_output=true` also wakes the
bounded wait for output. Pass the last live snapshot's `output_revision` as
`after_output_revision` to wait for subsequent activity; without it, existing
output returns immediately. The revision is an activity signal, not a byte
cursor, and a concurrent write can result in a repeated snapshot. A live shell snapshot gives stdout and stderr separate bounded
tails and has no stable pagination cursor; the tails do not imply ordering
between streams. After completion, retained captured text can be paginated when
the caller has permission and the bounded text projection can represent it.
After the capture quota is reached, the bounded live tail continues to show
recent output, but bytes beyond the quota are unavailable for later pagination.
An ambiguous credential or private-key prefix may be withheld from the
model-facing live view; this is indicated in the snapshot. In the local task
panel, `V` opens a bounded local-only output view even when stdin is closed;
`R` refreshes it. The separate input view also shows a local-only tail. Raw
tails and private capture paths are not sent to the model. One-shot clients
without a bidirectional user channel cannot resolve withheld output through
an interactive handoff; they must wait for more output or report the limit.
Live previews use a bounded incremental safe projection of each stream;
live searches cover only that recent projection and say so. After settlement,
search and pagination use the captured files. A timed-out or cancelled observation
leaves the command running. `task_input` writes only to a task launched with
`stdin=true`; default stdin is closed. Input writes, closing stdin and stop
requests are acknowledged separately from observed terminal execution. The task
panel offers input only when the task supports it. Input arriving during process
startup waits for stdin within the same deadline. A timeout or cancellation
before submission is reported as not sent; after submission, missing
acknowledgement is unconfirmed and is not automatically retried. Agent mailboxes
and native collaborator steering keep their existing protocols and identities.

Ordinary local shell tasks do not hold a workspace-wide exclusive lock for
their lifetime. Independent sessions can therefore use the same workspace;
as with external editors, users must coordinate overlapping writes and worktree
removal. No automatic shell-effect attribution or source rollback is promised.

Capture and queues are bounded. Each executor admits at most 32 simultaneous
shell tasks, with a 50 MiB capture limit per task and 256 MiB retained terminal
capture budget. The ordinary terminal history retains up to 32 completed and
32 failed tasks. Background tasks and truncated foreground outputs share
each status budget equally when full, borrowing unused slots and keeping the
most recently completed results in each group. A foreground capture remains readable through
`task_output` while retained without appearing as a background launch.
Unobserved unknown outcomes retain their output within the
shared capture budget; admission applies backpressure when that budget is full.
Each retained private capture pins two reader handles. Restored
references remain read-only and cannot authorize deleting user files. Slow consumers
retain terminal notifications under bounded launch backpressure. The existing
safe-output cache has a 64 MiB text budget and a bounded entry count. Cached
reads bypass cold scan admission; small and large cold scans have separate
bounded capacity. Live output is projected incrementally; historical reads
use the retained capture. Private captures are removed when their
session owner closes; a restored task can report a saved terminal status but not
reconstruct its private output. A task whose previous owner was lost is
unavailable to this executor; this does not prove its process stopped or its
effects were rolled back. Bash does not publish output files in the workspace
unless the command itself requests them.
Private cleanup uses the original directory handle; tasks in one namespace
share that handle. A failed eviction keeps its owner for retry, and a full
retention budget applies backpressure rather than dropping cleanup ownership.
The task footer flags ordinary terminal failures until their notification is
shown to the user. Model delivery is tracked independently. An
inspection acknowledges the terminal fact, not necessarily every output byte;
partial and unavailable output are explicitly marked, and retained output can
expire. It separately
flags an unknown execution or unconfirmed cleanup. Displaying a notification
alone does not prove model delivery or settle an unknown outcome. If a session
is restored before the terminal result
was observed, the failure may be shown again with its earlier delivery marked
as unknown. When the workspace save succeeds, its bounded projection retains
unobserved unknown outcomes or unconfirmed cleanup across session restoration;
it does not recreate a process handle or a private capture. The
task list describes retained history; a missing task does not establish whether
it ran or caused effects. Unobserved unknown outcomes stay retained. Once their
facts reach the model, these records use the same bounded history as ordinary
results; expiry does not settle their execution or cleanup. Known terminal
history is bounded and may expire under pressure before an undelivered
notification can be restored. A
failed save is reported to the user and may leave older facts on disk.
Observed output may be reclaimed independently of unresolved facts. The shell
concurrency limit counts live tasks separately from retained unconfirmed facts.
The tool ledger distinguishes a delivered unknown outcome from a missing
response: the former closes delivery accounting without asserting what ran,
while the latter remains unresolved. A later exact inspection can still provide
new execution evidence.
The existing session workspace retains unobserved facts across restart. If their
bounded per-session limit is reached, inspecting existing results with
`task_list` and `task_output` releases observation backpressure in the same
session. Acknowledgement proves delivery, not successful execution or cleanup.
A failed workspace write warns the user and is retried on a later submission.
Output chunks do not trigger model calls, and local waits perform no periodic SQL. A restored
plain-shell projection can expose saved output but cannot recreate a lost
process handle. Weak process-group cleanup never certifies authoritative
workspace settlement. These limits are not a claim that one workspace or one
executor can run 1,000 physical commands concurrently.

Repeated observations remain legal within ordinary run budgets. An unchanged
status is a fact for the model, not permission for the application to synthesize
a final answer or declare the user's objective complete.

## Default journey: parent-owned concurrent child

`agent.spawn` accepts one child and promptly returns a `launched` receipt with
its runtime-generated `agent_id` once execution ownership is established.
The parent continues independent work while the child runs; no mode flag or
Ctrl+B is needed. The receipt proves launch, not completion. Before relying
on the child's work, the parent needs its terminal outcome. A launch receipt
or the parent's own final prose cannot establish that outcome.

The public actions have separate purposes on both CLI and Server:

| Action | Inputs | Observation contract |
| --- | --- | --- |
| `agent.spawn` | non-empty `description` and `prompt` | Launch one child and return its receipt while the parent continues. |
| `agent.list` | optional exact returned `agent_id` | Read-only in-memory status of this agent's direct owned children in the current session. No database query, terminal wait, or result collection. |
| `agent.get_result` | exact returned `agent_id` | Collect the child outcome when needed, including after an ordinary spawn. It may briefly wait or reconcile durable state. |

Each call uses the corresponding `action` value. A spawn `name` is a mailbox
label, not an identity for status filtering or result collection. `list` covers
live children and a bounded recent-terminal cache for the same parent agent,
including across its turns in the same session. It does not enumerate peers'
children, all descendants, durable Work, or complete historical runs. Its
`coverage: "in_memory"` and observation timestamp describe that limited view.
When a list is too large to display, the preview marks `truncated: true`
and keeps whole child status records in snapshot order. `agents_omitted` counts
hidden rows. A zero count means all child statuses fit, though the preview
can still omit descriptions and the observation time. The full snapshot uses
the existing tool-result recovery permissions. An absent, evicted or omitted
child has unknown status. Keep any earlier terminal notices.

Status inspection neither stops a child nor consumes its result. `get_result`
and fanout `get_results` read snapshots without waiting for running children.
Durable reconciliation may still require I/O.
A long direct report can appear as a preview with a child ID, run ID,
`status`, `result_head` and `result_tail`. The child status describes how the
child stopped. The preview always has `incomplete: true`, even when the child
completed. Use the tool-result artifact for the full text. Displaying a
preview does not mark the report collected. If the first notification has
only a reference, use the supplied `get_result` action to read the findings.

For recoverable fanout groups in `task_list`, `count` covers the full set.
`visible` counts the groups shown in that view. When groups are omitted,
`hidden` includes omissions from both the CLI limit and the preview budget.
A live slot has no collection receipt and does not count as a terminal failure.
Use `agent.wait` when no independent work remains.

The full journey additionally requires semantic child messages and terminal
outcomes to be shown promptly with their child identity and delivered to the
parent at the next safe model boundary. Notifications must not interrupt an
executing side effect or start one model call per progress event. If the parent
becomes idle with an active child, the intended contract keeps the request
nonterminal and permits at most one serialized continuation for a later child
result. Failed continuation must preserve the result without rerunning the
child. A user cancellation must close descendant admission and converge the
child tree; an ordinary parent status answer must not cancel it. These are
verification obligations, not guarantees established by launch/list support.

An empty parent response while a direct child or requested reply is outstanding
uses that same input wait. It must not spend the bounded empty-final-answer
recovery or enter text-only synthesis before the required input is available.
Once the child result is delivered, an empty synthesis response retains the
ordinary one-retry contract within the existing execution budget.

The launch mode is not an authority change. It preserves the same admitted
model, tool permissions, execution deadline, lineage, and cancellation owner
that a joined child would have. Explicit background handoff below transfers
presentation and continuation ownership; it is not needed for parent/child
concurrency. Launching does not reset or extend the inherited wall-clock
budget, bypass insufficient-deadline admission, or widen the child's tool
allowlist or provider access. Deadline and permission authority remain with
[multi-agent runtime](multi-agent-runtime.md) and
[safety and permissions](safety-and-permissions.md).

## Fixed-group journey: structured fan-in

`agent_fanout.start` retains atomic foreground fan-in. Foreground describes
the logical relationship to the parent, not whether the terminal UI can
process input.

```text
accepted -> dispatching -> running children -> fan-in -> synthesizing -> answered
                                |                 |
                                |                 +-> partial terminal result
                                +-> actionable wait -> resumed or explicitly stopped
```

The runtime launches group slots concurrently and keeps the client
interactive. It emits deterministic lifecycle projections while the parent
tool call waits. It does not call the parent model merely because a slot
started, emitted progress, or completed before its siblings. After the whole
group settles, the canonical bounded aggregate becomes one tool result and
the parent gets one synthesis boundary.

This gives the user the clarity of synchronous waiting without freezing the
UI or serializing the children.

## Explicit background handoff

The shell handoff receipt gives the model the running task ID. A final answer
ends the current turn while the shell can keep running. When the current request
needs the result, the model can observe the exact task or wait within the
existing bounds with `task_output`.

For shell commands, the supported control releases the foreground wait as
described above. The following fanout handoff remains a target journey. The
user may move foreground work to the background. In the terminal this is
an explicit control such as Ctrl+B; other clients may expose the same typed
control. This changes ownership for a foreground fanout or other work that is
still awaiting a joined result; ordinary single-child concurrency needs no
handoff.

```text
running foreground -> handoff accepted -> running detached -> result ready
                                                   |              |
                                                   |              +-> one continuation lease
                                                   +-> needs attention / failed
```

A handoff is complete only after the runtime returns a stable work-unit id and
the UI confirms where status and output can be found. Individual child events
update the task projection but do not each start analysis. Terminal fanout
causes at most one continuation attempt for the group version.

Detached continuation must be durable and idempotent before it is made the
default anywhere. Its authority tuple is `(session_id, group_id,
terminal_version)`. Acquiring the continuation lease, collecting results, and
recording synthesis settlement must tolerate duplicate and reordered
notifications. If automatic synthesis cannot run, the group remains
`result_ready`; it must not be marked reconciled and must not rerun children.

## Visible states and user actions

The table describes joined fanout and explicit background handoff targets.
Its model-boundary restrictions do not prevent independent parent work after
a single-child launch receipt.

| Runtime state | What the user sees | Valid actions | Model boundary |
| --- | --- | --- | --- |
| dispatching | Starting the named work unit | stop | none |
| running | stable `active / target` progress and inspect shortcut | inspect, guide, stop, background | none |
| waiting for approval/input | exact blocker and owner | resolve, stop | only if a model decision is actually required |
| executor offline | reconnect target and durable ownership | reconnect, reroute when safe, stop | none |
| partial terminal | completion ratio and causes | synthesize available evidence, resume existing work, stop | one |
| terminal | result ready / synthesizing | inspect, retry synthesis | one |
| synthesis failed | children preserved; synthesis retryable | retry synthesis, inspect | retry uses the same results |
| cancelled | what was cancelled and what survived | inspect partial output | none by default |

The task list is a projection, not another lifecycle authority. Its ordering
and selection are stable across progress refreshes. The footer advertises the
management shortcut whenever managed work exists. A launch receipt is a
runtime-owned UI fact, never assistant prose that a cooperative model must
remember to emit.

## Deployment ownership

| Deployment | Execution owner | Durable lifecycle owner | Wake / recovery contract |
| --- | --- | --- | --- |
| CLI local | CLI process | local session journal and workspace projection | joined fanout performs fan-in in the live foreground future; an explicit detached group must be rediscovered from the journal on restart |
| CLI + Server / bridge | edge may execute tools and children | server session/run rows plus edge outbox | joined fanout stays in the owning turn; lost edge facts replay through the outbox; a new session turn must be able to recover result-ready work |
| Server only | server run owner | MatrixOne run, child-run, event, and transcript rows | SSE disconnect never changes execution state; replay reconstructs progress; server restart must expose an honest continuation or failure |
| Edge + Server | selected edge executes workspace-bound work | cloud is C0 lifecycle authority | edge offline becomes visible waiting; reconnect/outbox replay is idempotent; cloud never infers completion from transport loss |

These recovery obligations are separate from the process-local `agent.list`
cache; list does not reconstruct them or prove that they have been validated.

## Evidence for future plan comparison

Model selection and child execution must remain joinable by source intent,
parent/child run IDs, selected Offering ID, and the actual inference route and
request IDs. The candidate-aware assessment records its catalog snapshot
digest, outcome and bounded selection summary in the existing trace/Explain
path; the inference ledger and child lifecycle record actual requests, token
coverage, timings and terminal results. A fixed-model choice, a failed
admission, and a child that never ran are different outcomes. Provider success
or a judge label is not task quality. Future tuning can compare alternate
plans only with a separately defined outcome check and identical cost-coverage
rules, including auxiliary judgments and failed attempts. This contract does
not create a second cost ledger, extra per-child database reads, or an
automatic router before comparable evidence exists.

The comparable unit is one case and one complete root execution, including its
children. Keep the tested case/input digest, plan/configuration digest, runtime
revision, selection method and catalog digest, root and child run IDs, and the
evaluator/rubric version with the evaluated artifact. Follow the existing
selection, tool invocation, child run, inference invocation and physical
request identities rather than matching display model names or timestamps.
Report task quality, execution success, wall-clock latency, provider token
coverage, and cost separately. Sum physical attempts across the task tree,
including selection, retries and failures, without counting replayed receipts
twice; concurrent child durations must not be summed into wall-clock latency.
Historical monetary estimates require a price basis frozen when the route is
admitted. If the price, cache rate, or usage is missing, expose the priced
subtotal and missing coverage instead of zero or a complete-cost claim. A
provider-completed request is not a quality label, and a later price update
must not rewrite an earlier experiment.

Client disconnect is not cancellation. Explicit cancel is a durable control
that converges the root and descendants. A slow live stream may drop a
non-terminal presentation event, but durable replay must reconstruct the
current projection.

When recovery releases a run as paused without a blocking wait, Work carrier
reconciliation also pauses its unsettled primary attempt before the next turn
selects work. Continuation transfers that same attempt to the new run; it does
not create a replacement task or overwrite a recorded outcome. A blocking
user-resume pause does not grant continuation ownership. This is session
continuation, not automatic replay of an interrupted execution.

## Unhappy-path obligations

- A malformed Work admission decision receives at most the existing bounded
  repair, with its parser diagnostic and validated boundary hints; the invalid
  candidate does not gain authority. If admission remains unavailable, repeating
  `start_work` within the same turn cannot retry that cached decision and is
  reported as non-retryable at the carrier boundary. This does not prevent
  reassessment on a new turn or a supported context invalidation, nor change
  retryability of an already admitted durable operation.
- Requested mutations must remain explicit admission actions; goal prose is
  insufficient. Missing cancel/replace targets are malformed, never silently
  removed. The model may choose an initial target when the user delegates that
  choice, but cannot invent an externally bound identity. Mutation delivery
  triggers govern graph changes; nested task prerequisites govern execution,
  so immediate creation does not imply immediate execution.
- Admission task and goal text use the canonical Work domain validators.
  Concise-generation targets are not validity limits: exceeding a brevity
  target alone cannot reject Work or trigger repair. Domain byte bounds,
  non-blank content, graph structure, and authorization remain enforced without
  truncating accepted text. Generation token and deadline budgets remain bounded
  independently of the largest domain-valid object.
- Validate the complete fanout before spawning any slot. A partial launch has
  a fixed target count, explicit rejected slots, and no automatic replacements.
- Fanout admission is bounded to 50 slots. The bound is enforced before any
  child is admitted and is repeated when projecting a slot identity, so an
  oversized request cannot allocate an unbounded group or bypass the runtime
  contract through recovery.
- Fast children may finish before the UI draws the launch receipt; monotonic
  projection must skip directly to terminal without showing a later running
  regression.
- Child failure, interruption, timeout, cancellation, or waiting preserves its
  distinct cause. Parent synthesis discloses the completion ratio.
- User cancel reaches every active descendant and unblocks a foreground wait.
  A cancellation API failure is visible and repairable; it is not reported as
  success.
- Guidance accepted while children run has a visible delivery state. It is
  applied at a safe boundary or returned to the composer; it never disappears.
- Lost, duplicate, or out-of-order progress cannot cause duplicate synthesis.
  Canonical group state, not notification count, decides readiness.
- Oversized results remain valid structured data. Truncation carries byte
  counts and stable continuation/artifact references; nested JSON is never
  corrupted into an unparseable string.
- Empty model output or synthesis failure does not create an empty visible
  assistant transcript item and does not consume the child results.
- Restart never labels an unproven running operation completed. It restores a
  checkpoint, exposes session continuation, or marks the crashed execution
  failed while preserving terminal child evidence.
- Recovery work is resource-bounded. Test processes never write the user's
  journal/outbox, multi-session recovery amortizes durable transactions across
  a batch, and a backlog above the health high-water mark cannot create a
  zero-delay CPU/I/O loop. Sync lag is visible degradation, not permission to
  starve the interactive journey.

## Verification gates

The following are required verification gates, not a record of completed
validation. Schema and handler tests cover only their own boundaries; full
asynchronous settlement needs the parent-loop and deployment journeys too.

Unit and property tests must establish the state machine:

- a gated single child lets the parent make independent model/tool progress
  before the child finishes, with no mode flag or Ctrl+B;
- messages and terminal results update the UI promptly, enter the parent's
  next safe model boundary, and wake an idle dependency wait;
- a parent status answer cannot make an active child an orphan or settle the
  whole request; child completion after parent idle leases one continuation;
- status observation covers only direct owned children in the current session,
  including across parent turns, performs no storage read, terminal wait, or
  result collection, and treats a missing or evicted cache entry as unknown;
- result collection works with the ordinary spawn receipt, and child deadline,
  model admission, permission, and cancellation constraints remain enforced;
- no parent model opportunity exists between fanout launch and group fan-in;
- fanout children start concurrently and one early completion does not settle
  the parent tool;
- status is monotonic under duplicate, missing, and reordered events;
- a group version obtains at most one synthesis lease;
- cancellation and foreground-to-background promotion wake every waiter;
- partial and oversized results preserve provenance and recovery references.

The terminal PTY journey must use an adversarial mock model that attempts to
claim completion immediately after launch. For a single child, the test must
allow independent parent model/tool progress while rejecting premature request
settlement and must validate a later result after parent idle. For a joined
fanout, it must prove there is no parent model request before group fan-in
unless the user explicitly hands it to the background. While children are
gated, the journey should verify the runtime launch receipt, responsive
composer, Shift+Down/Ctrl+B task navigation, stable selection across refreshes,
explicit backgrounding, and cancellation. `/tasks` is the equivalent slash
entry to that same live panel and should be covered by the same adversarial
journey when the PTY route is exercised.

The online CI gate uses the real Axum routes and real MatrixOne with a mock LLM
or no LLM. It must assert actual root/child run rows, non-null ownership,
transcript contents, event order, disconnect/replay behavior, partial fan-in,
and exactly one terminal synthesis, including single-child completion after
parent idle. A second lane must exercise Edge + Server transport loss and
outbox replay. Full journey validation belongs in `make test-online`; existing
passing tests do not establish coverage of an untested journey. An in-memory
harness or a PTY-only cooperative mock is not sufficient.

The minimum journey service levels are:

- launch projection visible within 500 ms of accepted child identities;
- zero parent LLM calls while a joined group is active before explicit handoff;
- exactly one parent synthesis boundary after a terminal group;
- stable task selection for every refresh generation;
- no terminal contradiction between task projection, transcript, and durable
  run rows;
- no empty visible assistant messages;
- no rerun of children when synthesis or delivery is retried.
- zero writes under the real user data directory from a Cargo test process;
- recovery transaction count grows with source batches, not source count, and
  degraded backlog draining has a non-zero duty-cycle cooldown.
