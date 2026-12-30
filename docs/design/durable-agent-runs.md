# Durable agent runs

> Status: target design contract.
> Last updated: 2026-10-31.

Durable agent runs define how agent execution survives long tasks, reconnects, cancellation, owner changes, provider failures, and process crashes.

## Principles

- A run is durable control state, not an HTTP request.
- Ownership is leased and recoverable.
- Checkpoints are correctness artifacts, not only performance optimizations.
- Terminal outcomes must be explicit.
- Sub-runs and delegation preserve lineage.

Background creation and incremental streaming share one owned execution runner.
Streaming supplies its existing bounded delivery bridges; background execution
does not allocate an unused observer channel. The durable fanout acknowledgement,
not first-hop queue admission, determines which streamed tool terminals require
settlement repair. Both paths retain generation-fenced settlement, cancellation,
usage accounting and shutdown ownership independently of observer attachment.

Semantic run usage updates require the execution's captured owner generation;
the unfenced `update_run_usage` and `persist_usage` APIs are retired. Each token
and tool-call count is an absolute cumulative snapshot and retains its own
high-water mark, so duplicate or delayed updates cannot reduce known totals.
Failed or cancelled runs may still record usage already consumed by their exact
owner. This aggregate does not replace append-only physical provider accounting.
The in-memory store keeps its existing action fence through projection publication
while releasing the run-map write lock before awaiting that publication.

Run reads hydrate append-only events only through the event watermark captured
with the run metadata. A completion committed between the metadata and event
queries belongs to the next read; it cannot be paired with earlier status or
accounting. Full reads and bounded observations use the same watermark boundary.

New background and streaming requests use the same preparation owner. Exact
stream replays attach to frozen run facts before mutable model or capability
admission. A fresh request wins canonical Session/Run admission and activates its lease
before provisioning a workspace. Actual workspace/executor facts are committed
as one immutable, generation-fenced binding pair before execution or delivery;
status/list projections leave unmaterialized bindings absent.

The server validates images, model image support and server workspace IDs
before claiming a Run. When upload limits or image validation reject a new
request before admission, HTTP and SSE errors carry
`metadata.attempt_admission_state = "rejected"`. This confirms only that
attempt. The CLI can restore the draft if there is no Run identity and no
earlier send with an unknown outcome.

After durable admission, the owner settles every preparation failure,
including state and history reconstruction errors. The
owner keeps its heartbeat alive through terminal commit. Once the failure is
committed, background chat returns the failed Run and streaming chat replays
its terminal events. Both identify the accepted input so clients can avoid
submitting it again.

Workspace cleanup requires a confirmed terminal owned by that generation.
Superseded or unconfirmed authority leaves resources to recovery. Local
projection removal checks the execution token, and failed stream preparation
closes its own bridges. A local publication conflict after durable
admission is an activation failure, never a pre-admission rejection.

Composite checkpoint publication writes the heavy artifact and its current
index under the existing owner/session lock. Once that index is durable,
unreferenced-artifact cleanup failures are reported without turning the committed
receipt into a publication failure. Failures before durable index publication
still fail the commit. Referenced historical artifacts remain available; this
cleanup does not impose a history-retention limit.
The unused `heavy_checkpoint_exists`, external-index prune wrapper, and
`completed_slots` helpers are retired; recovery and debug use the validated
canonical artifact readers. Debug rejects invalid preceding artifacts instead
of presenting a fabricated delta from empty history.

## Run record

A run should capture:

```text
run_id
session_id
parent_run_id
agent_id
status
stage
owner
lease_expires_at
checkpoint_ref
current_turn
waiting_for
terminal_outcome
created_at
updated_at
```

## Checkpoint contract

The execution checkpoint reader accepts only the exact current protocol version.
Same-major versions are not implicitly compatible; a mismatch fails restoration
before execution. There is no version-negotiation or migration path.

Checkpoint scheduling belongs to the actual execution hooks. The unused
`CheckpointTrigger` source API has been retired; it did not drive scheduling.
The unused per-file `delete_step_checkpoint` API has also been retired; composite
index retention and session deletion continue to own checkpoint cleanup.
Local persistence accepts heavy recovery checkpoints only. Tool completion is
recorded in the event journal; its cursor remains embedded in the next heavy
checkpoint. Standalone light files, their reader and pruning have been retired.
The unused Step Protocol retry-policy APIs have also been retired. Provider retry
and tool idempotency remain owned by their actual execution paths.
Step scheduling retains the headless tool-round budget, checked between batches.
Unused priority,
per-tool timeout, backoff and retry-attempt fields have been retired; they did not
control current execution. This changes source-level Step JSON, not heavy checkpoints.

Checkpoint must include enough information to resume safely:

- current stage;
- pending tool calls;
- provider decisions relevant to pending work;
- task state refs;
- transcript cursor;
- artifact refs;
- last durable event cursor;
- cancellation/resume policy.

The run checkpoint owner limits each complete JSON checkpoint to 8 MiB,
including all sections and encoding overhead. A bounded handoff encoder is
available; production storage and recovery check the budget before parsing.
Writer integration of bounded encoding remains part of the recovery work.
Exceeding the budget
rejects the whole continuation:
never trim deny rules, messages, or obligations, replace the last valid
checkpoint, or release unconfirmed execution custody. These are snapshot
retention limits, not task deadlines, total-history or process-memory bounds,
or evidence that same-run recovery is implemented.

## Lease and ownership

- Only the owner may advance active execution.
- Execution status and audit events commit through the owner-fenced transition
  boundary. Control-plane status changes use an explicit expected-state CAS;
  there is no unconditional status writer. Cancellation requires its existing
  typed authority and settlement flow, never a status-only write.
- Lease expiry enables recovery.
- Fresh creation returns one process-local receipt for the owner generation
  and initial lease committed with the Run and immutable opening.
  Initial activation consumes that receipt instead of renewing through another
  pooled connection, whose MatrixOne CN snapshot may predate the creation.
  Its monotonic lease bound starts before the creation operation, including
  commit-receipt reconciliation, and retains the normal safety margin. A late
  acknowledgement never resets that bound; an exhausted bound cannot execute.
  Exact replays return the existing run identity without fresh authority.
- Preparation starts the existing owner heartbeat immediately. Final activation
  checks that same live, exact-generation local lease. Periodic renewal and
  provider/tool-boundary database authorization keep their existing owner,
  generation, status, cancellation and expiry predicates; recovery and resumed
  execution must still establish current authority through their durable paths.
- Start activation without live execution authority returns HTTP 409 with
  `execution_authority_not_current`. A refused durable renewal does not prove
  lease expiry: owner, generation, status, cancellation, or lease predicates
  may have changed.
  The persisted run remains subject to durable recovery, not pre-admission
  rejection. Logs identify the activation stage, session, run and expected
  generation; clients should inspect session status before another submission.
- A zero-row database owner renewal records elapsed renewal time, configured
  lease duration, and a best-effort exact-session authority snapshot using the
  database clock. Runtime callers pass their monotonic attempt deadline. The
  diagnostic read uses at most 250 ms and one quarter of the remaining attempt
  budget, and is skipped when that share is below 1 ms. It reuses the
  canonical authority reader/classifier. Snapshot labels distinguish missing
  identity, changed owner/generation, inactive/cancelled state, expiry, and
  authority that is current at the later observation. They describe a
  post-update snapshot, not proof of which predicate rejected the earlier
  update. Completed SQL errors retain the failed-renewal result and release
  the synchronized connection; only a timed-out exchange discards it. A skipped
  read also releases the checkout. The snapshot never renews, grants authority
  or auto-retries.
- A local owner-lease deadline bounds an unconfirmed terminal attempt. If the
  store response stalls, the exact-generation durable status and event receipt
  are checked before reporting failure. The heartbeat allows this bounded
  check within its durable safety margin; an unconfirmed attempt still loses
  execution authority when that margin expires. A confirmed terminal retires
  the heartbeat before best-effort display projection work. If a different
  terminal status won the same generation, the owner returns that durable
  result and retires its heartbeat; an active row without a receipt remains
  unconfirmed. A reconciled
  post-commit timeout refreshes the display projection on that exceptional
  path; ordinary commits do not add a second refresh.
- Recovery must avoid double execution of non-idempotent actions.
- Recovery classification that fails, cancels or parks an orphan for session
  continuation retires that exact recovery owner's lease in the status/event
  transaction. No executor was started by this classification, so its lease
  must not block the next turn until expiry. Execution-handoff custody keeps
  its existing reconciliation contract; real executors retain their leases
  until they exit, including after publishing a terminal result.
- Independent execution admission uses lifecycle fence -> owned Session ->
  actual Run/custody mutations. Blocking Run status, any live execution lease
  (including a terminal executor still exiting), and prepared/dispatched/unknown
  tool custody prevent conflicting admission, Controller reuse and destructive
  maintenance. There is no derived execution-slot table or reclamation clock.
  Expired running records wait for canonical recovery rather than allowing a
  fresh Run to hide unsettled execution.
- Recovery discovery is only a candidate list. A claim returns the new run
  snapshot and the previous generation observed under the write lock. Database
  claims keep canonical lifecycle/Session/Run locks through batch update, frontier
  readback and commit; neither a pod identifier nor a lease timestamp identifies
  the winning invocation. Collision retries exclude identities already examined
  by that invocation. Generation exhaustion must not partially update a batch.
  A claim receipt is not permission to execute: restoration and current
  authorization still have to succeed before a provider or tool is called.
- Local client session execution leases use one stable, never-rotated file
  authority in the owner-local state directory. Linux adds a kernel-named
  abstract Unix socket so path replacement cannot admit a second executor;
  macOS rejects symlink authorities and verifies path-to-inode continuity
  around its advisory lock. Windows uses the same owner-local stable file and
  denies delete-sharing while its lock is held, preventing rename/deletion and
  concurrent execution. NTFS does not expose the Unix directory-fsync
  operation, so Windows durability fences sync the journal file rather than
  attempting to open and flush its parent directory. Other unsupported
  platforms fail closed rather than running without an execution owner.

## Terminal outcomes

Newly accepted guidance fences an older inference snapshot, not its run owner.
Both logical inference admission and the final pre-HTTP attempt admission retain
that typed distinction. After a guidance fence the shared loop applies durable
guidance through its normal acknowledgement path and prepares a fresh request;
it must not retry the stale wire request or terminalize the Work attempt solely
because guidance arrived. Missing guidance, failed acknowledgement, cancellation,
and owner loss remain fail-closed. Ambiguous admission is reconciled before
continuation, preserving exact settlement custody.

A typed `run_interaction_superseded` conflict from the approval callback means
the Server settled the old approval after accepting newer guidance. The CLI
keeps observing the same run, reports the obsolete approval as status, and
discards any queued tool request for that approval. It cannot turn the obsolete
decision into a local grant. An HTTP acknowledgement with `queued: true`
records receipt of the response while the execution frontier is still closed.
The CLI waits for the matching `approval_resolved` fact before applying
remembered permissions or a plan-review selection. If the attached root stream
is full after settlement, the approval gate releases execution and the Server
forwards the exact receipt when queue capacity returns. Subsequent approval
prompts, dependent Edge dispatches, and the terminal flush wait for these
receipts to enter the ordered stream. Detached clients can replay from their
last observed cursor. The Server projects only the run and request identity, decision, and durable disposition. A superseded
resolution drops the pending local choice and retains its notice when the TUI
queue is full. If the matching prompt is still open, the CLI dismisses it immediately
without posting a choice. An interrupted success or conflict response body is
retried with the identical callback within the existing retry budget.

During inference, committed guidance wakes a cancellation token scoped to that
provider request. The loop awaits its existing usage and partial-output settlement,
applies the durable input, then prepares the next request under the same run.
Generic progress events cannot trigger this cancellation. Cross-node detection
uses the existing batched control watcher and one indexed event query only for
changed watermarks; failed event observation preserves cancel/pause results and
retries the unclassified interval. Streamed replies remain visible alongside live
tools. Eligible foreground shell work yields through its existing background owner;
other tool execution retains its own cancellation and settlement contract.
A pending direct child alone does not buffer its parent's prose; the child
barrier still prevents final settlement. Explicit verification obligations and
Work admission retain their existing projection gates. Provider partials cancelled
by guidance are not promoted into canonical history because they may contain text
withheld by those gates.

A paused run that retains its waiting obligation and live execution lease may
accept guidance without resuming. Acceptance records custody; application waits
for the existing pause control to clear and retries the same acknowledgement,
without advancing the input cursor or creating another execution. Released or
expired owners cannot accept new guidance. The live attachment stays open for a
retained pause and closes when that owner is released or the run settles.
Client observation remains cancellable during a pause: detaching the owning
session retires observation, not the accepted input. Its application timeout
counts active execution after the matching acceptance event, not paused time.

A paused child remains a nonterminal dependency of its live parent. Waiting
releases execution capacity but retains both owners; the child's pause alone
must not publish a parent terminal outcome or remove the child's resume action.
Observation timeouts do not buy inference while that dependency is paused.
Parent guidance and messages still use ordinary input admission. Cancellation,
lease loss, handoff and the original execution deadline remain authoritative.

Turn-diagnostic journals report the Run status and the execution ledger’s
unresolved or blocked tool outcomes. The Run remains the lifecycle authority.
Internal inference-ledger rejections are not provider HTTP-400 errors.

Terminal states should distinguish:

- completed;
- failed;
- cancelled;
- interrupted partial;
- blocked terminal;
- expired;
- superseded.

The canonical terminal receipt keeps source-authored `error_kind` independently
of the domain `error_code`. Live delivery and replay project the same kind on
both `run_error` and `run_finished`; a reconnect after the error frame must not
lose the classification or discard a valid partial answer. A missing kind stays
unknown evidence, rather than being inferred from a business code. Only failed
outcomes carry a kind, and accepted cancellation clears it with the failure code
and gateway metadata. Exact terminal reconciliation compares this fact as part
of the existing receipt, without an additional query or storage projection.

## Resume

Resume should validate:

- run status;
- checkpoint integrity;
- session/task projection;
- provider availability;
- pending side-effect safety;
- user intent.

A buffered answer does not authorize completion. Resume uses current authorization, custody, Run ownership and Context guards; only the execution owner can commit a terminal outcome.

### Process restart is not a new user turn

The target for unattended, multi-day Work is to reconstruct execution of the
same durable run under a new owner generation. A process restart does not create
a new user instruction, Work item, attempt, or resource allowance. User-driven
session continuation remains a distinct operation; it is not the implementation
of automatic restart recovery.

Reconstruction must use the shared lifecycle preparation and execution path,
without repeating initial run admission, appending the original user message,
or emitting another `run_started`. Before execution begins, the canonical run
owner must atomically validate session exclusivity, cancellation, the expected
generation, and the checkpoint frontier. Duplicate recovery attempts must not
create another executor. A superseded owner cannot publish new execution facts.
The atomic claim binds the durable frontier identity and version; credential
resolution and history loading happen outside that transaction. Execution must
still verify its owner generation after loading.

When the recovery owner settles an orphaned run as failed or cancelled, the
durable terminal records the generation checked by that settlement. Crash
failure events use the existing `unknown` error kind and retain the
`crash_recovery` code. This lets the observer accept the terminal outcome
and the user continue in the same session without replaying the previous run.

The existing run-start and checkpoint contracts own reconstruction inputs:

- Persist stable capability and authorization references plus explicit execution
  restrictions; reauthorize and resolve credentials at recovery time. Never
  persist request-local credentials or silently substitute Server capabilities
  for an unavailable client or Edge binding.
- Preserve consumed round budget and the original explicit wall-clock deadline,
  including time spent stopped. Restart must not replenish either; an absent
  time limit remains unbounded. A renewable scheduling slice is not an implicit
  lifetime limit on Work.
- Restore conversation and task state at the same durable frontier, reconciling
  unresolved tool outcomes before deciding whether any action may execute again.
  A checkpoint marker alone does not prove an interrupted side effect is safe
  to repeat.

Automatic recovery applies to previously executing Work interrupted by process
loss. Deferred activation, user pause, approval/input waits, cancellation, and
recorded terminal outcomes are not authorization to execute. An unavailable
required binding produces an explicit recoverable wait, not broader permissions.
The existing recovery service owns discovery and retry; no parallel scheduler
or continuation ledger is required.

Implementation boundary: current orphan recovery exposes user-driven session
continuation. It does not yet reconstruct an executor for the same run.
New admission persists versioned execution restrictions and shares one time
budget anchor with the execution host. Nullable restriction fields must be
present, so an incomplete record cannot become an unrestricted configuration.
Run-start events also record versioned admission provenance: catalog or
provider-authorized model admission, and registry, request-scoped, bound-executor,
or server-managed capability origin. This is not an authorization grant.
Offering identities, ordered binding identities, and executor routing remain in
their existing event fields. Request-scoped capabilities take precedence over
the bound-executor label; their accompanying executor is still recorded, so a
mixed route does not lose a required dependency. Missing or unknown provenance
must not be interpreted as permission to use Server defaults. Credentials are
not persisted in this descriptor.
This record is not complete reconstruction authorization; restoring consumed
rounds and automatically reconstructing the same run remain unimplemented.
The initial `run_started` event also records effective generation controls:
reasoning mode, an explicitly nullable first-round output cap, and whether
the host preserves the effective control against runtime overrides. Root
omission and explicit `Off` are distinct. Child retries compare these controls
against the already loaded event and reject drift; execution uses the recorded
controls. This is an admission snapshot, not authorization to replay an
in-flight inference or
to reset round position during recovery.
Execution heavy checkpoints additionally carry versioned run-budget facts:
producer run and owner generation, actual charged iterations, current grant,
remaining iterations, and an explicitly present nullable effective hard limit.
Finalization, warning-policy, and failed-subrun writers share the same projection.
Renewal does not reset consumption. Session-only checkpoints without a run owner
omit this projection rather than borrowing an older run's allowance. Recovery
passes these facts through without authorizing execution: owner takeover,
frontier reconciliation, and settlement-only control restoration remain required.
Execution checkpoints also carry versioned control facts using the canonical
completion-settlement type: terminal action windows, their consumed attempts,
retry counters, pagination obligations, and settlement-only restrictions, plus
the loop's wrap-up flag and ignored-round count. Control V4 also requires the
complete declarations for both completion-check phases and the selected phase, plus the
run/producer-generation-bound question correlations (at most 16 exact request
identities and canonical responders). It contains
no request headers or model credentials. Missing correlation data cannot decode as
an empty set, and earlier versions are not upgraded by supplying defaults. All execution writers use one
projection; restore selects checks using the frozen task profile and restores the
original verification frontier, without rereading workspace configuration or
granting execution. These controls
must be validated at the same frontier as budget consumption before a recovery
owner may authorize another action. Missing control state must not default to
ordinary execution. Only a validated reconstructable snapshot proceeds
to current authorization and atomic takeover; an unavailable snapshot continues
through the existing session-continuation path without unnecessary credential
requests. Preparation must precede any release of the original process execution permit.
Deferred Work surviving restart and later explicit activation verifies only
that existing contract, not unattended multi-day recovery.

### Cooperative execution handoff

A shutdown request is not user cancellation or completion of the current turn.
At a settled tool boundary, before charging another iteration, the executor
captures fresh execution state and persists it under its live owner generation.
An acknowledged handoff freezes that executor until shutdown releases it; normal
terminal settlement must not run merely because the process is stopping.
An unresolved tool, failed snapshot construction, or unconfirmed write cannot
produce an exact handoff. A previously cached snapshot is not a substitute.

For roots bound to cooperative handoff, the same shutdown token wakes an idle
agent-input or capacity wait, rather than
waiting for another child/message event. Explicit cancellation and wait deadlines
retain their precedence. An in-flight durable input transaction is not interrupted
by that wake; its existing settlement completes before the next handoff boundary.
This improves checkpoint capture during shutdown, not durable parking or restart
execution admission.

The handoff's runtime payload pairs the heavy snapshot with its concrete
Run-owned Context snapshot and a verified continuation delta. The delta binds
the admitted durable prefix to the last settled tool boundary inside that same
checkpoint. In-flight parent transitions are rejected; this is settled
continuation, not recovery of an unfinished model request. Writing the checkpoint neither invents an inference attempt nor
commits a completed user turn. An absent conversation cursor remains absent.

Before claiming custody, explicit same-run resume freshly authenticates the
original session and admits the exact original model identity from a canonical
store-created admission view. It preserves the original continuation ceiling;
a new login is not a substitute. The existing coordinator transaction then
claims Run generation, owner lease and checkpoint custody, and
verifies the immutable opening hash and Context base. It issues no Controller
writer lease, turn reservation, operation receipt or authority audit event.
Exact retry requires the same custody frontier and current live owner.
A Controller intervention changing the admitted base fences the old execution
even after that Controller releases its lease.

The opening bodies are stored once in `agent_run_openings`, inserted atomically
with their `agent_runs` control row. Full recovery validates both bodies against
the admitted hashes; an unloaded projection or missing opening row cannot stand
in for a validated empty opening. Checkpoint bodies are stored once in
`run_checkpoints`; `agent_runs` keeps an exact current ID/version/byte digest.
Current checkpoint identity differs from newest-by-creation history when an
ordinary idempotency identity is updated in place. Handoff replay uses immutable
stored bytes, and historical handoff references keep their original generation
and custody-tail validation rules.

The immutable Run opening owns the submitted text and image parts. Conversation
and transcript reads expose the original text and an optional positive
`image_count`, including when the text is empty. Transcript rows never duplicate
image bytes. A background wake with neither text nor images produces no user row.
An image-only message still starts a human turn. Retrieval and background
updates never borrow task text from an older turn. The primary model’s turn
preview and the intent judge stop at the preceding human input even if it
received no reply. On resume, the CLI keeps image-only requests as separate
history entries with empty text, including failed turns and openings followed
by guidance. A CLI journal turn omits `user_input` for a background wake and
records an empty string for an image-only opening. The CLI canonical conversation
commit preserves the same structured content as Server admission and Run replay.
Text summaries identify image-only turns without copying image data into hints
or editable history.
The handoff retains the loop's current input, which steering may replace,
without another audit-input copy. Restore reads the original text from that
verified opening. The payload has no compatibility path for retired Controller
reservations or duplicate input.

Original execution facts also retain the original TurnGuard. Its owning module
validates both checkpoint serialization and restoration; recovery does not import
it as fresh-session health or reset warning watermarks or the workspace
observation epoch. Retained stall keys
contain tool names and opaque digests, not complete arguments. Restoring the epoch
preserves observation grouping only: it never authorizes reuse of process-local
cached results. Malformed or contradictory facts reject execution restoration
rather than being clamped into a healthy-looking state.

TurnGuard observations do not establish that feedback was delivered or followed.
Correction outcomes and correction-derived adaptive thresholds are not retained;
the configured task profile and baseline stall window own signature detection.
The strict continuation decoder rejects older TurnGuard payloads containing
`pending_correction`, `corrections`, or `adaptive_thresholds`. Such checkpoints
cannot resume exact execution across this schema change; they are not silently
migrated into fresh state. Canonical runtime-policy feedback and pending context
retain their existing owners and delivery semantics.

The former command-prefix validation retry cap is also removed. Repetition and
workspace epochs cannot prove that a validation run will yield no new evidence;
the guard no longer persists `validation_attempts_since_workspace_mutation` or
vetoes an otherwise authorized recheck. Strict restoration rejects checkpoints
with that retired field. Existing permissions, execution budgets, and runtime
policy advisories remain the owners of action control and feedback.

Skill search results are not persisted as a session visibility or authorization set.
Handoffs carrying the retired `discovered` field are rejected by strict decoding.
Skill execution facts preserve the instructions already delivered, re-entry and
auto-route attempt history, pinned skills, effort and effective sandbox
constraints. They are separate from freshly authorized resolvers and request
constraints. Reassembly installs those facts without activating the skill again
or replacing delivered instructions with a newer catalog version. A saved sandbox
does not authorize a different workspace or restore environment variable values.

The shared loop owns an explicit entry cursor: before its preamble, at an
iteration boundary, or waiting for runtime input after the previous round's
existing postlude. The latter two preserve the next round identity and consumed
harness recovery count. Neither the last tool step nor charged budget can
reconstruct this cursor. Input wait uses the common message/child barrier before
preparation or another budget charge; observation waits retain their original
absolute cutoff. A paused input wait retains this entry when the same live state
is continued, without replaying the postlude. This is not durable parking or
same-run reconstruction after restart. A restored boundary skips SessionStart
effects and preserves compression tracking; every new host still installs its
local skill schema. Terminal returns reset the entry for a subsequent user turn;
a frozen handoff does not return.
This does not authorize a preamble checkpoint with no current step or with a step
left over from another logical turn; actual recovery must verify the Run-owned Context snapshot
and frontier together.

Pending runtime context retains its original order, payload and round, excluding
only the existing telemetry-only delivery class. Any unresolved attempt lease
prevents capture, including a lease on telemetry. Restored items are pending, not
consumed; normal preparation can replace singleton snapshots before delivery.
They never become user messages, executable hook configuration or new authority.
Consumed items are not reconstructed from history.

Tool/session hook continuations bind execution facts to the canonical digest of
the currently authorized, ordered definitions. They retain original-index once,
failure and circuit cooldown state, not commands, headers or environment values.
Asynchronous tool hooks register before spawning; normal completion drains the
obligation, while cancellation or panic remains unconfirmed. A checkpoint with
pending/unconfirmed asynchronous effects or an applied hook environment preserves
custody but is explicitly unavailable for execution. A process-global environment
overlay is not an authorized reconstruction source for another user or session.
Actual recovery activation must restore these facts before starting the executor;
the production recovery activation path remains unfinished. Contract tests
exercise real checkpoint persistence, consecutive recovery claims, owner fencing,
and canonical pause reconciliation. These paths preserve the immutable producer
checkpoint without installing new turn execution authority or reconstructing the
original executor.

Caller-declared checks use one incremental frontier. It retains the declared
contract, the latest executor-reported workspace change and at most one observed
successful invocation per authoritative check. Known changes invalidate earlier
outcomes; failed or unknown invocations cannot provide a successful check result.
There is no inferred project-validation debt, workspace-observation debt, or
repair/revalidation state machine. Canonical Work owns its own settlement.
Hook or workspace-root changes rebuild from complete local history; with a
recovered prefix they fail explicitly instead of reinterpreting an empty suffix.

The runtime handoff requires an explicit verification-evidence disposition.
`Bound` carries the original canonical turn-chain identity, exact authoritative
hook contract, workspace-root binding, execution ordinal, and bounded invocation references including
outcome digests. `Unavailable` carries a typed reason, such as a necessary
unbound mutation or missing turn-chain identity. Both preserve the heavy snapshot
and WAL continuation; unavailable evidence never becomes an empty proof set.
Display output and persisted journal projections cannot establish these bindings.
Decoding checks scope, contract, order and completion shape. Restoration additionally
checks every distinct retained reference against the exact invocation ledger row;
neither decoding nor restoring these facts grants execution ownership.
Execution ownership and partial-effect uncertainty retain their existing typed
boundaries; command outcomes never establish that an unowned process stopped.
Declared checks use the ordinary authorized command execution path. A
successful check records its observed invocation and exit, not an unchanged or
exclusive workspace. Typed file observation remains distinct from a required
script or test result. No special Bash mode or fingerprint receipt is required.

A prior invocation with an unknown outcome remains in its existing ledger and
must not be automatically replayed under the same identity. Once its Run and
owner lease are no longer active, a new conversation turn may proceed. The
stable model instruction explains that interrupted operations may be absent
from history and may have partially executed or still be running. This is
advisory; it does not identify the operation or prove that an executor stopped.
No ledger lookup is needed for ordinary new-turn admission.

The handoff also records exact primary Work custody using the existing Work
binding and item-attempt identifiers. Its explicit variants distinguish no
binding, a binding with no active attempt, an active attempt, and unavailable
custody. Active requires an item identity and revision; lock failure, a missing
binding, or a mismatched executor scope cannot be interpreted as no task.
The producer checks the executor against the handoff's user, session and run.
No objective text or task-selection policy is duplicated in this reference.
Restoration must read this exact attempt and verify its current ownership and
unsettled state, not select the next task or take over another run's attempt.

The canonical checkpoint store fences exact handoffs by run, owner generation,
lease and cancellation lineage. Ordinary control-plane markers cannot overwrite
them. Repeating a handoff identity accepts only the same decoded content; newer
authorized generations preserve older historical snapshots. These storage
guarantees do not themselves authorize recovery execution.

Cross-placement session handoff watermarks carry a paired run identity and
producer generation when an execution is involved; an idle session need not
invent a run. Graceful handoff transitions cannot replace that run/generation/
checkpoint reference after `Checkpointed`, including blocked-step retries.
Non-identity delivery watermarks may still advance. At graceful checkpoint,
hydration and activation boundaries, the service checks the exact stored
checkpoint's owner, session, run, kind and producer generation against the
current run generation. Another active execution in the session prevents these
transitions; ordinary paused continuations do not occupy execution authority.
Checks share the canonical session/execution fence and use current reads, not
an earlier transaction snapshot. They lock the referenced run rather than all
historical continuations. Direct and ancestor cancellation are checked before
handoff locks; the complete run/generation/checkpoint reference is rechecked
after those locks are acquired. Storage failures remain server failures, not
invalid user requests.

A recovery claim atomically advances ownership generation and records exact
checkpoint custody in the existing run-event stream. A repeated claim may
inherit custody only from the current tail's matching claim event; intervening
activity invalidates that proof. Recovery reconciliation atomically records the
final association and pauses the run. Its retry returns the persisted event
without appending another one. Cross-generation handoff accepts only that exact
current-tail association for a paused run with no waiting obligation. It does
not search history for older matching proofs. These guarantees do not prove
source quiescence, materialize the destination workspace, or authorize executing
the checkpoint payload.

Implementation boundary: owner-fenced storage, fresh snapshot construction and
cooperative Server shutdown are connected. The recovery scanner preserves valid
handoff material through the atomic recovery-association path; it does
not launch an executor. Contract tests exercise checkpoint persistence,
cross-generation custody claims, cancellation and fencing through these
production entries. Explicit reconstruction currently supports root,
catalog-offering, Server-managed execution without a primary Work binding.
It reauthorizes the original session grant and offering, preserves the original
turn, WAL continuation, deadline and loop facts, and resolves the existing
workspace identity. Other execution providers and Work-bound continuations are
rejected rather than given fresh admission or substituted workspace authority.
Preparation failure preserves checkpoint custody through existing recovery
reconciliation; an unknown commit acknowledgement is not reported as rollback.
Automatic execution takeover remains unimplemented. After shutdown
begins, the shared request preparation entry rejects new chat admission with a
structured `server_shutting_down` response instead of creating a run that would
immediately freeze.

Custody and execution decoding are separate: an owner-fenced handoff whose
inner control schema is unsupported still retains its original bytes and the
explicit continuation path. Recovery preserves that opaque checkpoint and
reports custody without claiming it decoded or reconstructed execution.
Cancellation still wins. A new run may continue canonical session history under
its own admission; custody claims do not authorize saved execution. Control
V3 reconstruction validates ledger-verified tool evidence, intent and remaining
execution obligations before the supported explicit resume may dispatch.

Question obligations are captured by the shared control projection, not by a
second messaging ledger. Staged answers remain in the original loop facts'
bounded pending context, carrying typed `Response.request_id` and canonical
sender identity independently of optional envelope correlation. Only a
successful provider decision consuming that exact context lease clears the
obligation; failed attempts, staging and transport acknowledgement do not.
The ordinary session warm-start entrypoint rejects same-run execution facts
before executor wiring, including when a claim advanced the generation. It
cannot replace execution authority/frontier validation with a fresh messaging
owner. The recovery scanner continues to preserve and pause handoff custody;
automatic reconstructed execution is not supplied by this contract; supported
explicit resume uses the separate same-turn custody proof, not warm-start.

Queued and delivery-unknown question outcomes contain the exact pending-reply
identity, including the resolved responder even when the display target is
`parent`. Existing durable invocation outcomes may retain that evidence, but
a send can precede outcome persistence and a checkpoint can precede observation.
Without existing owner-fenced evidence, dispatched/outcome-unknown custody
remains unresolved: do not infer a UUID, re-resolve a parent or resend with a
new identity. This adds no tables, database reads or separate send-time writes,
and does not claim recovery of volatile in-process envelopes after process loss.

## Test obligations

- Crash after model output but before final event.
- Crash during tool execution.
- Owner lease expiry and takeover.
- Duplicate resume attempts.
- Sub-run lineage recovery.
- Provider offline during resume.
- Same-run reconstruction preserves attempt identity, consumed budgets, and
  transcript identity before the first provider request.
- Repeated recovery, recovery-owner loss, and concurrent user control admit at
  most one executor; deferred activation and blocking waits do not auto-start.
- Native client release targets acquire, conflict, release, and reacquire the
  session execution authority before they are packaged.

### Tool output ownership

Ordinary tool batches no longer populate separate `session_tool_outputs` and
`session_tool_output_batches` tables. Those write-only mirrors and their preview
mapping registry are retired. The shared loop retains governed observations for
the model and canonical transcript; durable invocation receipts retain actual
effect outcomes and uncertainty. Explicit large artifacts continue to use the
existing owner-checked artifact store and its reference/retention lifecycle.
There is no second per-batch payload transaction or synthetic `tool_output://`
artifact scheme.

Bindings known before provisioning are included in the Run opening event batch,
alongside the original admission event. The loop uses those same prepared facts;
it does not open a second transaction to append an unchanged workspace/executor
pair. Capacity that must be provisioned after claiming the Run publishes its
binding only after that provisioning succeeds. Run identity conflicts are
resolved by the unique insert and existing exact-replay path, rather than an
additional existence query before every creation.

An atomic root terminal binds raw transcript rows to the Context cursor in that
same transaction. Raw history keeps the original messages independently of
Context compaction. The successful terminal does not subsequently reconstruct
or certify the conversation from diagnostic events or a transcript projection
head. Reasoning and interaction diagnostics remain available through their
own event/trace surface rather than an extra copy in ordinary root history.

### Tool progress and outcome storage

Tool starts, routing and transport progress are live presentation. They do not
open Run event transactions. The process-local replay buffer retains bounded
outcomes for attached observers; another process may lag during execution.
Generic tool cards, output previews and artifact-card reconstruction are not
promised by cold Run replay. Missing optional cards must not delay completion
or imply tool success; Web and SDK remove cards that have no own ending when
the Run closes. Live endings retain bounded delivery and duplicate suppression.
A private live watermark is never stored, exposed, or accepted as effect
settlement evidence. Governed results and uncertainty stay in the invocation
ledger/archive; canonical Context retains structured tool messages for model
continuation. Approval and authenticated Runner evidence keep their existing
owners. Tool names, provider output and an absent ledger entry never establish
that an execution is readonly.

Root runs persist optional model-round diagnostic traces only when the existing
`explain` request is enabled. Resumed roots retain that original choice. Ordinary
conversation still has canonical Run, Context and effect evidence, plus local
best-effort observability; it does not enqueue database diagnostic writes after
HTTP completion. The final flusher uses the same admitted diagnostic choice.

Handoff captures one self-contained canonical continuation from the admitted
Context base. Normal model rounds maintain no runtime WAL head, linked chain or
rollup state. Existing credential redaction, rewrite authorization, snapshot
identity and payload bounds still apply at checkpoint creation.

Question messages use optional explicit observation rather than a completion
veto. The strict V4 execution-control wire retains its `reply_obligations` key
and exact run/generation/budget pairing; its bounded identities now serve only
response correlation. Old completion waits with no child or retained input
return to the normal cancellation/deadline/budget boundary without resending.
FIFO eviction affects verification of later responses, not execution authority.
Older binaries retain their older implicit-wait behavior on rollback.

Run projection and session-tree `total_tool_calls` keep their existing numeric
wire shape and report only the last persisted aggregate, including for active,
waiting and paused runs. Terminal status alone does not certify final accounting. Live observed tool
starts are a separate, potentially partial observation, not a reconstructed
settled total. No journal scan or additional SQL updates provide these views.

`runtime_wait` is a live-only `agent_input` start/end observation from the
execution owner. It neither changes durable run status nor enters event
persistence or SQL repair. All input-wait returns clear the live observation.
The TUI expires the last-report label after five seconds or replaces it on
new activity; a dropped end hint cannot leave a permanent waiting claim.
A dropped hint or reconnect leaves the wait reason unknown; persisted
`waiting_for=null` does not establish that execution is not waiting.
