# Durable Work across surfaces

> Status: target design contract; current support and verification limits are
> described in the final section.
> Last updated: 2026-10-18.

This document owns the user-visible journey for finding, observing, continuing,
and changing the execution provider for one durable Work across TUI, Web, and
Edge. Runtime lifecycle, provider routing, and synchronization mechanics remain
owned by their canonical contracts linked below.

## First principles

- The user follows an outcome. A Work is the stable thing they name and reopen;
  runtime ids are implementation details unless the user needs them to recover.
- A Work has canonical server facts and branch-specific conversation histories.
  Changing device or surface must not create a shadow Work or silently fork a
  branch's Session.
- Reading shared state does not grant control. Many clients may observe a Work;
  an authorized controller may submit through the existing Session/Run
  admission. The single-writer scope is the canonical Session/branch contract,
  not automatically the entire Work.
- Session control handoff, Edge provider selection, and Server Run-owner
  recovery are three independent transitions. Each has a different authority,
  durable state, and failure boundary.
- The Server owns the agent loop and canonical Session/Run lifecycle. An Edge
  process provides local capabilities; its connection generation only fences
  that connection. It is not the same identity as a logical workspace or the
  selected provider binding. Replacing an Edge must not create a new Run or
  imply moving the Server-owned agent loop.
- Execution capacity is replaceable; local workspace state is not magically
  portable. A provider change must prove what code and pending effects moved.
- A Git commit identifies committed repository content. It does not identify the
  conversation cursor, checkpoint, dirty files, credentials, or pending tool calls.
- A stable idempotency key deduplicates an admitted logical request; it cannot
  make arbitrary shell or remote side effects exactly-once. Ambiguous effects
  remain unresolved until the invocation ledger proves whether retry is safe.
- Failures must preserve the last proven state and say what action can recover
  it. A disconnected Edge, browser, or stream never proves completion or
  cancellation.
- Multi-user scale means bounded work and strict owner isolation. Sharing one
  user's Work with another principal requires an explicit membership contract;
  matching ids or URLs never grant access.

Ordinary conversation admission does not discover or load Work. On an explicit
Work planning or execution-control tool call, a fresh executor resolves the
canonical owner/Session binding and retains that identity for its own lifetime.
Later operations still validate repository ownership, branch, revision and
attempt authority. A new turn or another Server uses the same persisted
relationship; neither a model-supplied Work id nor a cached binding grants
permission to change the graph or execute an item.

## The user's journey

## Delivery boundary

The supported boundary is a reliable read-and-continue journey plus a provider
switch between settled Runs. A TUI-created Work is discoverable in Web, remote
Run/activity freshness is explicit, branch-controller takeover is separate from
Edge movement, and an Edge switch requires a clean, pre-materialized target
workspace. The provider-switch path does not migrate an active Run or
automatically copy workspace changes. The optional Work patch export, review,
exact-base application and reviewed-commit product is retired, including its
operation receipts and recovery workers. Ordinary authorized Git/Runner tools
remain available without promising equivalent automatic transfer or reviewed
commit guarantees. Work branch subjects still use the existing lease-protected
read-only worktree observation after execution. Server Run-owner recovery
requires its separate contract and release gate.

### 1. Start or promote once

Web and TUI create Work through the same Server Work service. Web may create a
new Work. TUI promotes its current idle durable Session when one exists. If a
fresh TUI has no Session yet, `/work start <goal>` creates and binds the
Session as part of the same explicit action; the user never needs to send a
throwaway message or issue `/resume`.

On success, both surfaces show the same `work_id` and selected `branch_id`.
TUI should expose a direct Web link when the profile has a configured Web origin;
otherwise it shows the Work id and the Web `Now` entry point. The public link
must not expose the opaque Session id.

### 2. Observe from any authorized device

The Work list is owner-scoped, recent-first, and paginated. Opening an item
shows the canonical goal, current branch, branch-specific conversation, task
graph, recent activity, run state, last update time, and execution/sync health
from bounded Server projections. Readers attach read-only and do not acquire
controller authority or the Run writer lease.

The page distinguishes `updated just now`, a known refresh delay, and stale or
unavailable data. It never presents a local cache as current truth. Opening a
Work from a second device must preserve its identity and branch; it is not a
fork unless the user explicitly chooses a fork action.

### 3. Continue safely

A reader becomes a controller only through the existing deliberate Work branch
control flow. That controller can then submit through the canonical Session/Run
admission. A competing controller receives a typed conflict and a clear action
such as refreshing or explicitly taking control. Concurrent readers remain
usable. Duplicate admission requests reuse an idempotency identity; unresolved
external effects are reconciled through the invocation ledger before any retry
that could repeat them.

Web uses the observed branch revision and control basis from the current
attachment's control receipt on the next explicit attempt. A receipt for an
expired attachment can settle its original request. Continuing a turn or
switching devices requires control of the replacement attachment. Observing or
refreshing the Work stays read-only. If the Server rejects a new turn before
admission because its attachment expired, Web restores the draft for the user
to resend after reconnecting. An unconfirmed turn retains its original request
for recovery.

On TUI, `/work` first opens the owner-scoped catalog and then presents two
explicit actions for the selected item: **Observe Work** keeps the current
Session read-only, while **Continue this Work** prepares an editable
`/work continue <work-id> <message>` command. The continuation uses a TUI-scoped
attachment and the canonical Work turn endpoint; it never resumes the hidden
Work Session in the current chat tab. The TUI receives lifecycle progress for
accepted runs, tools, approvals, prompts, and waiting states. A stream that
ends before a terminal fact keeps the partial response and request identity and
offers `/work retry <request-id>` after the user checks the Work status. A
terminal response remains visible even if controller cleanup needs attention.

### 4. Continue on another Edge

The product action is `Continue on another Edge`. It is separate from the
existing `Take control here` action, which transfers the client controller for
a Work branch. An Edge switch keeps the same Work, branch, and Server Session
identities while selecting a different provider for future local capabilities.

The first supported version changes Edge **between Runs**. The existing Run
must reach a terminal state and its side-effect obligations must be settled, or
the user must explicitly stop it and resolve any ambiguous invocation. A
terminal Run alone does not prove its external effects are settled. The Server
remains the agent and Session owner; the new Edge does not restore or own an
in-flight model loop. The next Work turn uses the same Server-owned Session,
branch, and task graph. Cross-Edge automatic recovery of an active Run is a
separate, later capability.

The first release supports **Edge-to-Edge** transfer only. The current source
must already be an authenticated first-party, unscoped Edge, and the target
must have a verified, clean materialization of the same logical workspace,
repository identity, ref, and committed tree. A Server binding cannot be
converted through this handoff action because there is no source Edge
materialization or attestation to prove. Provider-scoped Edge
registrations belong to the provider-authorized runtime path and are not exposed
as native Work handoff targets because their scope is request authority. The
source and target must have a WebSocket route with the builtin Bash tool for
workspace attestation. The directory applies both requirements before its limit.
The user commits or saves changes on the source Edge before switching; Astra does
not claim that Git carries untracked files, credentials, environment, or pending
effects. Preflight checks owner/workspace authority, target connectivity,
required capabilities, and exact target tree. Automatic patch/commit transfer
is a separate capability with its own UX and tests.

The binding change needs one durable linearization point: after preflight, the
Server compare-and-swaps the selected Session/workspace provider binding from
its expected generation to the new generation. New Run admission and Edge tool
dispatch validate that generation, so they cannot race past the switch. Only
facts captured for this Work's relevant invocations and workspace revision
must be acknowledged; a busy shared Edge must not block on unrelated Sessions.
The prior binding is fenced for this selected Session/workspace scope, while
the same Edge may continue serving unrelated Sessions. Before the binding
commit, an abandoned preflight leaves the current provider unchanged. There is
no user-visible execution-switch cancel endpoint after the switch request is
admitted: a browser or Edge disconnect leaves the durable operation to recover
or retry. After commit, cancellation may block future execution, but it does
not restore the old binding. The target must confirm the logical workspace and
tree before a new Run is admitted.

Reuse the existing provider, workspace, Run, invocation, and Work branch
control ownership contracts; do not create a second Work-level or per-UI writer
lease. A transfer is complete only when the target confirms the new binding
generation and expected tree. If preflight fails, the current provider remains
authoritative. If the binding has advanced and target validation fails, the old
Edge remains fenced for this binding and Work is visible as `Needs attention`;
do not silently roll back or replay tools. Retrying uses the same transfer
request identity and reconciles invocation outcomes before any side effect can
run again.

The user-visible states are:

| State | User sees | Safe action |
| --- | --- | --- |
| Ready | Current provider and last verified workspace revision | Continue or choose a target |
| Run in progress | This Run must finish, or be explicitly stopped, before switching | Wait or stop this Run |
| Checking target | Identity, capabilities, repository, and workspace are being checked | Leave and retry; no durable provider change has been committed |
| Source preparation required | Commit changes on the current Edge and prepare a clean matching workspace on the target, then retry | Keep the current provider; do not start another Run |
| Switching | The provider binding generation is changing between Run generations | Wait for target confirmation |
| Ready on target | New provider binding and workspace hash are confirmed | Continue on this Work |
| Needs attention | Exact failed step, last confirmed provider, and saved evidence | Reconnect, retry, or resume manually |

## Ownership and identifiers

| Object | Stable identity | Authority |
| --- | --- | --- |
| Work | `work_id` | Server owns the goal, branches, task graph, and Work events |
| Branch | `work_id + branch_id` | Server owns branch revisions and delivery selection |
| Session | opaque `session_id` | Server lifecycle owns transcript/context continuity; CLI may retain a local journal/cache |
| Run | `run_id + owner_generation` | Run lifecycle owns status, lease, checkpoint, pending obligations, and outcome |
| Controller/attachment | `attachment_id + controller basis` | Work branch control and Session handoff authorize a client to submit; a read attachment grants no control |
| Edge process | `registry_id + connection generation` | Edge registry owns connection liveness and advertised capabilities; `executor_id` is a selectable label |
| Provider binding | `Session/workspace + binding generation` | Canonical selection authorizes provider use at Run admission and invocation dispatch |
| Workspace materialization | persisted `materialization_id` plus authenticated canonical checkout root and repo identity/ref/tree hash | The local Edge state identity survives reconnects and Edge-label changes; independent Sessions may bind it, while the executor's workspace coordination lease serializes physical operations. A matching hash proves committed tree identity, not environment or external effects |

The shared CLI/Edge runtime-env owner persists the canonical checkout identity
under the default device-state directory, keyed by the canonical checkout path.
Isolated cache roots mirror that identity and reject conflicting values; they
cannot create a second identity owner. When a filesystem UUID is available,
Unix mount device/inode metadata only seed a first registration: a changed mount
number does not invalidate the published identity. New registrations keep the
pre-UUID device/path/device-number/inode seed so an older client can read an
unchanged checkout. The UUID belongs only in the independent witness, not the ID
seed. Previously published IDs, including UUID-seeded IDs from an earlier
implementation, remain byte-for-byte unchanged; this does not make those IDs
readable by older clients. An older client still cannot handle mount-number
drift because it does not consult the witness. A bounded `.checkout` sidecar records a
device/path/filesystem-UUID/inode fingerprint without the volatile mount number.
The filesystem UUID comes from macOS `ATTR_VOL_UUID` or Linux
`FS_IOC_GETFSUUID`, read through the same open directory as its inode. A changed
volume is rejected even when its root happens to have the same inode number.
`st_dev`, mount IDs and `statfs.f_fsid` are not substitutes for this UUID:
they can depend on mount allocation. Filesystem clones retaining the same UUID
and inode are outside this discriminator's guarantees.

An unavailable Linux UUID API (`ENOTTY`, `EOPNOTSUPP`, or `ENOSYS`) preserves the
original strict device-and-inode validation if no UUID witness exists. A valid
legacy `.id` on an unchanged checkout is retained byte-for-byte; fresh registration
also works. No inode-only witness is written, and changed devices/inodes remain
rejected when continuity cannot be established. If a UUID witness already exists,
an unavailable API does not remove or downgrade it: startup fails explicitly.
Permission/I/O failures and malformed, missing or zero UUID data are not treated
as an unavailable API. Once the API becomes available, a witness can be published
without rotating an existing legacy ID.
Without UUID evidence, reused device/inode values cannot distinguish filesystem
replacement; this path preserves the pre-existing checks, not UUID-level guarantees.
On Unix, a later inode change
also rejects directory replacement at the same path instead of reusing the old ID;
it requires explicit identity recovery/re-registration. Legacy `.id` files have
no inode witness: their first upgraded start binds the current directory, so a
replacement before that migration cannot be detected. Non-Unix binding checks
cover device identity and canonical path only, as before.
Existing canonical default-state identity values are retained. A path-alias file
is a mirror of an existing canonical owner and must match that owner's ID. If
there is no canonical owner, alias migration must match the original strict
device/path/device-number/inode seed before publishing any canonical owner or
witness. An unchanged legacy alias retains its exact bytes; an alias whose target
or unprovable mount binding changed fails closed instead of relabelling the old
target's identity. Restore the original checkout or explicitly back up/remove
only that unverified alias before registering the current target again. No
extra alias mapping or state format is introduced. Identity
files remain bounded regular files with atomic no-replace publication; malformed
or symlinked state is rejected. A conflicting legacy identity present only in an
isolated cache is not adopted when the default-state owner is absent; the cache
is left unchanged and requires explicit recovery. This does not change
authenticated provider binding, repository attestation, or executor-local
workspace coordination.

For an **intentional checkout replacement**, stop all Astra/astra-edge processes
using that checkout. Back up and remove only its canonical
`edge-materializations/<canonical-path-hash>.id` **and the matching `.checkout`**
under the default device-state root, together with that checkout's older path
alias and isolated-cache `.id` mirrors. Removing `.id` alone does not reset the
checkout guard. Register the replacement checkout again; do not treat this as
permission to resume the previous checkout's Session/provider binding. Deleting
the owner and witness is an explicit loss of continuity
evidence, not proof of a new identity: recycled device/inode values can reproduce
the legacy seed. Do not use such a reset to authorize an old Session binding. Keep
`device.id`, login credentials and unrelated checkout state. For a conflicting
isolated cache/alias only, back up/remove only that conflicting mirror, retaining
the canonical `.id` and `.checkout`. No automatic deletion or identity repair is
performed. Failure to verify an already published UUID witness requires restoring
UUID API support, not deleting that witness to bypass its protection.

Client URLs and normal user-facing controls identify Work and branch. Session
and Run ids remain available in diagnostics and repair surfaces, not as the
primary navigation model.

## Performance and isolation contract

Initial reads remain bounded and revision-pinned: paginate the Work catalog,
load only the first task-graph page for first paint, and fetch later pages on
demand. Activity, transcript, branch control, provider health, and task graph
may advance on separate durable cursors/revisions. The UI labels freshness per
projection and recovers retention gaps with a bounded snapshot. The Work
detail page reads the selected branch's root Run activity and its Work's event
head in one request. It checks about every two seconds while active and every
thirty seconds while idle. A Run started from another surface is visible through
the same read, and a newer event head triggers a bounded snapshot refresh.
Only one background route refresh loads the snapshot at a time. A snapshot
that has not reached the observed head is reconciled on subsequent reads.
The detail snapshot reads up to 12 recent semantic events in one bounded
request. The latest `/now` page refreshes its first 20-entry keyset page about
every 10 seconds while it shows active Work and every 30 seconds otherwise.
It groups pending decisions using their count. Work detail
refreshes its task graph while the Run is active. A newly observed Run pause
position triggers one graph reconciliation, even when the Work event head
stays the same. If another client archives the selected branch, the page
refreshes the route and stops observing the old branch. When the Run becomes inactive, an observed running
or waiting attempt still gets a quiet reconciliation read every 30 seconds
until its state catches up. Quiescent detail views use the Work
event head to invalidate the snapshot. Hidden tabs pause refresh. Each visible
poll loop runs sequentially with jitter and bounded backoff. Work observation
requests time out after 15 seconds, and obsolete branch results are discarded.

The TUI uses its existing typed Work receipts for live projection and graph
invalidation, with a 30-second reconciliation interval for a bound session or
catalog-selected Work. Opening the board and explicit refresh bypass the
interval and coalesce in-flight reads. An invalidation during a read prevents
its older result from publishing and schedules one follow-up on the existing
event-loop tick, including when the older response said no Work was bound.
This bounds discovery of missed changes
and updates from another client; catalog selection does not establish a new
push subscription. A successful no-binding observation remains dormant until
explicit refresh, a relevant Work event, or a different session invalidates it,
so ordinary chat does not acquire a permanent Work poller. Failure backoff is
separate. A bound refresh reads the exact session binding and revision-pinned
graph pages; a selected Work reads its current graph directly.

An explicit model request to run the next Work item reaches the existing
owner/session binding resolver even when this turn's executor has no cached
binding. A new semantic Work recommendation must not synthesize genesis ahead
of that request. Existing issued establishment carriers retain their recovery
precedence. Explicit continuation reuses the existing pending-establishment
lookup even if ordinary entry skipped it or planning already cached the binding.
This adds one recovery read on that explicit control, with no new ordinary-chat
read or polling mechanism. Same-chain recovery selects the exact stored carrier;
a different-chain pending operation retains its typed fence. Missing Work still returns the typed start-Work action; this does
not authorize sibling operations or adopt untracked external effects.
Plan context identifiers come from inspection. Malformed identifiers are
argument errors, while valid outdated contexts retain revision checks. Graph
revisions retain exact patch receipts so a replay can return the original result.

The initial scale acceptance profile is 25 independent owner identities, four
Sessions per owner, 100 concurrent Work readers, and 25 actively changing Work
views. Candidate targets on a declared reference deployment are p95 first
projection under 1 second, p95 active update visibility under 2 seconds, and
p95 Work catalog reads under 500 ms. These are unmeasured targets until a load
lane records database, server, browser, and Edge counts plus dataset sizes.
Two-second polling cannot establish a sub-two-second commit-to-render target;
active discovery needs a change feed or a measured polling budget with latency
headroom. Query count must remain bounded by pages and active Work views, not by
total historical events or task count. Passing this profile is a tested
baseline, not a claim of unbounded capacity. At 100 readers, 1.2-second branch
discovery adds about 80 indexed activity reads per second before task-graph and
catalog refreshes. This is a workload estimate, not a capacity result; the load
lane must record connection-pool waits and query latency. Deployments above this
profile need measured fanout or event delivery instead of assuming the polling
rate is free.

The reproducible read lane is
`scripts/load/work_surface_capacity_probe.py --profile cross-surface-100`. It
uses Work and branch identifier templates plus one access token per owner,
records bounded projection latency and response sizes, and can pair every read
with a foreign-owner request that must return not-found. Run it against the
same deployment window as database, API, browser, and Edge metrics; a dry run
prints the 25-owner/four-Session mapping without contacting the service.

Each authenticated read and mutation is scoped by the resolved principal and
workspace authority. A foreign owner receives the same not-found behavior as a
missing Work. Runs in different Sessions must not share cursors, attachments,
leases, idempotency keys, or provider bindings. Independent Sessions may
progress concurrently. If they share a physical checkout, the executor's
workspace observation and mutation lease serializes physical operations.
Read-only observations may run independently when the executor supports them,
while conflicting writes are serialized or return the executor's typed
base/conflict result. A physical directory is therefore not a Session-level
mutex.

A saved Session does not permanently own its checkout. Ordinary CLI startup
creates a fresh conversation in the selected directory; continuing a saved
conversation requires explicit resume. A new Session can bind the same
authenticated Edge materialization without changing the other Session's
binding, history, files, or Git state. Dirty files alone are not a reason to
resume an old conversation or reject a new one; verified Edge-to-Edge transfer
remains a separate operation.

Session execution debt remains Session-scoped: a live Run, unresolved tool,
explicit Controller authority or provider switch can block that
Session's own cancellation or binding change, but it cannot block an
independent Session in the same directory. The canonical binding generation
fences delayed work for its own Session. The executor-owned workspace lease is
the only physical-operation serialization boundary.

Once a Run and its owner are no longer active, a prior unfinished tool call
does not permanently block a new conversation turn. The model and streaming
client receive a general advisory based on existing admission evidence. A new call
may overlap an earlier external operation, so neither the advisory nor a new
Run claims that operation stopped; repeating it requires inspecting current
state. The same invocation identity is never automatically redelivered merely
because its result was lost.

Idle controller changes inspect actual Session execution occupancy under the
same canonical Session/Run fences as Run admission. An active child, paused Run
awaiting input, or terminal executor with a live owner lease blocks the change
even when no Controller writer lease exists.

## Unhappy paths

| Failure | Required behavior |
| --- | --- |
| No durable TUI Session | Explain the prerequisite; do not create a hidden replacement Session |
| Work creation retry or timeout | Resolve by idempotency identity and show the same Work, or an honest unknown result |
| Active Run blocks promotion | Return a typed conflict; preserve the original Session and allow retry after it settles |
| Missing/foreign Work or branch | Return not-found without disclosing whether another owner has it |
| Concurrent write | Preserve readers; use branch controller and Session admission contracts, and make the loser retryable |
| Stale controller after handoff | Fence its next mutation and keep its read view available when authorized |
| Web stream or browser disconnect | Keep execution unchanged; reconnect from a durable cursor |
| Target Edge offline or under-capable | Do not change provider; name the missing capability or reconnect action |
| Target Edge has no authenticated materialization identity/root | Refuse the switch and request a fresh authenticated registration; hostname, executor labels, and registry row ids are not proof of physical ownership |
| Dirty, untracked, or mismatched workspace | Reject the initial Edge switch; require a clean verified target tree and explain what must be re-created |
| Source Edge lost during a tool call | Preserve ambiguous side effects as unresolved; do not replay until the invocation ledger proves retry safety |
| Source stops before binding commit | Keep the old binding authoritative or show the last confirmed provider/revision |
| Target validation fails after binding commit | Keep the prior Edge fenced for this binding, preserve evidence, and show `Needs attention` |
| Disconnect or cancel races with transfer | Before binding commit, an abandoned preflight leaves the current provider unchanged; after commit, keep the new binding and admit no execution until resumed |
| Transfer races with a new Run | Serialize at canonical admission or binding compare-and-swap; exactly one transition wins |
| Different Sessions share a checkout | Admit independent Sessions; serialize physical workspace operations with the executor-owned lease and return a retryable result when it is unavailable |
| Old Session is idle in the selected checkout | Admit a fresh conversation after the Session-local execution-debt check; preserve old history and binding; do not require resume or a new worktree |
| DB or event service degraded | Show last confirmed revision and staleness; retry with bounded backoff |
| Duplicate or reordered updates | Reconcile by durable cursor/revision; never regress status or synthesize twice |

## Verification gates

- Unit/property tests prove controller and provider-binding generation fencing,
  monotonic projections, idempotent operation recovery, cancellation boundaries,
  and conservative treatment of ambiguous side effects.
- Runtime/database integration tests cover exact Session preservation during
  TUI promotion, multiple read attachments, competing controllers, stale
  controller submissions, duplicate starts, owner isolation on every operation,
  and multiple independent Sessions progressing concurrently.
- A cross-surface E2E starts Work through the TUI public entrypoint, opens the
  same `work_id` in Web, observes Run discovery plus task/activity changes from
  their authoritative revisions, and continues without creating another
  Session or Work.
- An Edge handoff E2E switches between settled Runs to a pre-materialized clean
  target, rejects dirty or mismatched workspaces, and races switching against
  Run admission, cancellation, target loss, capability revocation, duplicate
  retries, and ambiguous invocation outcomes. It proves there is never a period
  with two admitted writers for the selected workspace binding.
- A load lane runs the minimum scale profile above while checking p95/p99
  latency, query/page counts, stream reconnect cost, and tenant isolation.
  Live database and real Edge tests stay in opt-in lanes; deterministic offline
  contract tests remain required in fork CI.

## Current implementation audit

- An admitted Work planning tool applies an owner-scoped task graph patch in
  one revision-checked transaction. The resulting graph revision records the
  retry receipt. The Work goal includes the user's completion requirements.
  Explicit task attempt outcomes drive the task board and activity history.

- CLI `astra work start --workspace <PATH> --permission-mode deny <goal>`
  binds a new Session and starts turn one through local Chat. The workspace
  requires an explicit non-interactive permission mode. The CLI acquires the
  new Session’s execution lease before binding Work. A global `--name`
  sets the Session title, which defaults to `Work`. If acquisition fails,
  it reports the Session ID without binding Work or sending Chat.
  Both start paths require valid Work and branch IDs, a matching branch owner
  and the exact requested goal before starting the turn.
  As in Chat, a configured default does not pin the model. Only an explicit
  model selection does. Before creating a Session, local Work checks the
  model context window and requires an authenticated owner for native collaborators. The first turn
  reuses the same Offering and window without a second catalog lookup.
  If set, `HOME`, `ASTRA_LOCAL_STATE_ROOT` and `ASTRA_CLI_CREDENTIALS_DIR` must be absolute so changing
  workspace cannot move local state.
  Omitting both flags retains Server execution. Local Work never resumes an
  earlier conversation. Options can precede or
  follow the goal. Use `--` before literal goal text containing option names.
  Local Work and one-shot Chat resolve project instructions from the selected
  workspace. The runtime prompt contains the explicit system prompt, project
  instructions and any appended prompt in that order. `--no-instructions`
  skips automatic discovery only. These instructions never change the Work goal.
  Only regular files are loaded, once per file identity, including explicit
  `@file` prompts resolved from the launch directory. If a knowledge file
  aliases an instruction file, the complete instruction policy wins even if
  the file is skipped. Distinct sources retain project, knowledge, user order.
  Automatic instruction files over 64 KiB are skipped with a warning on stderr.
  Knowledge uses an 8 KiB excerpt. An explicit `--system-prompt @file` over 1 MiB returns an error.
  All CLI Work subcommands reject `--print`, `--resume`, `--continue`
  and `--session-id` before dispatch. The goal and each `--done-when` criterion
  must separately contain text. Together they must fit the 16 KiB Work limit
  before Session creation. An uncertain binding response gets one retry with
  the same Session and request ID. If binding is interrupted or remains unconfirmed, the CLI
  stops before sending Chat and prints `astra work binding <SESSION_ID>`.
  This read-only lookup reports the current Work and branch without requiring
  Chat history. It does not confirm which request established the binding.
  An interrupt during
  Session creation leaves creation unconfirmed. After binding, an interrupt
  during setup identifies the bound Session and states that Chat did not start.
  Before the first turn there may be no Session history to resume. The CLI
  offers `work show` and `work continue --use-goal` for the confirmed Work
  and branch on interruption or local collaborator startup failure.
  Recovery commands retain the endpoint and explicit profile. For sensitive
  endpoints the CLI asks the user to set `ASTRA_API_URL` before continuing.
  `--use-goal` sends the full current goal, including Done-when criteria,
  from the existing Work read. It cannot be combined with guidance or
  used on a non-delivery branch. Options may precede or follow guidance.
  Use `--` before literal guidance containing option names. The CLI and Server
  reject blank guidance and messages over 256 KiB. If submission is unconfirmed,
  inspect Work before resubmitting. The CLI does not resend a turn. It detaches
  the observer or releases control if the Server has already claimed it, and
  reports cleanup failures alongside the submission error.
  Work API major 2 requires `x-astra-work-api-major: 2` before admission.
  A mismatched client receives HTTP 426 before execution starts. The Web
  proxy validates `work_api_major` in the browser request and forwards the
  version as a header. An older proxy rejects the extra field. CLI, TUI,
  SDK and Web validate a single initial `work_turn_started` (schema 2) against
  the requested Work and branch before displaying content. Its `run_id` identifies
  the root. Its required boolean `requires_turn_complete` tells the client
  whether a completed or paused receipt still needs the Server's final answer.
  On durable replay, a pause or wait may precede a later resume. Clients
  retain the latest applicable root receipt through the SSE `[DONE]` marker.
  A missing marker or interrupted observation leaves delivery unconfirmed
  even if the execution completed. Reconnect using the original request ID.
  Replay starts at the beginning. Web keeps the previous preview until
  replayed text replaces it or confirmed completion clears an empty answer.
  Malformed answer or diagnostic fields interrupt delivery before clients
  render them or promote a partial preview to a final answer. Empty text is
  valid. Unknown event types remain extensible. SDK and Web treat malformed
  JSON data or EOF before `[DONE]` as interrupted observation.
  Explicit reconnects cancel the previous reader, reset the
  decoder and retain the admitted root identity.
  The Server filters child text
  before projecting stored deltas. Finite Rust Work HTTP requests, including
  controller cleanup, have a 30-second deadline per request.
  The Rust client and SDK allow five minutes for headers and between events.
  Heartbeats renew the idle window without limiting total execution time.
  For live execution, only a Server-owned `turn_complete` can replace the answer,
  including with an explicitly empty string. Event indices only identify log
  positions. On failure the root receipt's error or code takes precedence
  over earlier root diagnostics. A child result
  or an open HTTP stream cannot confirm completion. Incomplete turns exit
  nonzero in the CLI. If cleanup or refresh fails after completion, the CLI
  identifies the completed turn and warns against resubmission.
  Continuing uses the Work execution provider without the local workspace
  or permission flags and requires an explicit user command.
  Each Task Graph page must match the requested Work and branch. The CLI
  labels delivery status with the delivery branch and the plan with the
  selected branch and graph revision.
- TUI `/work start` promotes its current durable Session through the Server Work
  binding API, creating and binding a Session when the TUI is pristine. It
  reuses the Session on exact retry, and prints the Work id, the next action,
  and the Web `/now` entry point. There is no configured Web deep link yet. TUI `/work` opens an
  owner-scoped catalog with explicit Observe/Continue actions; Continue routes
  a Work-scoped turn through a TUI attachment, shows accepted-run lifecycle
  progress without feeding Work Session events into the current chat, and
  preserves partial/unknown results with an exact retry request id. There is
  no automatic Session resume.
- TUI `/work execution` reads the current Work binding, authoritative provider
  generation, and a bounded target directory without blocking the render loop.
  It is a read-only diagnostic surface; provider switching and retry are
  initiated from the Web Work card (or an equivalent explicit API client).
  It captures the session identity at submission, cancels stale reads when a
  session is rebound, and keeps target-directory failure separate from the
  current placement so the user can still diagnose the next write.
- Web `/now` lists the first 20 Server Works and refreshes that bounded page
  while visible. Opening a Work reads bounded, revision-pinned Server
  projections and the selected branch's authoritative activity. Visible Work pages discover remote Run
  activity with an owner-scoped single-branch read about every 2 seconds while
  active and every 30 seconds while idle. Active task graphs refresh their
  first bounded page about every 2 seconds even for TUI-originated Runs. Both
  loops pause in hidden tabs, add jitter, back off after errors, and avoid
  overlapping requests. Connecting to continue opens a branch attachment
  through the existing control service. Browsing and projection refresh use
  read endpoints without reserving or renewing an attachment. Switching Work
  or branch remounts the composer and closes only that browser stream. The
  durable Server Run keeps its own lifecycle. Load targets remain unmeasured.
- Web chat history imports Server sessions tagged `source=web_v1`; a TUI Session
  is not automatically inserted into the Web chat list. The Work page is the
  current cross-surface entry point.
- A task assignment is not evidence that its tools executed. Tool invocation
  decisions freeze the producer Run and exact Work/branch/item revision/attempt
  before dispatch, and the canonical journal retains that attribution even when
  completion persistence fails. Harness replacement checks count actual executed
  invocations, including failed outcomes, rather than treating a claim as a side
  effect. Missing, conflicting, or stale attribution cannot certify that a
  cancelled task remained unexecuted; replay uses the original frozen decision.
  Pipeline-intercepted skill executions freeze the same attribution before
  execution. Already-loaded skill receipts are suppressed, not executed; a
  subsequent admission rejection remains rejected.
- Work now has a durable execution-selection record keyed by isolation domain,
  owner, Session, and branch. Authorized admission pins the canonical Server
  sandbox or records an authenticated Edge placement. A read never creates or
  rewrites the binding: an uninitialized Work reports that state and becomes
  initialized when its first provider is admitted. API callers cannot choose or
  override an existing selection.
  Run admission checks the selected generation while holding the canonical
  Session authority, and tool dispatch checks it again in the same transaction
  as Run action admission and the invocation claim. A selection change is
  rejected while explicit Controller authority, an active Run or live execution lease, or a prepared,
  dispatched, or outcome-unknown invocation remains active. Exact composite-key
  reads and the existing owner/Session/state invocation index keep coordination
  scoped to the affected Session; dispatch does not lock the selection row, so
  the binding fence adds no serialization to parallel tool fan-out. Live
  MatrixOne coverage exists for owner/Session isolation, stale generations,
  switching-state admission, busy-switch rejection, and same-directory
  multi-Session admission, but this environment cannot execute those database
  tests. Dispatch rechecks only the Session binding generation in the same
  transaction as Run action admission and the invocation claim; it does not
  issue a physical-workspace claim query or write. A physical identity is still
  derived from the persisted materialization identity and authenticated
  canonical checkout root for executor-local coordination; hostname, executor
  labels, and connection registry ids are never used as a checkout fallback.
  The identity file lives in Edge local state rather than the repository, so
  attestation does not manufacture a dirty workspace.
- Reopening a Work reads its current branch and committed Session transcript.
  Work saved-progress capture, its Web panel, and its workspace snapshot
  upload/download protocol are retired.
- Work branch-control operations and Session handoff already implement
  authorized client-controller transfer with fencing and effect sealing. The
  Web force-takeover copy currently says `Moving this Work here`, which can be
  mistaken for Edge or Run-owner transfer; the UI must name it as taking control
  on this device.
- Work creation/promotion is owner-scoped and idempotent; foreign-owner reads
  return not-found. Runtime DB tests cover preserving the existing Session,
  multiple read attachments, and exactly one winner among concurrent writers.
  The public Work execution/turn regression also proves that a persisted Edge
  binding is carried into Web admission without exposing the internal Session
  id; it does not claim a live Edge relay or socket dispatch.
- Edge registration, capability advertisement, connected-provider routing, and
  the Edge-to-Edge switch API/Web flow exist. The switch is fail-closed when
  either materialization lacks an authenticated identity/root, when the source or
  target attestation changes, or when another Session claims the same physical
  checkout. Live database and real Edge cross-surface tests remain opt-in; the
  checked-in offline contracts cover request identity, target bounds, stale
  generations, and the TUI read path. A Server binding has no source Edge
  materialization, so Server-to-Edge conversion is outside this handoff
  contract. Automatic Server Run-owner recovery is still not a production
  consumer.

The current implementation status and owning contracts are tracked in the
[runtime lifecycle](runtime-lifecycle.md), [durable runs](durable-agent-runs.md),
[Edge-cloud execution](edge-cloud-execution.md), and
[client surfaces](client-surfaces-and-deployment.md). The between-Run Edge
provider transfer is implemented behind the durable binding and attestation
contracts; a deployment should still enable its live Edge/database lane before
calling the full cross-surface E2E verified. Activity polling and multi-user
capacity targets remain unmeasured. Server Run-owner crash recovery remains
unsupported until its production recovery consumer and separate lifecycle E2E
exist.

## Raw conversation history

Work transcript pages return available committed raw messages bounded by the
canonical Context cursor. They do not maintain or certify a second transcript
projection head. The response cursor identifies the canonical snapshot; it is
not an independent assertion that every historical diagnostic has been copied
into transcript storage. Uncommitted active-turn rows are excluded. Ordinary
Run completion commits original conversation rows and Context together;
reasoning and interaction diagnostics retain their own trace/event surfaces.
