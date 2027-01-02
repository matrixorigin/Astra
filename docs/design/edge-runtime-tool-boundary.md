# Runtime tool boundary

> Status: target design contract.
> Last updated: 2026-09-03.

Runtime tool boundary defines what may execute in which authority domain. It is narrower than provider routing: routing decides where a tool goes; this boundary defines what each runtime is allowed to do once selected.

## Ownership

This document owns:

- local executor authority boundaries;
- workspace root and path authority;
- shell/file/git side-effect boundaries;
- server-safe runtime constraints;
- sandbox separation;
- result containment and redaction boundary.

It does not own:

- provider priority and fallback, owned by [capability-system.md](capability-system.md);
- Edge/cloud composition, owned by [edge-cloud-execution.md](edge-cloud-execution.md);
- Web surface behavior, owned by [web-agent-runner.md](web-agent-runner.md);
- permission policy, owned by [safety-and-permissions.md](safety-and-permissions.md).

## Runtime domains

| Domain | Authority |
| --- | --- |
| Server control plane | Astra cloud state, metadata, run/session/task/artifact operations. |
| Server-safe runtime | Explicitly configured cloud-safe tools such as configured `web_fetch` or sandboxed service tools. |
| Edge/CLI local runtime | User-owned workspace, local shell, file, git, local network, local MCP. |
| Request-scoped MCP | Explicit remote API operations under request/session binding. |
| Cloud workspace runtime | Externally provisioned workspace runtime with declared isolation and transport. |

## Server boundary

The server default runtime must not imply:

- arbitrary host shell;
- arbitrary host file read/write;
- git mutation on user workspace;
- user-local browser/session identity;
- private network access;
- local MCP server access.

Server may expose a tool only when a provider contract explicitly grants that capability and safety policy permits it.

CLI-local and Edge providers omit `publish_artifact` from discovery. The
server workspace adapter requires an artifact store and cannot implicitly
publish a path owned by a remote executor.

A skill fork isolates model context while inheriting the parent's selected
execution boundary. For a selected Server sandbox, its file executor and
sandbox policy use that exact root; a missing or relative root is rejected.
Edge and Cloud workspace paths remain with their respective providers and
must not become Server-local filesystem roots.

A managed Server sandbox records the selected executor identity in its
Workspace source. Its owner, session, executor, root and physical capability
are immutable; a later run may update only nonphysical metadata. Patch export,
apply and commit resolve the current Work binding through that same selected
provider. Another instance must skip the operation without claiming it,
changing its recovery time, or turning a missing local directory into failure.
After waiting for the physical workspace lease, the executor rechecks the
binding and provider identity before durable claim or Git access. Existing
operations with unknown external effects remain reconciliation work; affinity
does not authorize replay of a mutation.


## Edge boundary

Edge/CLI local runtime may expose local capabilities only within declared authority:

- selected workspace root;
- permission policy;
- sandbox mode;
- user identity and local environment;
- provider health and binding lifetime.

Path authority must be checked before execution. A model-provided path is not authority by itself.

At interactive HTTP startup, the CLI registers its process and workspace
before starting the heartbeat. One connection failure or transient server
error can retry the registration within the same deadline. A failed registration
leaves a local warning with recovery guidance. This never retries a user turn
or tool invocation, and normal turns require no extra registration. Native
connections continue to own their WebSocket lease.

File tools, edit preimages, and content digests require regular files. Shell
commands may interact with streams under normal permissions. Recording a
successful command must never wait for a pipe peer. Metadata and counts
(`stat`, `file`, `wc`) do not establish read-before-edit evidence. Inferred
shell read targets can establish freshness for anchored edits only. Whole-file
replacement requires separate evidence of the complete current contents.
Redacted reads and edits of visible fragments cannot grant that authority.
Shell read tracking does no filesystem I/O. For a single inferred target
with nonempty stdout, each resolved shell path retains the eight most recent
distinct pairs of requested path and output digest. Repeated reads refresh
the matching pair. A partial view does not replace the previous pair unless
it ages out of this bounded history.
Batch edits look up the original spelling and the canonical key, then require
an exact digest match against the sandbox-approved file. The CLI does not
collapse `..` across symlinked directories. Cache eviction follows observation
order, independent of file modification times. Different path
spellings may therefore require an explicit read. Mixed, partial
or filtered output cannot certify unseen bytes. Use `read_file` for explicit
source reads or `str_replace` with an exact anchor for a local change.

`read_file` uses inclusive, one-based line bounds. When both bounds are
positive but reversed, both local and Server executors read the ordered range;
missing bounds and invalid values keep their usual meaning. Tool status and
deduplication use the same ordered range while the original arguments remain
available for audit. The executor can cache source bytes and check freshness
across requests. It does not infer which lines a particular model has seen
from other reads on that executor. Identical reads return the same source
under the same budget, including when several agents share the checkout.
With `outline=true`, the same range selects declarations by their starting
line. Parse the complete source to retain nesting and absolute line numbers.
An empty selection reports no matches in that range. A paged outline keeps
declarations from the same source line together. The continuation starts at
the next declaration and preserves the requested end line. If one group is
too large, the result points to that source line and the next group. A
sampled preview makes no promises about unread source. Neither an outline
nor a preview grants full-read or overwrite authority.

Ordinary text reads have an 8,000-character presentation budget; an explicit
line range may use up to 24,000 characters. Source size, byte limits and
context pressure can make either result smaller. When complete numbered lines
are omitted, the result identifies the actual delivered boundary for a follow-up
range. If the first line alone exceeds the budget, the reader preserves its
head and tail around one omission notice. A partial line grants no full-read
or overwrite authority. When an ordinary read can only return a sampled
outline, the CLI directs the model to read the target range and apply an
exact edit with `str_replace` or `multi_edit`.

The CLI runs adjacent eligible reads concurrently and preserves order across
writes and approvals. Every eligible attempt, including a single read or an
approved retry, uses the same process-wide capacity. Waiting for approval
and delivering callbacks do not occupy execution slots.
Generic retained tool results also provide a larger initial preview within the
existing inline budget; the artifact handle remains available when the full
result does not fit.

### Foreground Bash output

The CLI keeps command output in the existing private task capture, bounded by
the task retention limits. When an inline result cannot represent all output,
it provides the task ID for `task_output` if those controls are available.
Timeout, cancellation and capture failures identify output as incomplete while
preserving the observed execution result. The task's output can be evicted
under the existing retention budget or become unavailable after session close.

When a different run queues independently executable work on the same stream,
the CLI can release a retained foreground wait. The same rule applies when
the work arrives in one read or during command preparation, including for
child runs without foreground UI. The queued request must be independent of
every waiting owner. Scheduler contention allows a new shell up to 150 ms
from the start of its foreground wait to finish inline. Explicit yield,
cancellation and user release still take priority. A detached shell reports
a running result, which cannot resolve an earlier failed validation. A task
ID alone may refer to retained output from a finished command.
The original command keeps its task ID, owner and
deadline. Each request still passes the ordinary approval
and execution gates. A release never grants permission or cancels a command.
Large task output previews put observation status, the cursor if available,
and other control fields before a bounded log sample.
`task_output` returns a snapshot by default. `block=true` or a positive
`timeout_ms` requests a bounded wait. Explicit `block=false`, pattern searches
and historical reads keep snapshot semantics when given a timeout. A live
fanout group and its child aliases wait on the same parent-run notification
until attention, termination, release or deadline. Observing status never
collects child results. A timeout or release leaves the task running.
A read retains the status it sampled even if the producer finishes before
the CLI attaches control information.
Blocking observations use the smaller of the five-minute cap and any
admitted command limit. With `block=true`, omitting `timeout_ms` requests
30 seconds. When the cap shortens an explicit or default wait, the CLI
reports `timeout_cap_ms` for shell and delegated tasks. A shorter enclosing
deadline still applies. For an inconclusive shell result, check captured
output before claiming that every step succeeded.
When a live handle still reports a running or stopping process, the CLI
returns that status and available controls even if it has no output snapshot.
This status-only observation supplies no output offset or completion receipt.

The foreground Edge executor has no task reader. It returns a bounded, redacted
preview and states when output is truncated or incomplete. Neither executor
writes command output to the workspace unless the command explicitly does so.

File outlines use the shared AST parser for supported languages, including
Python stub, JavaScript module and TypeScript module extensions. Unsupported
languages and comment-only files do not acquire signatures from text-prefix
heuristics. Outline signatures are redacted for display and do not establish
full-file delivery or authorize replacement. A bounded prefix is identified as
partial content; its measured line count does not describe the unread suffix.

Credential read views preserve assignment syntax and replace only the secret
value with an opaque reference. Presentation boundaries retain complete,
canonical non-secret reference envelopes across processes; this does not grant
edit authority. Only the source executor can authenticate the reference and
resolve one unchanged, unambiguous source span. Adjacent raw secrets remain
subject to redaction, and display-only markers cannot authorize edits.


### Server-owned execution

The CLI admits one Server-owned loop; local tools execute only through the
Server's authenticated callback requests. Missing terminal execution evidence
does not transfer continuation authority to the CLI. The adapter preserves
observed results and usage, reports a typed protocol failure, and leaves an
unsettled run under Server authority. Explicit user cancellation and output
failure continue to use the existing physical-run cleanup path. The adapter
must not replay tools or open another admission to complete an incomplete stream.

After local execution, the CLI retries transient result-delivery failures with
the same scoped request and result hash. The tool itself is never replayed.
Delivery retries remain bounded and stop on cancellation or a permanent
rejection; an already-started credential rotation is settled by its existing
owner even if the caller stops waiting. Only a Server acknowledgement marks
the result delivered. After the receipt window has elapsed, a short best-effort attempt
may still retain a late result; its acknowledgement does not prove the current
round consumed it. Unrepeated delivery makes no additional queries. Delivery
uses at most 16 concurrent callbacks per CLI process and at most four active
callback tasks per stream, without holding a tool-execution permit. Queued
results retain their original delivery deadline; congestion can therefore
cause a result to expire without being sent. Completed outputs are shared with
their callback rather than copied while waiting, but their total size and the
number of concurrent streams are not bounded by these limits. The limits are
per process, not a cluster-wide bound on Server work.

While a tool batch runs, the SSE reader pauses further reads after accumulating
one MiB of later executable work. It processes the whole already-received
network chunk first, including a terminal event in that chunk; consequently
the pending size can exceed the threshold by the size of that chunk. Terminal
events in later chunks wait while backpressure applies. Callback failure
warnings are best effort when the output channel cannot accept them; the final
typed failure remains authoritative.

When durable dispatch is configured, an uncertain write does not release a
local waiter: the write may have committed before its acknowledgement was
lost. The same result can be retried; a different canonical result after
credential redaction is rejected. Explicit local-only hosts continue to use
the local ledger.

The Server consumes callbacks as they arrive and assembles each batch in request
order. A received timeout or cancellation is a confirmed tool result. Only a
missing or locally truncated receipt needs an exact durable recovery read.
Normal waiting performs no database reads. An observer can read a live callback
while the original execution retains its full output and callback window.

For an interactive `edge_ledger` binding, the original execution stream carries
tool requests for the run and its delegated children. Dropping its receiver
signals disconnection immediately, including while event persistence is pending.
It stops further approval, admission and live delivery. An outbox commit may
already have taken effect when its acknowledgement is lost. Execution requires
separate evidence. Previously published requests share a ten-second receipt
window. The approval owner closes registered, unstarted approvals within that
window and reports any unconfirmed closure with the result.

The existing bounded replay cache binds each submitted call to its executor,
canonical tool and arguments, and original Work attribution. Recovery checks
these facts before applying current approval policy to fresh calls. A conflicting
call, or a callback with no proof of its original request, yields an unknown
outcome with automatic retry disabled. A late callback can settle the original
dispatch.
A confirmed refusal stays unstarted. An exact receipt read already in flight
continues across disconnection. Replaying a known request uses its local
receipt or one exact durable lookup with a one-second deadline covering both
queueing and storage. New requests on a closed binding perform no durable
lookup. Only a confirmed callback digest can acknowledge an HTTP retry. When
evidence has expired, effects remain unknown.

A batch stop prevents new dispatch. Each sibling retains its own result,
including when an earlier request stops the batch. The model receives confirmed
results and explicit uncertainty for missing receipts. It may answer from that
evidence or use other available tools. User guidance keeps its normal priority.
Other observers and independently connected User Runners keep their own lifetimes.

On an attached stream, independent tool deadlines can still expire at
different times. Each ordinary timeout gets its own one-second final read.
The existing replay cache retains up to 4 KiB per consumed tool receipt.
A larger receipt retains execution certainty, possible side effects and the
producer’s recovery evidence. Replay prefers the full durable result when
available. The local summary marks omitted output. Eviction or a process
restart can remove this process-local evidence.

The Rust client sends approval, user-prompt, and provider-interaction answers
with their original request IDs. If the connection breaks before a required
receipt is complete, the client can replay the same answer once. This includes
an HTTP/1 response framed by connection close when the required JSON is
partial or wholly missing, even without a media type. A complete conflict receipt within 8 KiB preserves the Server's error code. If that body
exceeds the limit or the replay ends before new headers arrive, the client
reports the observed HTTP 409 and explains why the disposition is unknown.
A response to the replay takes precedence. Approvals read the bounded receipt
so a queued decision waits for its durable outcome. User-prompt success uses
the response status. The native CLI also acknowledges success at the
headers and surfaces definitive rejections such as HTTP 403 immediately. A
typed 409 uses the remaining question budget and retains its status if the
receipt stays incomplete. The CLI waits on the already-open stream for the terminal
answer within the original question deadline. After losing the first POST's
headers, even a replay rejection leaves the first submission unconfirmed. An
HTTP 502 or 504 on the answer POST also leaves acceptance unknown. The
CLI gives the same stream up to 500 ms of the remaining budget to confirm it,
then reports the failure category, HTTP status when available, and that the
original answer may already have been recorded. These safe details reach the
native tool result and the warning log. If the stream
ends abnormally after the user answers, the same bound lets an in-flight POST
supply its receipt. If the Server accepted the answer but the stream closed or
timed out before a terminal event, the CLI reports both facts. A terminal
stream event settles immediately. Opening the stream preserves an HTTP rejection and
captures up to 8 KiB of its diagnostic within one second or the remaining
question budget, whichever is shorter. The CLI resolves the admitted session’s
current credential for every approval and native answer POST, including replays.
Provider API callers can still read the
bounded JSON receipt, including its queued disposition.

If delivery cannot be confirmed, the Server retains run authority; a client
disconnect does not establish that an outstanding tool stopped. When multiple
callback deliveries fail, the existing interruption reports their scoped run
and request identities and errors, with authentication failure taking priority.
An unconfirmed side effect must not be repeated to manufacture a receipt.

The CLI names a local tool outcome only when it matches the failed callback’s
run and request.
The workbench keeps the technical details locally and reads the current session
status on demand. Checking status never resends a tool or submits a draft.

A Server-issued read-only ceiling belongs to its exact tool request and travels
through parsing, batching and execution. Stream completion cannot clear that
ceiling while the request remains pending. Local approval cannot widen it.

Task observation uses the shared millisecond wait contract (30 seconds by
default, bounded to 1–300,000ms), capped by the selected resource policy. The
Server-issued command cap and immutable delivery deadline bound the CLI wait;
the existing settlement reserve is excluded from observation work, including
after admission delays. Expiry can return a running-task snapshot. Interrupting
an in-flight observation reports that the observer started and ended; it does
not claim the task stopped or the parent run was cancelled.

A classified callback failure takes precedence over a non-authoritative,
unclassified stream closure. The original transport message remains secondary
context. Concrete selected errors and owner-stamped terminal outcomes retain
their authority; an unresolved callback never authorizes re-execution.

CLI output bounds use per-tool caps and supplied context pressure. Executor
lifetime output volume is not retained-context occupancy and no longer reduces
later reads. The full-file size gate, ranged access, delivered coverage,
redaction and session-owned artifact handling remain in force.

The shared default file executor caps text inputs to `read_file` and `symbols`
at 10 MiB. Range and outline reads through this executor use the complete bounded
source for line numbering and redaction. For larger text files, use `grep` over
a narrow scope or inspect a smaller source. Content-mode grep accepts
`context_lines` per side, defaulting to 0. `before_context_lines` and
`after_context_lines` override their respective sides, including with zero.
Each effective request is capped at 10 with a notice when reduced. `offset` skips
result lines and `head_limit` selects the page size (default 100). Zero removes
the page limit without changing capture or delivery bounds. For both `grep`
and `glob`, the executor fits whole records into a page of up to 10,000 bytes.
The model budget includes room for the continuation offset and warnings so
readers can page directly without artifact access. The offset counts records
actually shown. If capture stops before ranking finishes, the first page may
show a labeled sample without a continuation. An explicit sort, later page,
unlimited request or empty sample requires narrowing the search. This also
applies to file names and match counts. A bounded page from a complete index
remains pageable.
Grep keeps a bounded window around a match before applying the shared result budget. Both external
backends preserve credential redaction across pipe reads and records. A record
above 1 MiB includes an excerpt of its retained redacted prefix and a clipping
notice. If the display matcher cannot locate a native match, grep keeps the
normal display prefix and marks any omitted suffix with an ellipsis.

Single-line content searches with a finite page limit ask the native matcher
for at most the page end plus one match per file, for both file and directory
targets. Both backends keep the filename delimiter and normalize CRLF before
measuring or caching rows.
Directory searches rank a bounded index of locations after ignore filtering.
If a selected file needs a second scan, the same backend follows only the
paths leading to the selected files under the original deadline. An interrupted
second scan returns the verified prefix of the page with its cancellation or
timeout status. If a completed scan cannot verify the requested rows, grep
marks the result inconclusive and offers a narrower search. When the body
budget fills, grep returns the sorted prefix with a truncation notice.
Optional scope labels use the matched filename and line number,
the symbol reader's input limit, and the same output budget as the match.

Missing relative paths can trigger a candidate search. An async invocation
yields during enumeration so a transport sharing its worker can deliver
cancellation. The Server checks the invocation token again before publishing a
prepared file mutation and recording it in the journal. The search visits at
most 20,000 directory entries, checks a two-second budget between filesystem
operations, and observes the invocation cancellation token when supplied. An
exhausted search returns an error before any file mutation.

Bash command time is carried by the Server's `command_timeout_cap_ms` request
metadata. The separate delivery deadline includes callback settlement time and
must not extend the command budget. Missing or invalid command authority rejects
a Bash request. Model arguments remain unchanged for approval, invocation identity
and journal evidence. Runtime controls are never injected into those arguments.
Default duration hints interpret options in the context of each wrapper, so
`timeout 5m env -i cargo test` retains the test workload budget. An explicit tool budget and the server cap
still apply independently of the wrapper's own deadline.

Ordinary shell execution uses the selected provider's permission, sandbox and
process-coordination boundaries. Optional bounded observation is evidence, not
an execution prerequisite. The executor records pre-start rejection separately
from started success, failure or cancellation; unavailable observation cannot
turn either into a permission denial. A started command deadline carries typed
`tool_timeout` evidence even after its process scope is settled. Cancellation,
timeout and lost outcomes can leave partial effects and must not be replayed
merely to obtain evidence. A successful `task_output` observation can describe
a timed-out or cancelled command. Display and journal summaries use the typed
process outcome even when stdout contains a conflicting exit-code string.

Command output can establish a current state, including an already-satisfied
request or an absent directory, without claiming this invocation changed it.
Neither a zero exit status nor a generic filesystem delta proves arbitrary task
correctness. Domain tools and canonical Work retain their own result contracts.
Inspection, diagnostics and checks use the same command tool. The executor
reports the actual output and exit status without a whole-workspace fingerprint
or a separate verification mode. Declared checks are explicit runtime contracts;
a successful invocation does not prove workspace exclusivity or that no other
process will write later.

### Rename authority

The CLI may modify symbol references only through an active semantic LSP backend
with a position-based rename request. A text search cannot prove symbol identity
across scopes, comments, or strings and must not authorize file modifications.
An explicit `dry_run=true` request may produce a clearly labeled non-semantic
text preview; it never applies edits or claims semantic reference coverage.
Missing or failed semantic backends return an actionable error, not a text-based
mutation fallback.

### File-edit publication

File-edit tools commit the prepared bytes. Write and replacement requests use
the shared deterministic line-ending and trailing-newline normalization;
LSP edits publish their computed candidate exactly, preserving bytes outside
the selected ranges. They do not implicitly launch formatters. Formatting and build checks are explicit tool calls through the
existing owned shell lifecycle, with its approval, deadline and cancellation
boundaries. A successful `write_file` proves publication, not syntax validity;
replacement tools retain their independent parser-based structural checks and
explicit `allow_structural_change` control.
Text replacements reject invalid UTF-8 before changing file bytes or recording
journal entries, rather than silently replacing unrelated bytes during decoding.

The CLI file-state guard compares current bytes with the captured content
digest; a modification-time change alone does not invalidate read authority.
Only a confirmed missing target may proceed without tracked content identity.
Metadata, content-read and state-lock failures reject validation. Whole-file
overwrites still require complete content authority, and publication retains
its independent prepared-preimage check.

Single and batch replacement candidates share the same matching owner, including
quote-normalized ambiguity rejection, quote-style preservation and structural
validation. Batch edits resolve sequentially against the current candidate;
exact anchors may target an earlier edit's result, while a stale fuzzy anchor
cannot overwrite a previously fuzzy-edited region. Region coordinates follow
byte-length changes between edits. A failed preparation publishes no files.

CLI same-file batches supply an authorized bound target and captured UTF-8
preimage to the shared candidate owner. The physical target determines content
normalization. Before publishing a write or replacement, the CLI resolves
the original path again under the current sandbox policy and checks the
admitted target. For a multi-file edit this check follows preparation of
all candidates. The CLI records the committed bytes in its local journal.

File deletion binds the parent and reads the preimage at the admitted target.
It rejects a symbolic link in the final path component and rechecks the target
before removal. Script callbacks recheck the selected workspace after acquiring
additional checkout leases.

The shared `fs_ops::Prepared*` owner stages files using exclusive sibling
creation and checks the captured preimage immediately before publication.
New files use no-clobber publication. The workspace lease coordinates Astra
writers; preimage checks are not an OS compare-and-swap against external editors.
Multi-file edits prepare and validate all candidates before publishing;
`PreparedMultiPathEdit` also stages the complete group first. Publication is
atomic per file, not across the group. A partial failure must identify the
already committed paths through the typed tool receipt, including LSP edits.
Journal after-state, read evidence and displayed diffs
must describe the bytes actually committed, not an implicit later rewrite.

## Cloud workspace boundary

The current implementation has no production `gateway_relay` or
`sandbox_resident_agent` execution adapter. These bindings retain explicit route
metadata and fail with `transport_unavailable`; they never fall back to
Server-local execution. A future provider must use the canonical owned
invocation boundary and supply real enforcement evidence.

A cloud workspace runtime is not the same as the Astra server process. It requires explicit provider binding and isolation metadata.

Required metadata:

```text
workspace_id
runtime_id
provider_id
transport
isolation_backend
workspace_root
authority
fallback_policy
```

## Side-effect boundary

Side-effecting tools require stronger checks than read-only tools.

| Side effect | Requirement |
| --- | --- |
| File write | workspace authority and mutation permission. |
| Shell command | executor provider, sandbox/policy approval, timeout. |
| Git mutation | workspace authority, user policy, clear target repo. |
| External mutation | explicit API authority and approval policy. |
| Credential access | deny by default unless dedicated secret provider authorizes scoped access. |

Filesystem path authorization is owned by `astra-sandbox`. In Standard and Strict
isolation, relative inputs must stay within the selected workspace after resolving
symlinks and parent components, including nonexistent tails. Additional directory
grants apply to explicit absolute inputs; they cannot authorize relative traversal.
CLI and shared filesystem tools use this same resolver. Explicit Permissive mode
retains its broader authority and bypass-immune credential exclusions.

### Workspace observation coordination

Local shell and typed workspace writers must serialize each executor-owned
pre/execute/post observation window across Astra processes without placing the
coordination authority inside the tool-writable workspace.

The CLI checks this host prerequisite before submitting a turn that advertises
locally bound workspace writers or shell tools (including deferred tools).
Text-only and read-only surfaces do not require it. Unsupported hosts fail with
an actionable local setup error before model execution; admission also rechecks
the same trust boundary. Tool-level refusals use the non-retryable
`workspace_host_unsupported` kind, distinct from a missing workspace binding.
A CLI preflight refusal preserves `error_kind=tool_unavailable`,
`error_code=workspace_host_unsupported`, non-retryable metadata, exit status `1`,
and `server_admission_not_dispatched=true` in terminal JSON. It creates no Run,
execution journal entry, accounting reconciliation, or usage publication. Human
output retains the stable code and administrator guidance on stderr even when
stdout uses JSON or stream-json. Interactive refusal uses the existing
not-started settlement: the draft, recovery guidance and tool restrictions remain
available for a later attempt.

Rebinding a workspace or changing cache roots cannot repair a host whose
coordination directory is not trusted; use a supported host or have its
administrator provision the required root-owned sticky directory.

- Linux uses a root-owned sticky temporary root, a kernel-owned abstract Unix
  socket name for each workspace generation, a per-UID integrity witness, and
  inotify-backed sticky tamper evidence.
- macOS uses the root-owned sticky `/private/tmp` root, a deterministic OFD
  record-lock byte on that protected directory inode for each workspace
  generation, a per-UID integrity witness, and kqueue vnode-backed sticky
  tamper evidence. Witness watches retain the admitted file description;
  opened binding descriptors must match the captured device, inode, and file
  type. Event polling rechecks permanent revocation under its mutex so a
  concurrent reader cannot accept an already-revoked generation.
  A contender first reserves its byte with a shared OFD lock,
  then probes for any other description through a hypothetical exclusive lock.
  Concurrent contenders can retreat together, but cannot both be admitted;
  process-diverse jitter restores progress without a machine-global admission
  gate.
- macOS watcher admission atomically reserves the kqueue descriptor and every
  duplicated witness or opened binding descriptor before opening any watcher
  files. The process-wide budget is the smaller of one quarter of the current
  `RLIMIT_NOFILE` soft limit and the soft limit minus 64 descriptors of
  headroom. Watched paths consume that same budget. Transient capacity shortage
  releases admission locks and waits
  within the caller's remaining monotonic deadline. Exhaustion returns typed
  `WorkspaceLeaseFailure::WatcherCapacity` facts with active/requested/limit
  counts, carried into tool result fields as `reason: watcher_capacity` and
  `watcher_descriptors`. These are the last observed capacity counts. If a retry
  uses the remaining deadline before reaching watcher admission, expiry retains
  that observed refusal instead of reclassifying it as workspace contention.
  A definitive cancellation, binding failure, or ownership failure still wins.
  It does not instruct the caller to wait for an operation
  in this same workspace. A zero limit or a watcher larger than the budget
  rejects immediately with `retryable: false` and a resource repair action.
  Cancellation, failed registration, and lease drop
  close descriptors before releasing the reservation. The budget covers
  watcher-owned descriptors, not all runtime files/sockets; unrelated resource
  exhaustion still fails closed. Lowering the soft limit does not revoke
  existing leases, but subsequent admission uses the new limit.
- Kernel ownership must end automatically when the holder process exits.
  Replacing or unlinking a witness or workspace binding must not admit a second
  generation, and any observed tamper revokes receipt authority permanently
  for the active lease.
- The Unix observation protocol still refuses unsupported hosts. The native
  Windows CLI offers foreground PowerShell through a separate Windows process
  owner. A machine-wide kernel event serializes invocations across checkouts.
  The executor starts the system PowerShell suspended, assigns it to a
  kill-on-close job and only then resumes its primary thread. Failure to acquire
  either the lease or the job prevents execution. The job contains descendants
  for cleanup. It does not provide filesystem isolation or Unix write receipts.
  Commands run with the local user's rights after normal policy and approval
  checks. Bash and typed writers requiring the Unix protocol remain unavailable.

Workspace lease admission uses the asynchronous options APIs with explicit
cancellation and wait budgets. Observation, mutation, and opaque writer APIs
return `Result<_, WorkspaceLeaseFailure>` with typed admission failures. The unused synchronous acquisition APIs and
no-options observation wrapper are retired from the Rust source API. Process
coordination, generation watches, diagnostic paths, and guard cleanup remain
shared; tests exercise the same acquisition paths as executors.

Native collaborator delivery delegates workspace serialization to the CLI tool
executor. It does not hold a workspace lease while asking for approval or acquire
the executor's lease a second time. After acquiring the lease, the executor checks
the current permission attachment, workspace and executable identity before
dispatch; queueing cannot preserve revoked authority. Lease waits respect the
invocation deadline and cancellation. The Linux CI composition test drives the
authenticated WebSocket owner through this executor and the production process
supervisor, including contention, cancellation, expiry and changed admission.

Native discovery's physical process lifetime covers its complete caller budget;
handshake/authentication and model-list waits cannot renew that cutoff. A typed
collaborator uses its admitted whole-stage deadline when present; absence of a
work deadline does not install a command-timeout fallback. Initialization and
authentication remain bounded control exchanges, independently of the active
turn and each command's limit. Physical Edge detach cancels and settles owned
execution before another attachment serves work; its journal retains results
for reconnect replay. This is separate from a client UI disconnect, which does
not revoke the Server's durable execution authority.
An explicit model request cannot be replaced by a provider default merely because
discovery is unavailable; only unconstrained or explicitly accepted defaults may
omit the selector.

Linux runtime authorization remains canonical. The native sparse filesystem
also exposes a platform bootstrap alias only when its current resolved target
is in the approved runtime requirements. Sensitive-path rules cover both views;
Codex's explicit minimal bootstrap preserves the logical loader paths only when
all existing platform runtime roots are approved. Its additional `/etc` and
inherited `/proc` views remain denied; filesystem-root read is never granted.

Receipt attribution and execution coordination are independent. A completed
foreground process group may be too weak to authorize future fingerprint-based
receipts: an escaped descendant could write later. That uncertainty quarantines
receipt attribution, but does not by itself revoke a healthy coordination lease
or prevent the next command. Unsettled execution ownership and a replaced or
tampered binding still prevent admission. Every receipt-producing path must
check receipt authority independently of the coordination check used to launch.

Receipt-attribution quarantine is retained per workspace observation root for
the executor process lifetime, not per conversation. It prevents new attribution
receipts, while healthy execution coordination remains independent. Explicit
verification records the observed command result and does not require a
fingerprint. Quarantine diagnostics log a root digest, not local paths or shell
input. A new conversation does not clear quarantine; before restarting
the affected Astra or astra-edge process, verify that earlier background work
has stopped. Restart alone does not stop escaped descendants or prove safety.

### Prepared directory inspection

Prepared Unix Bash invocations inspect targets through the same retained
workspace and working-directory handles used for execution. Directory acquisition
walks each component without following symlinks. Target inspection resolves
symlinks with bounded traversal and checks directory ancestry by identity; it
does not assume that an existing `/dev/fd` entry supports child-path lookup.
On Linux, traversal and identity handles use `O_PATH`, so acquiring the filesystem
root or workspace ancestors does not require directory-read permission from
Landlock. Actual file reads and directory enumeration still open separate readable
handles and remain subject to the selected provider's filesystem allowlist.
The OS sandbox remains responsible for execution-time filesystem confinement.

Source preimages read retained regular-file handles with a bounded byte budget.
They retain the captured parent identity in the receipt: replacing a parent must
not turn another file into a valid post-image or restore destination. Restore
checks the workspace binding and opens targets relative to retained directories.
Working-directory names are verified display labels, not IO authority; an
unavailable label is reported as unknown rather than silently as the root.

## Result boundary

Tool-output governance preserves retained plaintext segments and decoded JSON
string content, including line endings and whitespace. It removes injection lines
and redacts credentials; JSON serialization may normalize the surrounding format.
When a potentially sensitive value cannot be parsed, governance reports that it
withheld the remaining output. A file read may require a separate range after the
withheld field. Reapplying governance must preserve the same governed result;
display projections cannot replace full journal evidence. CLI and Server journal
records use the same governed content without UI-only diff attachments; the
original callback and local UI output remain separate.

Tool output crossing runtime boundaries must be enveloped:

```text
tool_call_id
provider_id
runtime_domain
status
visible_summary
raw_artifact_ref
quality_status
redaction_status
error_kind
```

Raw bytes should not be blindly streamed into UI, prompt, trace, or learning data.

## Network and proxy boundary

Edge network access remains inside the selected provider's authority. When an
outbound proxy is configured, the runtime must:

- honor explicit proxy-bypass rules before connecting;
- keep proxy credentials out of logs, traces, errors, and persisted runtime
  configuration;
- bound connect, tunnel negotiation, and protocol-upgrade time;
- reject unsupported proxy schemes instead of silently weakening transport
  security.

Proxy routing does not expand workspace, identity, or private-network
authority; it only changes transport for an already-admitted operation.

## Required invariants

- Server default capacity cannot execute local workspace tools.
- Edge authority cannot escape selected workspace without explicit approval.
- MCP API tools cannot impersonate local executor tools.
- Cloud workspace runtime cannot be assumed online from workspace existence.
- Tool output is quality-checked before model reuse.

### Local command and Git lifecycle interface

The standalone `git` and `github` tools are removed from all built-in schemas,
registries and executors, including Server and Git-only request paths. Repository
and GitHub CLI operations use `git` and `gh` through an explicitly admitted shell.
Removing the tools does not grant shell authority: old allowlists, direct calls,
deferred selections and checkpoint carriers cannot restore the removed contracts
or translate them into shell commands. A Server-only request without a selected
shell provider no longer has these generic repository/GitHub operations. Shell
execution uses that provider's existing credential and isolation boundary; Server
credentials are never implicitly copied into a local shell.

For a confirmed nonzero shell exit, the journal keeps the executor's status
and can quote a bounded diagnostic selected by the executor from stderr
when the same text is visible in the governed result. Printed stream labels
and error messages cannot establish a policy rejection or override the
reported exit. A compound command's exit alone cannot establish the outcome
of every step. CLI permission evaluations, resolutions and rule save attempts
retain the invoking run and request ID, including queued approvals.

The deferred `worktree(action=enter|exit)` tool owns session workspace switching
on CLI and User Runner. It invokes the existing worktree lifecycle owner under
the workspace writer lease. `enter` creates and selects a new
worktree, or selects the existing linked worktree for the requested branch.
Removing a newly created checkout always preserves Git branches, even when
discarding changes. Re-entering a retained local branch creates a checkout at its current tip.
Each new checkout gets a unique empty marker in its private Git administration
directory. The session checks that marker on use, resume and before removal.
Recreating the same branch and path cannot transfer removal authority. If proof
is missing, including for older selections, leave with `exit_action=keep`.
Selecting a pre-existing checkout creates no marker and never permits removal.
Use Git explicitly for branch cleanup. For an existing branch, an explicit
`start_point` must match its current commit. Bash `workdir` selects
only one invocation's directory. Local CLI/User Runner calls can use an existing
external directory under their current sandbox policy, including already granted
temporary worktrees; the selected session workspace and command permissions stay
unchanged. Restrictive relative paths remain workspace-bound; absolute paths may
use explicit existing grants. Permissive mode retains sensitive-path exclusions.
Generic Server execution remains workspace-only. The pinned directory is checked
against its current authorization before launch, and relative read registration
uses its verified identity. A pre-start refusal remains `rejected` / “Did not run”
through callbacks and transcript restoration; it is distinct from an attempted
command that failed. Bash sandbox retries use the producer's local
`SandboxApprovalScope` handle for the exact existing directory. The
`sandbox_approval_directory` callback field is diagnostic, not grant authority.
Ambiguous or unrepresentable targets are returned to the model without guessing
an approval scope from error prose.
Callback run/call scope remains attached through root auditing. Resume joins
existing callback facts with transcript items by that exact identity. If a
remote transcript omits the tool row, confirmed refusals are rendered from the
existing scoped audit fact. This changes neither provider messages nor durable
projections and adds no SQL reads.
It has no legacy `git(action=worktree)` alias. Ordinary worktree Git commands remain shell operations. Generic Server
executors cannot silently create a local session owner. Typed commit/stash tool
journals and their automatic compensation are removed along with their producers;
shell side effects retain the existing shell observation and recovery contract.
Ordinary shell commands return their execution outcome without scanning the
workspace before and after execution. A changed snapshot cannot identify the
writer when another session or editor is active; only explicitly requested
verification uses a bounded workspace comparison.

Selecting an existing checkout, including re-entering a kept checkout,
allows only `exit_action=keep`. Discard permission applies only to a worktree
created by the current selection. The CLI rejects an ineligible removal before
waiting for either writer lease.

For typed file edits, each per-edit path overrides the batch default. File
rollback uses the same admission checks for the selected journal entries.
The CLI binds the authorized destinations before admission and acquires one writer
lease per distinct checkout, including nested worktrees. A workspace or grant
limited to a subdirectory still shares the containing checkout's writer.
Looking up the nearest `.git` marker for coordination grants no file access.
The CLI checks destination, parent and checkout identities after the wait and
before publication. A new file must still be absent. A replaced directory or
busy checkout stops the batch before publication. Script callbacks inherit
the primary writer and still coordinate additional checkouts.
These leases coordinate participating Astra writers only. Shell-created
worktrees remain under the caller's control.

The session-selected worktree applies to file, search and shell tools across
turns and local resume. If the saved checkout no longer belongs to the original
repository, local tools wait for the user to restore it or explicitly leave it;
they do not silently run in a different directory. `start_point` can select an existing commit or ref; the new branch is
created at its resolved commit. Switching is rejected while workspace work is
still active, and removal without `discard_changes` also preserves ignored files.
Without `discard_changes`, removal uses Git's non-forced operation and refuses
when the index marks tracked paths as assume-unchanged or skip-worktree, because
their local contents cannot be verified by `git status`.
With explicit discard, removal still requires settled process ownership but does
not depend on enumerating worktree contents. Checkout hooks run in the new
worktree: while its path is quarantined after a foreground process-group receipt,
automatic removal is refused, while ordinary work and `keep` remain available.
Manually moving a checkout does not prove that earlier work has stopped.
Background work uses the existing invocation owner. An executor that cannot
prove descendant settlement rejects managed background work before starting it;
this currently includes macOS. If a started process cannot be settled, the
workspace remains fenced. Background stdout and stderr are each capped at
4 MiB and marked when truncated. A checkout is retained when its owner is
known to be unsettled.
Every worktree lifecycle action requires explicit user approval before local or
Edge execution. In particular, `exit_action=remove` is destructive, and
`discard_changes=true` records requested behavior but does not grant consent.
A denied Cloud-to-Edge removal is not dispatched to the Edge provider.

Schema selection remains deterministic for unchanged bindings and policy. The
removed contracts change the tool prefix once during migration; ordinary calls
do not rewrite that prefix. Discovery and execution still enforce the selected
provider's current schema and authorization.

Internal Git/worktree helpers use one `BoundGitCommand` and the shared bounded
synchronous invocation runner. The Unix builder acquires directory and `.git`
identities with nofollow/openat, validates original repository configuration
without masking `core.worktree`, and rechecks acquired identities immediately
before launch. It sets a real absolute `GIT_DIR` and changes directory through
the acquired workspace FD. This replaces the former `ExactGitCommand` contract:
it does **not** promise an immutable dual-root filesystem view throughout Git
execution. A replacement between the last check and Git's path open, or an ABA
replacement, cannot always be detected; the selected provider's existing
isolation governs that window. Non-Unix retains its existing canonical-path
binding without claiming Unix descriptor guarantees.

All synchronous Git commands, including validation and worktree inspection,
share a timeout and fair nonblocking output collection. Captured output is limited
to 16 MiB (validation uses 64 KiB); the cleanup index check instead consumes
stdout incrementally and keeps stderr bounded. They retain invocation-owner cleanup and never parse
truncated output as a complete result. Errors preserve whether failure occurred
before launch or after possible effects. A detected runtime binding change
invalidates attribution on the **captured original observation state**. Weak
scope ownership quarantines receipt attribution without disabling a settled
call's successor. This shared process owner does not itself grant the full Bash
filesystem/network sandbox to legacy typed helpers: existing provider admission,
managed-filesystem denial, mutation leases and isolation remain their owners.

On macOS, a Git checkout hook can leave a process behind even before Astra runs
a command in the new worktree. A request to remove it therefore returns a
non-retryable, not-executed error without switching workspaces or discarding
changes. The user may choose `keep`
to restore the original workspace, then check for processes before removing the
checkout with Git. A genuinely unsettled owner keeps the affected workspace
fenced; after checking that its work stopped, the user can confirm and retry in
the TUI or use `astra workspace confirm-stopped` from that workspace. A human
confirmation lets later processes observe the same incident as resolved through
equivalent path spellings without clearing later incidents. It is an explicit
recovery decision, not proof that unrelated external processes stopped.

Before a local tool chain starts, the shared permission engine evaluates each
step using its resolved input. Steps requiring individual approval or depending
on a previous result must be called separately, so a chain cannot bypass a
tool-specific denial or approve an action whose arguments are not yet known.
Failed or cancelled chains and plan subtasks retain effects already produced,
stop remaining dependent work, and report the failure. Automatic filesystem
rollback cannot cover arbitrary tools and might overwrite later edits, so it
is not a chain or batch guarantee. An explicit file undo checks the recorded
post-state and reports conflicts or partial results; it is not atomic against
concurrent writes from external programs.

When the Linux invocation supervisor is used for Bash, its subreaper settles
its child ownership only after kernel
`waitpid(-1, WNOHANG)` reports `ECHILD`. Enumerating its own proc children is an
auxiliary means to kill adopted descendants. If that enumeration is unavailable,
the same bounded loop continues waiting and reaping under its original deadline.
Neither an unavailable or empty scan nor deadline expiry proves settlement; a
live child at expiry or an unexpected wait error retains unsettled ownership.
The helper's non-dumpable boundary and nonce-bound terminal receipt apply to
that path; Server run settlement cannot replace this local scope proof.

Other Bash paths may execute directly in a cgroup or process group without the
supervisor; `run_script` retains its cgroup prerequisite. Group cleanup cannot
prove that a descendant which created a new session has stopped, and a same-user
process may be able to move between delegated cgroups. When a script explicitly
requests memory or CPU limits, it is rejected before starting if those limits
cannot be enforced.
`run_script` does not itself add filesystem or network isolation.

The optional asynchronous `check-ignore` adapter retains startup binding checks;
it does not inherit synchronous invocation ownership or post-execution binding
validation. Repository validation and the concurrent input/output exchange
share one five-second subprocess deadline. The ignore query disables Git's
filesystem monitor. Cancellation during filtering drops the kill-on-drop
direct child.

Git ignore filtering uses the same typed search outcomes as the scan itself.
A cancelled scan can return complete records that pass a single bounded
post-scan Git check, with the original cancellation status. A filter that is
cancelled, fails, or times out publishes no unverified candidates. File-list
fallbacks apply repository ignores once before opening candidates.
Search and Git filtering timeouts carry typed advice to narrow the scope.

## Shared search execution

CLI grep applies its current path policy, including approved additional paths,
before invoking the shared search implementation. An authorized external target
does not become the workspace root or acquire workspace-observation authority.
Independent User Runner executors continue resolving targets through their own
workspace boundary. Both paths share search arguments, ignore rules, pagination,
bounded output, timeout and caller-owned cancellation. The CLI supplies its
pressure-scaled output budget through the existing execution context. It preserves source
error and exit metadata instead of reinterpreting result text.

Grep accepts nonnegative context requests and caps them at ten lines per side.
When the match index fills, a default first page can return a labeled sample
of already captured, filtered matches without surrounding context. It carries
no rank or continuation guarantee. Explicit ordering, unlimited output, a nonzero offset or
no usable sample still requires a narrower query.

When the search fallback must enumerate files, it bounds the candidate list
at 8 MiB. A larger or incomplete listing returns an actionable error instead
of searching a truncated list; narrowing the path or using ripgrep can continue
the search. Output truncation never turns an incomplete filename into a result.

## Path sensitivity and ordinary project content

A hidden directory name under the user's home is not itself a sensitive-state
boundary. Ordinary project content remains editable there. Permission admission
continues to classify known credential files, authority metadata and
owned internal artifacts through the shared path-sensitivity owner; sandbox and
explicit workspace authority still apply independently.

IDE settings, shell configuration, `.gitmodules` and other ordinary project
configuration follow the same workspace write authority as source files. Merely
being configuration or potentially executable does not create a second approval
boundary. Git/agent authority metadata and credential rules remain separate.

Local Bash uses the selected workspace for session ownership and the explicit
`workdir` for one command. An external cwd must already be authorized by the
existing sandbox policy, or receive the existing sandbox expansion approval.
Bash has no separate read-only cwd preflight. A confirmed pre-start denial may
carry a local handle for the exact existing approval directory; callback JSON
is diagnostic and cannot supply that authority. A missing or replaced approval
directory fails closed, without selecting an ancestor or retrying the command.
Permission checks use frozen canonical grant prefixes. Restoring a policy does
not resolve saved prefixes into new grants; old noncanonical aliases may fail
closed. Grants retain the existing path-permission semantics after commit.

Bypass skips routine approval prompts. CLI Bash in permissive or overlay-free
mode, Server Bash and the standalone Runner use the shared protected-path
preflight for identified credentials, authority metadata and runtime artifacts.
Standard and Strict CLI also apply their workspace sandbox boundary and shared
permission admission. The Runner applies the preflight to ordinary commands,
call-scoped authorization commands and Bash invoked through a script callback.
Relative operands are resolved from the selected working directory. A rejection reports
the matched rule and that execution never started; it names an access when the
parser recognizes an operand role in the command grammar.
Literal string operands of `basename`, `dirname`, and the single-argument
`test` form are treated as data; redirections and file tests remain checked.
Credential file markers use filename boundaries rather than arbitrary
substrings in unrelated directory names. Explicit credential directories and
environment-file variants remain protected. System paths are matched against
the actual system boundary, not a similarly named tree inside a workspace.
The shell selects the executable at runtime. A utility name alone grants no
exception to protected-path checks. Workspace and shared path checks use the
same shell word lexer. For a single comma list, the workspace check visits
the projected paths and the form used when brace expansion is disabled. Each
form checks known directory anchors as filesystem paths. Bash owns runtime
word splitting and pathname expansion. When all denials select the same
canonical directory, the executor binds one verified approval scope.
Operand resolution preserves literal filename characters and passes the
resulting path to the shared sensitive-path check.
Typed paths are literal for shared file handlers. Where a CLI handler uses
native filesystem shorthand, the same dispatch selection supplies that
interpretation to permission admission on the execution host.
The native provider projects the sandbox's path rules into its filesystem
masks without consulting the Server filesystem. A provider's path-only mask
may also hide a directory whose name matches a sensitive filename pattern.

The executor retains its workspace and command-risk checks. Protected-path
preflight examines known operand roles instead of treating path-like text in
arbitrary command arguments as a file access. GNU date can be selected through
`PATH` on any host, so its file options are checked even where BSD date uses
the same short options for data. GNU `find -files0-from`, `du`, `wc`, `file`, and
`sort`, explicit `git config --file` operands, and `find` file-output and
literal execute actions are checked according to their read or write role,
including when the command itself is not read-only.
Relative writes inside `find -execdir` and `-okdir` cannot use a grant tied to
the starting working directory.
Tree's file options are also checked while its title and filter values remain
data. Quoted or escaped redirection characters remain data. This is a lexical
best-effort check, not a filesystem sandbox: dynamic expansions, arbitrary
executable behavior, paths supplied through indirect lists, hard links and Git
object contents are not resolved, so those commands remain available.
Ordinary date formats and timestamps remain available. Declared source artifacts are
validated and checked as literal workspace-relative reads before capture,
independent of the command text. Advisory source inference checks candidate operands and
adjacent sidecars before opening them; if any is protected, it omits the whole
advisory capture. An omitted capture does not prevent the command from running.
Pathname checks do not eliminate concurrent filesystem changes.
Owned tool-result files use the current owner-scoped session layout. Direct
`read_file` access and known literal Bash reads are redirected to the artifact
reader, which enforces ownership and integrity. A literal path printed as data
or a similarly named project fixture is not treated as a tool-result read.

For a recognized protected-configuration write in a selected writable Runner
workspace, a root run requests explicit, one-time approval for the entire Bash
call. The prompt includes the redacted arguments, Runner, workspace and working
directory. Approval is bound to that invocation and selected materialization; a
permission-mode change before dispatch invalidates it. A delegated agent receives
an immediate error and can ask its parent to handle the write or choose another
permitted action. It neither runs the command nor creates an approval request.

Other descendant interactions remain owned by the descendant. The active stream
forwards them without mirroring them into the root journal. Same-process live
attachments use the existing broadcast lane; on a delivery gap, clients refresh
the durable frontier. An attachment on another instance can recover pending
interactions on refresh, but this process-local lane cannot push new child
interactions to it. Chat checks the descendant's durable lineage before
responding and recovers current approvals through
`GET /chat/runs/{root_run_id}/approvals`. The single-run endpoint
`GET /chat/runs/{run_id}/approval` returns its current approval or `null`.
Work can recover and answer a pending descendant interaction using a current
attachment to its root run's Work branch; the response does not grant Work
control authority. An unverified origin is reconciled through the existing
interaction read and response authority. A failed Work snapshot remains unknown
and is retried; an empty refresh cannot discard a live interaction until the
existing poll confirms it. If a child interaction cannot enter the live queue,
the existing agent gap signal requests a refresh from the durable frontier.
Work discovery filters descendants of cancelled ancestors before paging, then
validates the returned lineage against the existing controls.
An in-workspace working-directory symlink is resolved by the Runner at launch;
the displayed name does not freeze the symlink's earlier target.
The Runner permits recognized protected writes inside that workspace and
continues applying credential, artifact, read and workspace checks. Nested
script calls do not inherit the approval. Provider-authorized connections use the authenticated
provider and workspace scope and require a matching live Runner registration.
A protected write the preflight cannot identify cannot request this approval;
a simpler call or the existing file tools can make the write explicit.

Both launchers check the working directory and track the process and its
descendants with the available process owner. CLI filters the environment
when its sandbox overlay is active. The standalone Runner removes Bash startup
environment overrides and otherwise inherits its host environment, with
call-scoped values when authorized.
These controls do not enforce per-file read and write rules inside an arbitrary
command. Dynamic expansions, shell directory changes, hard links, executable or shell-function behavior,
and data obtained from Git objects can reach paths or content the preflight
did not identify. A lack of a preflight match is not proof of safe access.
The managed Linux mount boundary is a separate workspace control and does not
enforce the full protected-path policy. Dynamic commands remain available; the
preflight is a best-effort restriction rather than an OS sandbox.

Cloud approval denial uses the existing `approval_denied` identity and preserves
its supplied reason. A denied decision proves that the gated tool did not run;
it does not establish whether a user, policy or unavailable interface caused
the decision. The model-facing projection therefore adds no user attribution
or inferred retry instructions. Queue failures retain their existing typed
busy/unavailable cause through the scoped callback and the same projection.
