# Memory

> Status: target design contract.
> Last updated: 2026-07-07.

Memory owns durable knowledge across and within sessions. Context injection uses memory, but memory lifecycle, provenance, confidence, and deletion belong here.

## Memory classes

| Class | Meaning |
| --- | --- |
| Working memory | Current turn/session scratch state. |
| Episodic memory | Past session events and outcomes. |
| Semantic memory | Durable facts and concepts. |
| Procedural memory | Reusable procedures, preferences, and skills. |
| Project memory | Workspace/repository-specific facts. |

## Requirements

- Every memory item has provenance.
- Confidence and freshness are explicit.
- Conflicts are represented, not silently overwritten.
- User deletion propagates to derived memory.
- Memory used in a response is traceable.
- Memory injection is bounded by context budget and task relevance.

## User-requested retention

Acknowledging a fact supplied in the conversation does not require lookup or
persistence. A request to retain user facts or preferences requires a successful
memory write before the assistant claims storage. Conversation-only scope and
explicit tool bans remain authoritative; they do not grant permission to persist.
If persistence was requested but cannot be performed under those constraints,
the assistant must distinguish acknowledgment from an actual stored memory.
A completed correction must return a valid identifier for the corrected memory.
HTTP 202 and queued write receipts report pending work, even when they carry a
memory ID. A completed store receipt confirms persistence. Proving later-session
recall requires a separate read.

For a forbidden write, the tool reports a recognized sensitivity-filter or
access denial using a stable category. Unknown backend reasons remain unknown.
Mutation tool receipts omit free-form backend text.

## Loading policy

Memory loading is intent-driven:

- current task determines candidate memories;
- recent session facts outrank old memory on conflict;
- procedural memory should be loaded at point of use;
- low-confidence memory should be marked as uncertain;
- sensitive memory follows permission and redaction policy.

## Backend boundary

The design does not require one physical backend. Vector, fulltext, graph, tabular, or MCP-backed memory can coexist as long as they satisfy the same provenance, confidence, deletion, and trace contract.

## Credential authority and admission

Astra owns memory extraction using an eligible configured model. If inference is
unavailable, the canonical conversation remains available for a later retry;
no incomplete rule-based snapshot is reported as a completed extraction. Creating
a root Session also schedules a best-effort background check of the owner's
stale active Sessions, scanning in pages of at most 32 and submitting at most
two per bounded slice to the existing work owner. Discovery continues from its
last processed candidate, releasing its shared quota between slices. It respects
the synchronized automatic-memory preference and a Session's explicit creation
opt-out. It verifies provider scope before queueing; if memory authority is
temporarily unavailable, the existing worker rechecks read and write grants
before it loads Context or calls Memoria. An explicit denial is not queued.
Discovered sessions use the same
consolidation path as handoff; once consolidation succeeds, its episode remains
available independently of temporary working memory. Discovery retains the
current snapshot of a resumable Session; an explicit close can clean it up,
even if the backend has already expired it. Write-only grants still
allow explicit memory saves. Once submitted, work is durable and retried.
Discovery is process-local; after a server restart a later Session creation
can discover any still-unsubmitted work from its canonical context.
Transient database and scope-check failures are retried within the discovery
task with bounded backoff over approximately 30 seconds, plus operation time;
if they persist, a later creation or handoff is still needed.
When no deployment Offering is eligible or configured, automatic extraction uses
the owner's personal default model, revalidating that exact Offering through
the normal model service before inference. A memory grant never authorizes deployment
credentials for a BYOK owner.
This does not delay the new Session, add a per-turn database query, or change
the stable prompt prefix. A newly created Session may start before that work is
visible. An open Session with no later Session creation is eligible for extraction
at its explicit handoff or close. Session-end maintenance uses the same asynchronous
work owner. During a long-lived Session, the model can explicitly save durable
facts before finalization. The existing memory tool describes durable preferences
and decisions as candidates the model can save as they arise, subject to the same current
owner and consent checks as explicit operations. Model preparation does not
automatically recall long-term memory or load the current-session memory
snapshot. Users can also explicitly manage memory. This avoids an implicit
remote read on every model round; a model-selected memory operation can still
add a tool round trip. When history was compacted,
extraction includes the latest bounded summary as fallible evidence; later
user corrections take precedence. Narrative items are bounded before storage.
CLI exit and switching to a different Session hand off through
`POST /sessions/{session_id}/memory/finalize` using the selected profile's
fresh access token. A switch starts the request in the background and reports
that its outcome is not yet confirmed; it does not wait for the memory service.
A queued handoff preserves the resumable Session and does not mean that memory
has already been stored. Background failures are logged and do not trigger a
client-side purge. A previously bound
account is retained when startup identity discovery is unavailable. Explicit
session close enqueues the same maintenance within the canonical close transaction.
The CLI's automatic-memory preference controls CLI-initiated background
handoff and Server discovery. A disabled CLI suppresses discovery on its
Session creation even before its preference is synchronized; enabling it cannot
override a disabled Server preference. Already submitted work may still finish.
Explicit memory operations remain available. The general memory browser hides
transient Session snapshots; `/memory session` displays the current snapshot.
Direct/in-process providers continue to use the same governance algorithm.
CLI exit skips maintenance when automatic memory is disabled, there is no Session
identity, or a local Session has no bound account. If an account-bound Session
has no confirmed memory provider, exit reports that the handoff was not attempted
instead of claiming success.
CLI turn entry does not retrieve, select, dismiss, inject or checkpoint automatic
cross-session lessons. Explicit Memory remains available, including explicitly
requested lesson-category memories. Session close/finalize retains the single
Server-owned governance path.

Recall keeps its latest selection for referential follow-ups. A later tool's
success alone does not establish that the selected memories were useful, so it
does not generate memory feedback. Explicit feedback remains available.
Selection is bounded process-local state; after eviction, restart, or routing
to another Server, the caller must issue a fresh recall before using it.

The Server composes one per-user memory authority policy. Explicit `memory` tools, HTTP memory routes, compaction and session-end governance must use that same policy.
Snapshot, branch and health management use the authenticated workspace scope
and the current read or write grant. Write-only management responses contain
only a non-sensitive receipt: skipped and degraded outcomes remain distinct,
and failed or invalid receipts are errors.
Until [Memoria #589](https://github.com/matrixorigin/memoria/issues/589) is
fixed, snapshot names must start with a letter, contain only lowercase or uncased
letters, digits or underscores, fit in 40 UTF-8 bytes, and not use the reserved
`mem_snap_` or `mem_milestone_` prefixes. Invalid names are rejected before
creation so the requested name remains usable for recovery.

Hosted or browser-login deployments use the application-scoped credential resolver owned by authentication. Each operation resolves the current owner binding and generation; no master-key fallback is inferred by a generic pool builder.

- Missing binding or `none`: normal disabled state. Optional memory operations report `NotAttempted` and do not contact Memoria.
- `read_only`: recall is allowed; write-oriented extraction, reflection and session-end cleanup are not admitted.
- `read_write`: read and write operations are allowed. Transport checks remain in place to catch revocation or changes after admission.

Consent denials in explicit tools and HTTP routes point to Memoria Settings → Connected apps → Astra Cloud → Memory sharing settings. They distinguish disabled sharing from read-only write denial and do not prescribe `/login` or a deployment master key as a hosted-user remedy. Missing server wiring reports a configuration problem for the administrator; local execution retains its deployment-specific configuration guidance.

Trusted self-hosted deployments may explicitly enable `MEMORIA_SELF_HOSTED_MASTER_ACCESS=1` with `MEMORIA_MASTER_KEY` and no `MEMORIA_WEB_URL`. A persisted scoped binding always wins, preserving its owner namespace and consent. Only an active local password account with no scoped binding and no retained Memoria identity may select the owner-bound master port. Disconnect, account deactivation/deletion and lookup errors fail closed, including for runtime ports created before the lifecycle change. These data requests authenticate with Memoria's owner-scoped master scheme, which validates the deployment secret but removes administrator authority before routing to memory handlers. Every request projects the authenticated Astra user as the Memoria owner; an unbound or incompatible backend fails closed. Memoria must contain the `Memoria-Owner` support introduced by `matrixorigin/Memoria#250` (not present in v0.5.1).


Transport resolution performs a fresh authority lookup before each explicit
memory operation or session-end extraction.

Provider request authentication does not itself grant memory access. A provider
without a canonical memory binding remains disabled until an explicit identity
and memory-authority integration is established.

The background coordinator may launch a lightweight admission task, but it checks consent before loading snapshots, resolving an LLM, generating memory, or scheduling persistence. See [authentication](authentication.md) for issuer, credential replacement and retention.

MOI native UC uses the same resolver and consumers with an explicitly enabled
product-owned authority, not the local-password fallback or a second Memoria
login. Current UC status and canonical issuer mapping are checked for every
operation. Its bounded owner namespace and server-only credential are described
in [MOI native login](../guides/moi-native-login.md#built-in-memory). Model
preparation does not initiate memory reads, even when this authority is enabled;
an explicit model tool call or session-end extraction still uses that authority.

Optional reads report admission through the existing `MemoriaPort` read
operation, with one fresh authority resolution per operation and no discarded
read preflight. `Disabled` is quiet `NotAttempted`; `AuthorityUnavailable` and
`Failed` are `Unavailable`; successful empty reads are `Complete`. HTTP status
errors, including 401/403, are failed operations rather than inferred consent
denials. The shared absolute 750 ms prompt deadline covers authority and HTTP.
Snapshot reads quietly skip disabled memory; compaction takes its early local
fallback before summary generation for disabled or unavailable authority, while
transport failures retain downstream summary behavior. Cleanup maps every read
error to purge failure. Write admission before expensive work and fresh final
write checks remain required.

## Finalization, recovery and owner boundaries

Strict HTTP recall responses include a fresh `memory_scope` attestation with
`astra_user_id`, `memoria_owner_id` and `session_id`. Authentication authorizes the
Session using Astra identity; the proxy validates backend rows using the resolved
Memoria owner before overwriting any backend-supplied attestation. CLI validates
that attestation against its selected Astra account and requested Session, then
validates every row against the attested Memoria owner. UC and personal Memoria
namespaces need not equal `/auth/me.user_id`; an absent, malformed or mismatched
attestation fails closed. Validated working entries from the owner/session list
refresh same-ID semantic results in place, preserving relevance order; additional
working entries fill remaining recall slots.
No owner or grant cache is shared between operations.
CLI/Edge session-memory introspection reports remote snapshot availability in
both text and JSON; JSON uses the existing `data_coverage.providers` map. A
bounded recall that returns no snapshot is reported as `not returned`, not as
proof that none exists.
`memory(action=session_audit)` reports extraction-event counts and, when a
Server is attached, the current durable lifecycle status, including pending work,
retry timing and source-reconciliation issues. CLI/Edge identifies its event
counts as local journal evidence; it reads lifecycle status from the authenticated
Server and reports a failure if that status cannot be read.

The extraction prompt includes bounded, credential-redacted tool results as
evidence. Results from turns containing memory operations remain excluded so the
extractor does not learn its own prior memory output.

Fresh schema contract `2026-10-16-v104` includes `agent_session_memory_work`,
the durable journal for extraction and governance. Ordinary turn completion
stores conversation input only through the canonical Context coordinator: it
does not clone the transcript into a memory job, run extraction, or create a
second post-loop settlement worker. Close/finalize enqueues one durable task;
the existing recovery driver materializes the latest committed Context head
and freezes the canonical head and bounded batch progress, not another copy of
the conversation. Long user input is processed in bounded chronological batches
with overlapping boundary context. Intermediate, sanitized narrative is kept in
the existing work record; only a fully processed head is published to Memoria.
The completed-turn watermark advances after all batches finish and any changed
snapshot is published. The settled Context head and the exact working-snapshot
fingerprint form the baseline for the next extraction, including a confirmed
absence of a snapshot. When both still match,
the coordinator validates and reads only the appended canonical Context;
compaction or a changed snapshot requires a full read. A retry continues from
the last confirmed batch, but discards its partial result if its input snapshot
was deleted or corrected. A prepared write with a missing response is accepted
without replay when its exact owner-bound id and content are already visible;
otherwise it is replayed only while its source still matches. If a confirmed
snapshot changes and a newer canonical input is available, the existing worker
discards the old prepared write and retries from that input. An uncertain write
whose exact ID and frozen content are absent from a complete inventory can yield
to newer input without replaying its frozen payload. The inventory only describes what is
visible at that time; a late in-flight write can still complete. Without newer
input, or when the uncertain payload is still present, the changed source remains
unresolved. Source changes can require re-extracting canonical conversation;
deleting a memory does not delete that conversation. A first write that cannot
connect never reached the backend, so its preparation is discarded and a corrected source can
be retried. A later connection failure cannot clear an older uncertain write.
Memoria does
not provide an atomic conditional write against that input, so deletion
concurrent with the final write can still race the last check. Idempotent retry
also depends on Memoria retaining its receipt or tombstone; physical erasure ends
that guarantee. This intentionally trades per-turn long-term-memory freshness
for fewer writes and model calls. Runtime-only
per-turn facts are not checkpointed separately for memory; extraction derives
content from the committed conversation and turn coordinate. No in-process
snapshot or per-turn handoff is required for recovery.

Destructive stages verify the canonical completed-turn
watermark and wait for execution settlement. If freshness cannot be verified or
materialization fails, working memory is retained.

Worker selection uses a database lease (90 seconds), with owner/session-specific
fencing through the existing Session write fence. Short preparation/checkpoint
transactions take that fence; stale snapshot deletion and extraction writes do
not hold Session admission open while waiting on the backend. Resumable Sessions
retain their working memory after handoff; explicit close can clean it up. Before
closed-session cleanup, the fence rechecks execution settlement, the canonical
watermark and the exact frozen plan. The lease does not grant memory authority:
every read/write resolves current owner and consent. Extraction retains its 20-second attempt
budget; finalization retains a 60-second attempt budget. Restart and lease expiry
recover unfinished work. Failed attempts back off from 5 seconds to one hour;
the managed recovery worker owns retries and polls every two seconds with
concurrency two. An extraction makes one write attempt before handing failure
back to that worker.

The journal freezes an uncertain working-write payload before HTTP dispatch,
then freezes the final snapshot and runtime facts before consolidation. The
working inventory follows owner/session-scoped cursor pages (at most 500 rows per
request), with a 4096-memory bound and a ten-second total read budget. Only an
explicit end of pagination permits freezing the plan; overflow, malformed or
repeated cursors, duplicate rows, and failed pages retain working memory. Journal
reads decode the native JSON column so inputs and frozen plans larger than 64KB
survive restart without a truncating character cast. Required
writes must return exact, nonempty, protocol-compatible receipts. Once a working
write is prepared, subsequent reads cannot replace its receipt identity; stale
snapshot cleanup remains best effort even if a deletion succeeds but its response
is lost. Plan resets preserve the prepared working receipt until extraction
settles or a newer canonical input replaces a confirmed changed snapshot.
Cleanup uses the already-read complete inventory and attempts at most
128 older snapshot deletions within its existing time budget; remaining entries
are reported as incomplete cleanup. Reads before a new write may still record a
reused existing snapshot.
Episode receipts, exact working IDs removed, reflection candidates and scene
receipts are checkpointed separately. A failed archive cannot authorize cleanup. Cleanup only
removes the captured owner/session working IDs and accepts an already absent ID
on retry. A failed read never grants an empty successful purge. Optional
reflection/scene retries preserve completed episode and cleanup stages.

The journal stores at most one pending input and one different active input.
Claiming moves input into active ownership rather than duplicating it. Successful
extraction retires its transcript and prepared write, retaining publication turn,
facts and fingerprints for canonical recovery and later finalization. Fenced
inspection validates the same authority without rewriting or rescheduling the
journal. Finishing combines the checkpoint and lease release in one transaction.
Only full consolidation and optional-stage success retire the frozen inventory,
receipts, purge IDs and reflection payload; failures retain exact replay inputs.
Completion flags and the status report remain available after retirement.

This bounds payload generations, not total retained sessions or arbitrary input
bytes. Permanently failing work remains recoverable and can retain large inputs;
Session deletion owns physical removal. More worker pods can process independent
sessions, but the shared due index and database pool remain
database capacity limits; this is not a claim of unlimited horizontal throughput.

CLI exit targets its idle generation; a follow-up turn invalidates that old
maintenance request. Explicit close settles all already-admitted extraction and
rejects writes after the closed generation is consolidated. The close transaction
creates its journal without requiring a per-turn snapshot, allowing restart recovery to discover canonical input. A previously completed
CLI-exit generation cannot complete an explicit close while actual Run execution,
a live owner lease, unresolved effect custody or explicit Controller authority
remains. The atomic Run terminal/context commit retires its exact execution
owner; there is no earlier derived-slot release to interpret as settlement.
Close invalidates the old maintenance plan under the same canonical Session/Run
fences and retains pending work for the admitted turn's late handoff or canonical
recovery. Destructive checkpoints wait for execution and actual authority to
settle, using database time for authority expiry.
Repeated close or exit requests on an idle, completed generation retain journal
progress instead of creating duplicate archives.
`GET /sessions/{session_id}/memory/status` exposes pending work, the settled turn,
required/optional completion, failure flags and retry timing to the Session owner;
it does not expose queued prompts, credentials or snapshot content.
When source reconciliation cannot safely proceed, `extraction_issue` reports a
content-free reason: `source_changed` is retried from canonical context;
`confirmed_snapshot_changed` and `uncertain_write_source_changed` report an
unresolved write when it cannot yet yield to a newer generation.
`extraction_issue_detail` explains the condition without exposing memory content.
Both fields clear once the source or exact receipt is reconciled.

Durable working/episode/scene writes require Memoria's dedicated
`POST /v1/memories/idempotent` protocol. Durable extraction and finalization
explicitly pin reads, writes and cleanup to Memoria `main`; a user checkout cannot
retarget this journal or change its expected receipt identity. The authenticated
owner, branch and stable key determine a receipt ID; the backend atomically arbitrates inserts and rejects
key reuse with another payload. Old servers reject the dedicated endpoint before
writing, so Astra retains working state and reports unavailable maintenance until
the matching backend is deployed. Similarity deduplication is not a substitute for
an idempotency receipt. The existing direct transports and explicit memory tools
retain their ordinary API and timeout contracts.
After a lost write response, finding the exact resulting record is insufficient
to confirm an extraction if its previously observed source was deleted or changed;
the worker retains the unresolved attempt rather than replaying stale content.

CLI bounds maintenance within its existing exit budget and allows at most five
seconds for a session-switch handoff. These bounds cover the durable handoff,
not remote completion. A queued acknowledgment is never reported as a confirmed
archive. Disconnect/revocation blocks future journal operations without erasing
remote memories. Deleting an Astra Session removes its queued journal inputs and
cancels later stages under the same Session fence; it does not promise remote
Memoria erasure. Memoria retention and explicit memory deletion still govern the
remote records. Successful consolidation is tracked durably per generation,
rather than relying on a process-local 15-minute debounce timer.

The interactive Server no longer runs session-start or semantic prompt prefetch.
The shared memory-read helpers remain available to explicit memory workflows;
current credential and owner checks belong to each actual operation. Compaction
may still return memory produced by that explicit context-maintenance boundary.
Web session switching and archiving do not imply memory finalization.

## Learning boundary

Memory is not training data by default. Learning artifacts require consent, redaction, quality gate, lineage, and deletion propagation.

A memory retention request alone does not establish a durable Work task. A turn
that prohibits tools must not create Work through automatic admission. Ordinary
conversation-only acknowledgment needs no lookup or storage caveat. The compact
resident memory surface supports remember/recall; select the full memory contract
and use its invocation carrier for operations such as forget or update.

## MOI request identity bridge

MOI memory is workspace-isolated personal memory. The same user in different
MOI workspaces has different memory owners; different users in the same
workspace remain isolated. Native UC login retains its separate account-level
namespace. This does not introduce shared workspace memory.

With UC built-in memory explicitly enabled, MOI HMAC and MOI Edge-token
principals resolve memory authority through the configured `moi` provider's
authenticated `resolve_memory_identity` callback. The request carries the IAM
`external_subject` and `provider_scope_id`. The response must bind the same
subject and workspace, the exact configured UC `issuer`, the mapped `uc_subject`
and an explicit `memory_access` decision. An omitted or mismatched identity,
workspace or grant fails closed before UC/Memoria access.

MOI decides `memory.read` and `memory.write` independently through current
workspace IAM. The grant is `none`, `read_only`, `write_only` or `read_write`;
write permission alone never enables reads, and read permission alone never
enables memory writes or maintenance. Session-end consolidation also reads working
memory: preparing or reusing its frozen snapshot requires fresh `memory.read`,
in addition to write admission and the fresh write checks on later mutations.
Explicit write-only saves remain allowed; consolidation waits for the
read grant rather than reading through a write-authorized deployment transport.
Reflection also requires both grants because candidate responses can contain
existing memory content. The canonical port resolves this compound requirement;
MOI checks both grants against one fresh workspace/identity resolution. Generic
ports must return matching backend/owner identities for their read/write checks.

Ordinary explicit mutations (`remember`, `update`, `forget`, `feedback`) return
gateway-owned receipts, not raw backend records. A deduplicated store or a
correction can otherwise return metadata inherited from an existing memory,
exposing it through write-only authority. Receipts retain confirmed memory IDs,
purge counts, newly created snapshot/feedback identifiers and bounded status
categories. Backend warning text is replaced by a local purge warning, and
mutation HTTP errors retain their structured status/remediation without the
upstream body. Pending/partial statuses remain distinguishable from completed
writes. Empty success responses retain their existing operation semantics;
`remember` still requires an exact nonempty memory ID. This projection is shared
by direct and Server-proxy tools for every grant; it adds no read request or
authorization lookup. Reading a resulting record requires a separate authorized
read operation. Reflection remains the compound read/write operation above.
The tool gateway resolves write authority again after a pre-operation safety
snapshot for forget and update. It uses the fresh credential only when the
owner, endpoint and credential scheme still match the snapshotted scope.

An active account, permission to chat,
a provider signature or an old UI capability projection is insufficient.
MOI seeds both grants once for eligible existing ordinary Roles without an
explicit memory policy. MOI also preselects both in the new-role form. API
callers supply their own complete policy. Administrators can remove either
grant, and the backfill preserves explicit policies. Where built-in memory is
configured, an eligible default Role can therefore authorize session-end
extraction without a separate permission change. Every operation resolves
fresh authority. An admitted grant also requires the existing live UC
account-status check. No decision is retained as a background capability, and
no denial or dependency failure selects unrestricted deployment credentials.

The workspace comes from the canonical Session's immutable provider binding,
created from verified HMAC or MOI runtime-token context. Edge registration
tokens retain their existing prohibition on provider Session creation; they
may access only a compatible same-owner, same-workspace bound Session.
Session creation stores its `ProviderRunOwner` and a server-keyed memory proof binding
user, Session, provider and workspace. Its signing domain is separate from the
older provider Session proof: historical client-supplied metadata plus an old
signature cannot prove a new memory boundary. Public metadata creation and updates
cannot supply or remove these reserved fields. The resolver verifies the proof
on every memory authority lookup. Chat admission must also verify the retained
workspace, including the Edge-token path, so transcript content cannot cross
workspace boundaries. A tool argument or the user's latest request cannot
select this workspace.

Fork creation retains the workspace identity only after verifying the parent's
binding and signs the child's own binding. Recovery verifies the child identity
and active canonical fork manifest; a legacy manifest alone is insufficient.
Old Sessions without the new binding remain ineligible for workspace memory,
and a new fork cannot turn their historical transcript into authorized memory.
Existing conversation access is distinct from eligibility to extract memory.
There is no implicit backfill, history copy or migration from account-level
memory. Requests that target a Session must use a newly bound Session.

Memory owners use the `mws_` prefix and a base64url SHA-256 digest of the ordered
JSON tuple `["astra.workspace-memory.v1", provider_id, workspace_id, issuer,
uc_subject]`. The 47-byte owner is stable, bounded and distinct from native UC's
`uc_` namespace. Session/Run user IDs are unchanged. Owner-scoped Memoria
transport is reused; the callback returns no long-lived user credential.

Observation, explicit memory tools and session-end maintenance use the same
Session-bound resolver. Each background attempt binds its owner and Session and
rechecks the current grant. Native UC, local-account and scoped-key login paths
retain their existing selection contracts.

The companion MOI callback must be deployed before this path is used. An older
MOI endpoint does not implement `resolve_memory_identity` and rejects it with
HTTP 400; adding a workspace parameter alone does not make that endpoint
compatible. Compare the two services' effective UC issuers byte for byte,
including any trailing slash. Cross-project acceptance must exercise the actual
MOI product path, user/workspace isolation and revocation, rather than treating
fixtures or passing CI as end-to-end readiness.

Session-end extraction stores an episode; it does not prove a later conversation
uses it. A model can recall memory through the explicit tool, and must treat
retrieved information as fallible evidence.

Close, memory-status and finalize retain request-bound HMAC verification of
method/path/body and the Session's provider scope. Each lifecycle operation
requires a fresh signature. Edge tokens retain their own owner namespace and
cannot control an HMAC-created Session merely by sharing its IAM subject.
Explicit MOI finalization verifies conversation and memory proofs in the same
Session lookup, then requires a current read/write grant before enqueue. The
worker resolves authority again at execution.
The memory proxy retains its user-token authentication contract. Store and
retrieve bind the supplied Session to the verified MOI token workspace.
Workspace-wide proxy operations without a Session use the verified token's
workspace and still check current IAM grants. This includes the Edge pre-mutation
snapshot. A subsequent correction or purge checks authority again. The proxy
preserves pending status for HTTP 202 responses to memory tool writes, including
empty receipts. Reflection needs both grants, and write-only responses expose
bounded receipts. The legacy Session update
route also verifies the workspace before closing a memory-bound Session.
For a fresh independent Run in an existing MOI Edge Session, chat preflight
checks the scope from the owned Session read. Run insertion checks it again
from the locked Session row, including child and retry admission. An early
idempotent replay reuses the request-owned check only for that exact Session;
a different durable Session still requires its own check. Memory operations
continue to resolve current IAM grants.
Status and finalize verify the existing Session and workspace in one read.
The MOI caller must invoke close/finalize for session-end maintenance.

The identity callback has a two-second request deadline including response-body
reads, and an 8 KiB response limit for success/error and chunked bodies.
Endpoint-specific pools preserve proxy and no-redirect policies; credentials
remain request-local and identity/grant decisions are not cached. Other
provider actions retain their 30-second deadline and 8 MiB response limit.

Exact memory deletion reports `not_found`, `partial` or `completed` from the
confirmed removal count and the number of distinct requested identities.
Only full confirmation clears those identities from the local recall selection.
A pending receipt leaves the selection available. An empty or inconsistent
terminal receipt cannot confirm an exact deletion.

MOI built-in read-only grants use product-neutral remediation, while scoped
Memoria logins retain their Connected apps instructions. Authority failures expose
only stable allowlisted categories (service credentials, timeout, transport,
unavailable, invalid response, upstream rejection), never provider body text.
The callback's explicit identity denial is HTTP 403 with error code
`moi_memory_identity_denied`; the resolver returns `Denied` for that exact pair.
Service-authentication failures, unclassified 403 responses, dependency failures
and malformed payloads remain authority errors. A denied account must not be
reported as a backend outage, nor may an outage be converted into consent denial.
