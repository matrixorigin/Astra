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

Extraction and remote session-end maintenance are Server-owned and run at
explicit Session close/finalize boundaries. Ordinary model rounds neither recall nor refresh long-term memory, and do not
load the current-session memory snapshot. Explicit memory tools and HTTP recall
remain available. This removes implicit credential resolution and remote reads
from every model preparation; users request memory when the task needs it. CLI
exit hands off through `POST /sessions/{session_id}/memory/finalize` using the
selected profile's fresh access token; it preserves the resumable Session and
never falls back to a client-side purge if the handoff fails. Explicit session
close enqueues the same maintenance within the canonical close transaction.
Direct/in-process providers continue to use the same governance algorithm.
Without a bound memory provider and session identity, CLI exit skips maintenance.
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

Turn observation uses the same composition-owned `MemoriaPort` template as
prompt recall and session memory. Each queued observation binds the authenticated
Astra Session and resolves current write authority and transport before
sending `/v1/observe`. The transport supplies the Memoria owner and authentication
scheme, with exactly one `X-User-Id` header; the worker must not derive them from
the request user ID or fall back to a deployment master key. Denied/read-only access skips observation; authority
lookup failures and grants revoked after admission fail closed.

Transport resolution performs fresh authority lookup without allocating an HTTP
client. HTTP memory operations construct their client from the resolved transport;
the observer keeps its own 10-second connect / 30-second request timeout and
no-redirect policy. The Server resolves its session-bound observer transport once per dispatch.

Observer run metrics distinguish `success` (backend accepted the request), `not_configured`
(no authority template), `access_disabled` (write admission denied), `empty`, and
`error`; success alone does not prove recall or prompt injection. Existing
success-rate dashboards must exclude skipped outcomes from attempted-request
denominators: use `success / (success + error)` and display skipped outcomes
separately. The bundled dashboard already displays each outcome as a separate
rate series and has no success-ratio alert.

Setting a deployment master key alone no longer enables the observer. Self-hosted
local-account fallback additionally requires `MEMORIA_SELF_HOSTED_MASTER_ACCESS=1`
and the existing eligible-account checks. The dispatcher skips workers without an authority template. A direct call to an
unconfigured worker reports `not_configured`.
Provider request authentication does not itself grant memory access. A provider
without a canonical memory binding remains disabled until an explicit identity
and memory-authority integration is established.

The background coordinator may launch a lightweight admission task, but it checks consent before loading snapshots, resolving an LLM, generating memory, or scheduling persistence. See [authentication](authentication.md) for issuer, credential replacement and retention.

MOI native UC uses the same resolver and consumers with an explicitly enabled
product-owned authority, not the local-password fallback or a second Memoria
login. Current UC status and canonical issuer mapping are checked for every
operation. Its bounded owner namespace and server-only credential are described
in [MOI native login](../guides/moi-native-login.md#built-in-memory). Ordinary
model rounds do not initiate memory operations, even when this authority is enabled.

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
attestation fails closed. No owner or grant cache is shared between operations.

Fresh schema contract `2026-10-16-v104` includes `agent_session_memory_work`,
the durable journal for extraction and governance. Ordinary turn completion
stores conversation input only through the canonical Context coordinator: it
does not clone the transcript into a memory job, run extraction, or create a
second post-loop settlement worker. Close/finalize enqueues one durable task;
the existing recovery driver materializes the latest committed Context head
and freezes input only when that task executes. This intentionally trades
per-turn long-term-memory freshness for fewer writes and model calls. Runtime-only
per-turn facts are not checkpointed separately for memory; extraction derives
content from the committed conversation and turn coordinate. No in-process
snapshot or per-turn handoff is required for recovery.

Destructive stages verify the canonical completed-turn
watermark and wait for execution settlement. If freshness cannot be verified or
materialization fails, working memory is retained.

Worker selection uses a database lease (90 seconds), with owner/session-specific
fencing through the existing Session write fence. Short preparation/checkpoint transactions take that fence; only
destructive working cleanup holds it across its bounded HTTP call. Optional reads, extraction
writes and reflection do not hold Session admission open while waiting on the
backend. Before cleanup, the fence rechecks execution settlement, the canonical
watermark and the exact frozen plan. The lease does not grant memory authority:
every read/write resolves current owner and consent. Extraction retains its 20-second attempt
budget; finalization retains a 60-second attempt budget. Restart and lease expiry
recover unfinished work. Failed attempts back off from 5 seconds to 16 minutes;
the managed recovery worker polls every two seconds with concurrency two.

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
is lost. Reads before a new write may still record a reused existing snapshot.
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

CLI keeps its five-second exit budget; that budget covers the durable handoff,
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
enables observation or maintenance. Session-end consolidation also reads working
memory: preparing or reusing its frozen snapshot requires fresh `memory.read`,
in addition to write admission and the fresh write checks on later mutations.
Write-only observation and saves remain allowed; consolidation waits for the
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
configured, an eligible default Role can therefore authorize automatic
observation without a separate permission change. Every operation resolves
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
Session-bound resolver. Per-process extraction services are cached by both
user and Session, retaining separate bound transports and rejecting extraction
requests for another Session. A new operation or recovery attempt rechecks the
current grant. Native UC, local-account and scoped-key login paths retain their
existing selection contracts.

The companion MOI callback must be deployed before this path is used. An older
MOI endpoint does not implement `resolve_memory_identity` and rejects it with
HTTP 400; adding a workspace parameter alone does not make that endpoint
compatible. Compare the two services' effective UC issuers byte for byte,
including any trailing slash. Cross-project acceptance must exercise the actual
MOI product path, user/workspace isolation and revocation, rather than treating
fixtures or passing CI as end-to-end readiness.

Observation acceptance proves that an observation was accepted, not that memory
was recalled or injected into a subsequent conversation. This change does not
wire automatic prompt recall: retained prefetch helpers have no production
caller. Explicit memory-tool recall verifies that narrower operation only.
The broader cross-session-memory issue remains open until a new conversation
recalls nonempty memory into model context.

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
A MOI observation resolves the Session binding, workspace IAM grants and UC
account status at dispatch. The authority lookup has a ten-second deadline,
and the Memoria request has a separate 30-second deadline.

After the owning Server settles a Run, it can send one best-effort observation
using bounded public conversation evidence. A new Run can retain the
verified adjacent public exchange from its Session. The observer encodes the
previous user message, assistant question and current reply as one ordered
dialogue so raw storage retains the referent. If a tool, a history rewrite or the byte limit makes the adjacent
exchange unusable, the new Run sends only its current user input to
`POST /v1/observe/standalone`. The extractor can retain an independent
preference and discard a confirmation whose referent is missing. Consecutive
user inputs stay together. If acknowledged guidance follows a public assistant
reply, the observer sends the exchange as one content string containing
ordered JSON pairs of speaker and text. Memoria's raw fallback can then store
the confirmation and its referent together. The complete opening or guided
exchange, including role framing, must fit Memoria's 6,000-byte UTF-8 extraction window. The optional final answer is
omitted if adding it would exceed the window.
Exchanges over 500 characters use `POST /v1/observe/complete`. An older
Memoria rejects that optional request and the Run still completes.
After a tool or a restored guidance boundary, Astra sends only the newly
acknowledged user guidance to `POST /v1/observe/standalone`. Subsequent guidance in the same window
can add context when the user inputs are consecutive. If an assistant reply
intervenes between those inputs, Astra skips the observation because a later
confirmation may refer to that reply. Memoria asks its extractor whether the complete user text
stands on its own and accepts only a verbatim result. Omitted tool output,
earlier requests and assistant answers are excluded. Missing or failed
extraction cannot create a raw memory. This endpoint also requires a
Memoria version that supports it. Guidance
batches are located by their acknowledged identities. A bounded fingerprint
of the public predecessors detects changes across history rewrites, while
compaction of unrelated history preserves the observation. A subsequent tool call
ends the previous guidance window. A current memory call or missing tool evidence skips
observation. A final answer that exceeds the remaining byte budget or lacks a
matching guidance owner is omitted. Tool results and private model state are excluded. Four process-owned
slots bound concurrent work. The dispatch counter records `capacity_full` when
all four slots are held before eligibility is checked; it does not count only
eligible turns. Saturation emits at most one warning per minute per dispatcher,
with Session and Run IDs and no conversation content, even when
metrics are disabled. The `astra_runtime::turn_observer` debug log records the
Session for each such admission attempt when explicitly enabled. Later turns are
eligible independently.
Observation performs no catalog discovery, claim, receipt or replay. The
existing durable session-end governance lifecycle continues separately.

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
