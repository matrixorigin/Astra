# Memory

> Status: target design contract.
> Last updated: 2026-12-19.

Memory owns durable knowledge across and within sessions. Context injection uses memory, but memory lifecycle, provenance, confidence, and deletion belong here.

## CLI memory preference

The user-level `[memory]` setting `enabled` defaults to true and never grants
access. The CLI applies the current user preference even to resumed sessions
and ignores project overrides. When off, the CLI restricts the memory tool for
the turn, including delegated work, and compaction uses no Memoria port.
This adds no retrieval or background job. It does not revoke other clients'
access, cancel ongoing work, erase history or disable explicit `/memory`
management. Account permissions still apply.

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
memory ID. A completed store receipt confirms persistence. Operation-specific
statuses must match the requested action. Conflicting success and failure
signals leave execution unknown. Verify the change before retrying.
A skipped deletion cannot confirm removal, even with a matching count. The
proxy and CLI retain a generic warning when Memoria reports one. Filtered
lists and searches reject the entire page if any result lacks the requested
type, so unrelated records cannot become deletion targets in the picker.
Proving later-session recall requires a separate read.

For a forbidden write, the tool reports a recognized sensitivity-filter or
access denial using a stable category. Unknown backend reasons remain unknown.
Mutation receipts omit free-form backend text and do not distinguish creation
from deduplication. A write receipt alone cannot prove session ownership.
Both `astra memory forget` and `/memory forget` accept `--if-session-id <session>`.
This option requires an authorized read and an exact ID and session match
before sending a purge. The read and purge are separate requests.

## Loading policy

| Layer | What the model can use | How it is loaded |
| --- | --- | --- |
| L1 · Preferences | Durable preferences and corrections saved as unscoped profiles | A small, reusable set of excerpts |
| L2 · Project index | Topics and decisions saved under the exact Git subject | Short excerpts with IDs in the same budget |
| L3 · Details | Specific facts, decisions and their context | Authorized `memory.expand` by ID or `memory.recall` by topic |
| L4 · Evidence | Available conversation history, tool results and execution records | Existing history and authorized inspection tools |

The model chooses relevance. Current instructions and live observations take
precedence. L1 and L2 use the same bounded Memoria pages and the notes'
own wording. They can use explicit topic tags and importance to choose
which entries get more space. There is no extra model call. A missing topic
cannot establish absence. Sensitive records remain subject to permission
and redaction policy.

## Backend boundary

The design does not require one physical backend. Vector, fulltext, graph, tabular, or MCP-backed memory can coexist as long as they satisfy the same provenance, confidence, deletion, and trace contract.

`ASTRA_MEMORY_MODE` selects one backend for the whole server at startup:

- `memoria` (default) calls the Memoria v1 HTTP API.
- `inline-memory` runs `astra_services::inline_memory` in process, on Astra's
  own MatrixOne database and connection pool. It needs no second service.

Both modes serve the same v1 requests behind `MemoriaToolTransport`. Owner
resolution, session ownership, permission and receipt checks are shared and do
not depend on the mode. In inline mode an active account owns its memory by its
Astra `user_id`. An MOI session stays bound to its verified workspace
credential, and UC accounts keep their built-in memory owner. An unresolved
owner is an error, never a shared default. The CLI reaches inline memory through
the server; it has no direct local connection to it.

Inline records are versions with a revision range. Each mutation locks its
owner's row and creates one revision. A snapshot names a revision and a branch
copies current records, so neither copies or locks tables. Replaced and deleted
text is removed at once unless a snapshot can still see it. Each owner has at
most 20 snapshots and 20 branches. Creating a snapshot at the limit evicts the
oldest generated safety snapshot, never a named one.

Inline mode deliberately differs from Memoria in these ways:

- Recall matches query terms with owner-scoped SQL `LIKE`, then ranks by term
  rarity, recency, confidence, feedback and session. It has no embeddings or
  entity graph, so a query without a shared term finds nothing.
- Only identical text replaces an earlier record automatically.
- Rollback restores the checked-out branch.
- `consolidate` reports overlapping records and changes nothing; `reflect`
  supports only `candidates`.
- Switching modes does not move existing records.

## Model-directed memory

The model decides when to use the `memory` tool in the current conversation.
It can remember useful facts and preferences, recall relevant context, and use
other supported memory actions when appropriate. Explicit user instructions,
permission and current memory access remain authoritative. Tool failures and
pending writes must be reported accurately; a conversation message alone is not
a confirmed memory write.

Session creation, turn completion, switching, close and CLI exit do not extract,
consolidate or clean up memories. There is no per-session extraction timer,
background extraction queue or discovery scan.

When memory is enabled and admitted, the model can directly call `recall`,
`expand`, `profile`, or `remember` on its first request. Use available context
first. A saved excerpt has an ID for reading missing detail. An explicit
save or lookup can return its receipt on the next model request without a
separate tool discovery round. No call is required on ordinary turns.
Direct saves accept content, memory type and project. Use `profile` for
preferences, `semantic` for lasting facts and `working` for session notes.
For `remember` and `recall`, use `project="."` for the current checkout.
Its repository name also selects that checkout, ignoring ASCII case. Both
forms use the exact Git identity supplied by the CLI. Without one, `.` fails
before any remote call and a name selects a named project. Other names are
case-sensitive and require explicit recall. Omit the project for global notes.
A confirmed save reports `project_scope` and `index_eligible`. Eligibility
depends on type and scope. It cannot guarantee inclusion in a bounded index.
Only `recall` accepts `scope=session` or `view`. Use `cursor` for `profile`
pagination and `level` for `expand` depth on the full contract.
The same compact tool definition stays visible after an empty or unavailable
index read. It grants no additional read or write permissions. A server
without a memory binding offers neither the direct tool nor its full contract.
Checking the binding makes no network or authorization request.

For edits, deletion or advanced fields, select the full `memory` contract with
`tool_search`. When a lookup is needed, the model can request it in the same
batch as selection. Inspect the results before applying the change with
`invoke_tool`. Selection and snapshot checks still apply. An explicit `-memory` in
`tool_surface.pinned_tools` defers the entire tool. In that case the catalog
includes a short cue if space permits. Disabling memory removes the tool from
both paths.

### Organizing the current conversation

`/memory organize` is one explicit turn on the bound session. The CLI selects
the existing memory tool and disables skill routing and Work selection for
this command. The model sees recall, expand, profile, remember and update
directly. It cannot delete notes. Normal grants and execution policy still
apply. The command has no separate agent, extraction queue or durable summary.

The server reads up to eight saved notes for the current session once, with
a three-second budget including authorization. A timeout, denial, unavailable
service or invalid page stops the command before the model can write. A valid
empty page means there are no matches **on that page**. Older or cross-session
notes may still be relevant. The model can recall by topic and inspect exact
IDs. The memory tool leaves trust levels to Memoria. The model cannot
assign a `trust_tier` to its own writes.
An update requires the latest observation of that ID to include the full note.
Expand a shortened preview or one from another project before replacing it.
The project name alone can match across different checkouts.
For a decision about the checkout, use `project="."`. For a separate named project, keep its name in
`project` and the note text. A name chosen at the user's request can
identify a user decision. An assistant reply alone cannot establish one.
The current Git root is relevant only to decisions about that repository.
Reads can run together. Organization admits at most one write per batch so
the model sees its receipt before another change can be sent. The model
can correct an argument rejection. An unsuccessful check, access
denial or unconfirmed write blocks further changes on subsequent rounds.
Check the receipts before retrying. An earlier confirmed write remains in effect.

The model receives a bounded history view for this request. It includes up to
6,000 characters of recent human input, 2,400 of assistant replies, 2,400 of
compaction summaries and 280 per saved preview. The message budgets include
per-message overhead. Long excerpts preserve both ends with a visible
`[…]` gap so a late correction can survive. Neither a fragment spanning a
gap nor a suggestion in a summary or reply can establish durable intent.
Tool output from older turns and detected
sensitive requests and their replies are omitted. Previous organization
reports are excluded. A visible memory deletion cuts off earlier
evidence. This is not a deletion ledger. A removal outside the conversation
may leave the original fact in chat history.

Astra keeps the original user and assistant roles for these plain-text
excerpts. The fresh session notes follow those excerpts, just before the
command. On consecutive requests the view also indicates that there was no
new conversation. The earlier request alone cannot establish a successful
save. The model can still reconcile missed topics or retry a failed check.
Before `remember`, Astra checks complete notes in the snapshot and confirmed
writes from this command. Equal content, type and storage subject prevent
duplicate saves even when optional tags or importance differ. Newer reads
and corrections supersede matching earlier evidence. A partial preview or
a matching project name alone is insufficient because different Git roots
and plain projects can share a name. The model judges paraphrases and corrections.
The response should explain what was checked, any gaps, and what changed
or why nothing changed, in the language of the latest user conversation.
The final prompt trace separately reports how many user messages and
saved previews survived. It flags partial history and partial note coverage.
An empty checked page remains distinguishable from a missing snapshot.
The snapshot and memory schema remain stable across tool rounds.
The command keeps its own tool results. The next ordinary request returns to
the conversation's original history and tool surface, including the visible
command and its results. Actual provider cache hits depend on provider policy.

The model decides what merits saving. Prefer explicit lasting decisions and
corrections over one-off exceptions or guesses. Reuse equivalent notes and
preserve unrelated details. Updates require an exact ID seen in a complete
preview from the current scope or a full tool read. A correction still uses
the existing snapshot and write authorization checks. No scan guarantees a
complete comparison. A no-op can finish in one model request. Reads and
changes can add rounds.

### Inspecting saved excerpts

The view describes the last assembled provider request of the completed turn.
After final budgeting the runtime verifies the exact typed memory section.
It clears dropped excerpts and marks ambiguous delivery as unverified.
A human message with the same words cannot count as an injected section.
During organization, saved excerpts count only when the complete command
snapshot survives final assembly.

The context event distinguishes the automatic index, working notes after
compaction and existing tool results in history. `memory_index` reports
availability, reuse and the lookup outcome. A read still in flight at dispatch
is `pending`. A snapshot retired by a write is `invalidated`. Neither condition
waits for a refresh or implies a service outage. `compaction_memory` reports the
working-note lookup separately, so a successful index cannot mask its failure.
A complete result with zero eligible entries covers only the checked window.
`memory_history` counts retained memory tool results, including failures, and
lists up to 16 distinct IDs from recognizable note bodies. Inspection starts
with the newest results, parses at most 64 KiB and marks incomplete details.
An ID-only mutation receipt supplies no note text. The runtime manifest records
admitted IDs, types and estimated text tokens without copying note bodies.
A retained result proves neither current access nor freshness. Existing chat,
tool output and logs have their own retention policies.

The context binder records previews in the order selected after deduplication
and budgeting. It keeps the highest-ranked entry for each saved ID and
deduplicates anonymous entries by content. Different saved IDs remain
independently expandable even when their excerpts match.
The section budget includes the heading, evidence markers
and separators. Excerpt counts estimate the admitted note text before
display truncation, excluding runtime guidance and formatting.
When the 100-character display preview is shortened, the context trace
includes `excerpt_sha256` for the text actually admitted after budgeting.
It lets an observer verify a known excerpt without storing a longer preview.
The digest cannot establish the contents of any omitted suffix.
Only admitted text with a memory ID and type is eligible.
If the budget fits only a marker and introductory guidance, the binder skips
that entry and tries the next note. Trailing pagination guidance is included
only when it fits in full.
Inventory warnings remain visible to the model and do not count as notes. When
volatile delivery is suppressed the prompt report has no such entries.
The existing context event carries the result and any index read failure
to the CLI. Only a breakdown with `memory_admission_recorded: true` confirms
which excerpts were included. Earlier producers used `repository_memories`
for candidates. A new root context event replaces the previous breakdown,
even when the new event omits it. Progress events can be lost, so the CLI
keeps the breakdown at settlement only when its request ID matches the
terminal request ID. Late progress cannot replace the settled prompt.
Missing evidence leaves the preview unavailable.
Diagnostics distinguish a skipped check, work still pending at dispatch,
failure, partial coverage, a checked empty window and reuse. They contain
no upstream response bodies. A pending read can supply a later model request
in the same turn, without starting another check.
`/memory context` reads the completed turn’s local trace. The view describes
assembly only. It cannot establish that a note influenced the answer.
The session telemetry summary counts turns with visible saved excerpts separately
from retrieval results. Turns without admission evidence are reported as
unobserved and excluded from the visibility denominator.
Both `/memory context` and `/context` hide prompt excerpts when memory is off
or the current session and turn cannot be verified. Historical traces can
still supply usage and compaction diagnostics. Reading the current note
uses the usual authorized route.

### Session index

A permitted interactive root input starts at most one optional check during
normal request preparation. Admission requires enabled memory, a usable tool
binding and a provider accepting optional context. Headless runs, delegated
work, Work runs, explicit organization, reconciliation and manual compaction
skip it. Model dispatch never waits for the index. The runtime samples the
result after preparing the tool catalog, just before binding the prompt.
A late result can join a compaction pass or the next tool round. The process
admits at most 16 concurrent optional checks without queuing excess requests.
Explicit operations have their own path.

The tool gateway, safety snapshots, session lists and cold index reads share
HTTP connections within the process. Loopback and remote targets use separate
clients to preserve proxy policy. Clients reject redirects and store no owner
or credentials. Each request supplies its own authorization and deadline.
Index reads validate the owner and queried scope of every returned row.

Each eligible new human input needs a current read grant before any reuse.
On a database-backed server, the grant check can still issue an authorization
query on a cache hit. A hit skips the Memoria list requests. Ordinary tool
continuations reuse the input's check and issue no index queries.
The in-process cache binds the session to the Astra user, resolved owner,
backend, credential identity and exact project. It stores no credential or
grant. Each validated page, including an empty window, is reusable for five
minutes from acquisition. Age is checked on access, with no periodic refresh
or sliding extension. Other processes' writes become visible on a subsequent
eligible input after this interval. A long tool loop does not poll for changes.
The least recently used index is evicted above 16,384 sessions. This cache
cannot evict an explicit recall selection used for deletion.

Idle sessions schedule no index reads or grant checks. Operational
[health checks](../reference/api-reference.md#get-health) are independent
of these indexes. A configured server probes storage once at startup and
then only on diagnostic demand. Neither operation reads a user's index.

Local write dispatch invalidates all indexes for the owner before sending the
mutation, including updates, deletion and writes with uncertain outcomes.
The bounded index and recall registries track sessions by owner, including
pending reads. Under one lock, dispatch checks any supplied selection, retires
that owner's indexes and pending selections, and clears completed selections
that overlap the targets (all when the targets are unknown). It does not scan
other accounts. Reads racing a write cannot publish a new selection or index;
the fence stays up until the last overlapping write finishes or is cancelled.
Disconnect and credential replacement also retire the owner's local indexes
and recall selections. The session reserves its slot before authorization.
A late grant or page cannot restore a retired slot. Other instances check
authorization on the next eligible human input. A denied grant, changed
scope, session reset or eviction prevents reuse.
Tool continuations and provider retries drop retired excerpts and wait for
the next human input to refresh. Already dispatched requests cannot be
recalled. Explicit reads always check current permissions independently.

On a miss the runtime reads one page of up to ten profiles and one of up to
six project records when a Git subject is available. It validates every row
before filtering. Complete duplicate notes of the same type and subject share
a slot after trimming outer whitespace. Matching prefixes and partial records
remain distinct. Conflicting copies of one ID invalidate the page.

Up to five unscoped preferences and three project notes receive detailed
excerpts. Remaining eligible records on those pages receive short topic
hints with their own IDs. If the index is full, detailed notes get twice
the body budget of topic hints. Short notes release unused space to the
others. When a page exceeds its detailed slots, higher
explicit importance wins. With equal importance, a repeated first tag
yields to new topics and untagged notes. Remaining ties keep page order.
The tags themselves are never injected by this ranking step.
The cursor stays with the last eligible preference in backend order and
is withheld if any preference is omitted. The runtime never follows it
automatically. Use `expand` for an exact ID or `recall` for missing context.

The project page requires an exact Git subject and excludes working notes.
The CLI derives the subject in its existing branch query from the repository
name and a digest of the absolute Git common directory. Linked worktrees share
it. Separate clones normally have different subjects. The hint carries no
path or remote URL. Without a supported checkout only the profile page is
read. General topics outside this scope remain available through explicit
recall.

The two pages run in parallel within one 250 ms deadline including
authorization and client setup. Timeout diagnostics distinguish these steps
from a page read or waiting for another reader. Concurrent readers of the same
page share its fetch. A
temporary page failure preserves the other page. The next eligible input
only retries the missing page. An explicit access denial on either page
retires the entire index. Each page backs off independently after two
service failures. Two consecutive grant timeouts pause both reads.
After 30 seconds one new check can probe the failed step.
When every requested page is cooling down, the server skips grant lookup.
Account-specific denials and rate limits do not trip the shared circuits.

The index retains at most 32 source characters per topic and 280 per detailed
entry. These limits bound cache size, not the page's display budget. Only the
binder budgets the page, after any working-note omission notice. It reserves
space for identities before sharing the remaining budget
across bodies, so long multilingual notes can coexist. The rendered index is capped
at 768 estimated tokens including heading, IDs, labels, separators, ellipses
and cursor guidance. The outer section budget can reduce it further.
Compaction working notes use remaining section space. A working-note omission
notice retains priority. See [context and prompt](context-and-prompt.md#memory-injection)
for placement and cache behavior.

### Compaction and restore

Automatic compaction decides what needs reducing before it considers saved
notes. A high pressure tier alone never starts a working-memory read. On the
first actual reduction of a run, the server can check session-scoped working
notes with a fresh grant. This optional read shares the process capacity limit
and has a 250 ms deadline. Repeating a request-local reduction in subsequent
tool rounds does not repeat the read. Slow or unavailable memory cannot
cancel a valid reduction. Explicit recall remains available independently.

When retrieval reaches its limit or a record does not fit the memory budget,
a volatile context notice tells the model that working memories may be missing
and can be recalled when relevant, subject to the available context budget.
Retrieval caps candidates using the history estimator. The binder measures
the rendered section, and the final wire check charges the delivered content.
When no full record fits the retrieval budget, a bounded prefix can still
reach the binder alongside the notice. The prefix uses the same token estimator
as retrieval, including for mixed-language notes. Freshness labels precede
the note body. Both stages mark clipped working notes with an ellipsis.
If the final prompt budget first causes an omission, the binder adds the
same notice. The binder reserves space for the complete notice if it fits,
then selects complete records. If none fits after the notice, the binder
includes a prefix of the highest-ranked working note that can show saved
text. The notice does not trigger reads beyond the existing retrieval bound
or guarantee automatic inclusion. Session restore uses the
canonical conversation without waiting for optional memory. A model-selected
memory operation can add a tool round trip, and its actual work is subject to
the configured backend's capacity. Session deletion removes local session data
but does not promise to erase remote memories; explicit deletion and Memoria
retention govern those records.

This design does not migrate or identify records written by the retired
automatic extractor. Recreating the Astra database does not clear external
Memoria storage. Deployments must start with clean Memoria data for affected
owners; otherwise old snapshots may be retrieved as ordinary working memories.

If a preference or earlier decision could change the answer and the conversation
does not already supply it, the model can recall it before deciding. Save
durable guidance with its applicable project or task scope. Current instructions
take precedence.
A one-turn exception does not imply a permanent preference. Recall with
`memory_type` restricts retrieval before ranking. A session recall restricted
to a non-working type skips working-memory reconciliation. Both the terminal
and the CLI support this filter, for example `/memory search --type profile review`
or `astra memory search --type profile review`.

In the terminal, open `/memory` and press Tab to search, organize the chat
or choose a type. Empty lists and searches open those actions directly.
A failed request shows its error. Enter fills the composer for review.
The list shows content first with type, date and tags below. Type to filter
this page. Open a row to see its full ID and press Delete to prepare a
deletion for review.

Start a durable note with its topic and scope so the preview is useful.
Preserve why a decision was made. The `scope` filter applies to recall.
A `remember` call with `scope` is rejected before writing. Use
`memory_type=working` for session notes. When a user revises existing guidance,
correct the relevant record by ID and use the returned ID for later actions.
Corrections change content only. Supplying `memory_type` on update fails
before snapshots or writes. A completed ID correction that returns a different
`memory_id` identifies the old ID as `replaces_memory_id`. Reads require HTTP 200 and a confirmed
response. Before displaying or deduplicating notes, Astra rejects missing IDs,
blank content, inactive rows and conflicting content or types for the same ID.
Different ranking scores alone do not constitute a conflict. A missing or inactive note is
reported as unavailable. Previously delivered excerpts remain historical
evidence in that conversation.

When preferences matter but there is no specific search term, the model can
request `profile`. One authorized list read returns up to five profile IDs and
96-character excerpts. A partial page includes `has_more` and `next_cursor`.
Use `profile` with that cursor only when another page is needed. Each page
checks the current read grant. For profile, CLI lists and paged compaction
reads, a continuation cursor must be a 32-digit hexadecimal ID matching
the final record. Memoria returns IDs in descending order, so each new cursor
must be strictly smaller than the previous one. An inconsistent page cannot
offer another page or a deletion action.
The index offers the last profile ID as a cursor only when more records
are available, the ID is valid, and the selected preferences and the complete
hint all fit in the prompt. A cursor must not skip a preference omitted by ranking. Neither path
follows a cursor automatically. For a known topic use typed recall with the
project and topic in the query, then expand the relevant IDs. Project names
guide relevance within the account and do not enforce repository isolation. Passing a query to `profile`
returns guidance to use `recall` before any backend read. This account-level browse
does not change the latest ranked recall selection or request aggregate stats. No client cache survives a change of account.

Each recall returns up to the requested number of matches (10 by default,
at most 100). For general recall the tool requests one candidate window of
up to twice that limit, capped at 100. It validates the full response, keeps
one hit per ID and puts exact ID and complete text matches first. Additional
IDs with the same complete text, type and subject (also session for working
notes) fill spare slots after distinct matches. For cross-project previews with
a valid runtime Git hint, exact matches are followed by that
Git subject, then unscoped profiles, then other candidates. A matching name
alone does not qualify. Backend order wins within each tier. No hint adds a
filter or another read. Full and explicitly project-filtered reads do not use
these hints.

A cross-project preview can mark `previously_recalled_id: true` when that ID
was in the preceding live selection for the same known owner and session.
This is not evidence of an unchanged version, an opening excerpt, or text
still in context. Returning the latest text takes precedence over suppressing
repeats; an ID match alone never hides or demotes a correction.
Only returned IDs enter the selection. Strict session recall keeps its original
request limit and order so unranked additions never displace ranked hits.
The default overview includes up to 280 characters of each note. Compact uses 96. Longer
notes carry `truncated: true`. Use `expand` with the returned ID for the
current record or request `view: full` explicitly. Recall never adds an age
label to `content`. The optional `freshness` field and compaction labels use
elapsed 24-hour days from the RFC 3339 `observed_at` (otherwise `updated_at`),
including its UTC offset. Invalid or future timestamps and ages under two days
have no label. Previews are excerpts, not generated summaries. They are derived
on read, so a correction cannot leave a separate summary behind. No per-user
directory or memory content is inserted into the stable prompt prefix. Tool
results enter the conversation only when requested.

Remember stores tags and importance in Memoria's `extra_metadata`. These
annotations do not set confidence or affect ranking. Update corrects content
only. The model must supply one exact `memory_id`, the complete corrected
`content` and a `reason`. Recall first if the ID is unknown. Mixed targets,
scope filters, blank corrections and metadata changes fail before a snapshot
or write. The HTTP API keeps query correction separate from correction by ID.
Only the ID route can attest which previous ID was replaced. It uses the
same route ID for the operation, selection invalidation and write-only receipt.

A forget call takes exactly one of `memory_id`, `memory_ids` or `selection_id`.
A selection covers the entire recall result. If more than 64 distinct IDs
match or the result exceeds the inline tool budget, the notes remain
available but no bulk selection is issued. The Server retires a call’s selection
if redaction, hooks or the final batch byte budget change or omit its result.
A late failure cannot retire a newer call’s selection. A stale selection error
asks for a fresh recall and never supplies another selection ID. Use a narrower
query or compact view to verify the intended records before deleting.
Explicit IDs must match exactly, including whitespace.
After the safety snapshot, the tool rechecks the selection and its IDs in the
same critical section that retires affected selections. Corrections and deletes
via the tool or HTTP proxy retire matching selections across the owner's
sessions in this process at dispatch. Query mutations, rollbacks, branch changes,
saves and reflection retire all of the owner's selections. Memoria can replace
a similar note without reporting its previous ID, including during automatic
reflection. Creating a safety snapshot preserves selections.
Reads overlapping a write for the same owner still return content
but cannot publish a deletion selection. New reads can publish one after the
last overlapping write finishes or is cancelled. A lost, malformed or
incomplete write receipt leaves the outcome unknown, even when the service
returned HTTP success. Verify before retrying.
Use the new ID or recall again before a destructive follow-up. A later tool's
success does not establish usefulness, so it does not generate feedback. Explicit
feedback remains available. The selection is bounded process-local state; after
eviction, restart or routing to another Server, recall again before using it.

Model-saved memories can be inspected or deleted by their exact IDs through the
memory browser, or found through an explicit recall. Only the latest memory
panel request can open a view. Deletion invalidates outstanding panel reads,
so a late response cannot redisplay a deleted record. Confirmation also closes
open lists and details containing that record, including a covered parent list.

## Credential authority and admission

The Server composes one per-user memory authority policy for explicit tools,
HTTP routes and compaction. Each operation resolves its current owner and grant;
read and write access are independent. Reflection requires both grants because
its response can expose existing memory. A disabled or unavailable provider is
reported through the existing tool error boundary; it never selects another
account's credentials. Disabling sharing does not erase existing records.
When access is off or denied, continue without memory and respect the current
grant. A timeout or unavailable service does not establish an empty result or
a successful write. Verify uncertain mutations before repeating them. Only
a valid empty result confirms that no entries were returned. Malformed replies
and failed reads must not supply evidence or echo backend content.

Hosted and browser-login deployments use the application-scoped credential
resolver owned by authentication. Missing binding or `none` disables access;
`read_only`, `write_only` and `read_write` permit only their respective
operations. Consent denials distinguish disabled sharing from read-only write
denial. Mutation receipts omit free-form backend text and distinguish accepted,
pending and completed work.

Trusted self-hosted deployments may explicitly enable
`MEMORIA_SELF_HOSTED_MASTER_ACCESS=1` with `MEMORIA_MASTER_KEY` and no
`MEMORIA_WEB_URL`. A persisted scoped binding wins. Only an active local password
account without a scoped binding or retained Memoria identity can select this
owner-bound fallback; disconnect, deactivation and lookup errors fail closed.
The backend must support the `Memoria-Owner` scheme introduced by
`matrixorigin/Memoria#250`. Provider authentication alone does not grant memory
access. See [authentication](authentication.md) for credential handling.

Strict session recall checks the owner and session on every row. The server
attests the Astra user, Memoria owner and session in `memory_scope`. The CLI
also verifies the session. Both paths check project and type filters on each
complete page before merging or limiting results. The supplemental page must
contain only working memories even when ranked recall allows every type.
A mismatched ranked page
fails the read. A mismatched supplemental page leaves valid ranked results
intact and marks the check incomplete without exposing IDs from that page.

General recall preserves relevance ranking, so a full result can omit a
recently saved working memory. The response can list a bounded number of
unranked IDs that did not fit. These IDs do not establish a query match.
Use the ID from a confirmed write receipt to expand that note directly.
Query text never selects a different operation.
Memoria does not support `min_confidence` on retrieve or
search, so Astra rejects it rather than silently returning unfiltered results.

Snapshot, branch and health management also resolve the current grant and
workspace scope. Until [Memoria #589](https://github.com/matrixorigin/memoria/issues/589)
is fixed, snapshot names must start with a letter, contain only lowercase or
uncased letters, digits or underscores, fit in 40 UTF-8 bytes, and not use the
reserved `mem_snap_` or `mem_milestone_` prefixes.

## Learning boundary

Memory is not training data by default. Learning artifacts require consent, redaction, quality gate, lineage, and deletion propagation.

A memory retention request alone does not establish a durable Work task. A turn
that prohibits tools must not create Work through automatic admission. Ordinary
conversation-only acknowledgment needs no lookup or storage caveat.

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
enables memory writes or maintenance. The model's memory tool requests
`mode=candidates` for `reflect` so the model can decide whether to save anything.
The tool accepts a completed reflection only when Memoria returns a candidate
array and reports no new scenes. An empty array is a valid result. A failed,
skipped or missing response is a tool error. The HTTP reflection endpoint
also supports backend synthesis. Both paths
require both grants because candidates can contain existing memory content. The canonical port resolves this compound requirement;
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
writes. The tool and the management API share the same validated deletion
receipt with requested, deleted and unresolved counts. Only a complete
match confirms all requested IDs. A partial count cannot identify which
notes were removed. HTTP 206 cannot confirm a mutation, even with a success body.
Completed stores and corrections require an exact, unambiguous memory ID
and cannot return an inactive record. This projection is shared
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
configured, an eligible default Role can authorize explicit memory operations.
Every operation resolves fresh authority. An admitted grant also requires the existing live UC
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
Existing conversation access is distinct from eligibility to access memory.
There is no implicit backfill, history copy or migration from account-level
memory. Requests that target a Session must use a newly bound Session.

Memory owners use the `mws_` prefix and a base64url SHA-256 digest of the ordered
JSON tuple `["astra.workspace-memory.v1", provider_id, workspace_id, issuer,
uc_subject]`. The 47-byte owner is stable, bounded and distinct from native UC's
`uc_` namespace. Session/Run user IDs are unchanged. Owner-scoped Memoria
transport is reused; the callback returns no long-lived user credential.

Observation and explicit memory tools use the same Session-bound resolver.
Each operation rechecks the current grant. Native UC, local-account and scoped-key login paths
retain their existing selection contracts.

The companion MOI callback must be deployed before this path is used. An older
MOI endpoint does not implement `resolve_memory_identity` and rejects it with
HTTP 400; adding a workspace parameter alone does not make that endpoint
compatible. Compare the two services' effective UC issuers byte for byte,
including any trailing slash. Cross-project acceptance must exercise the actual
MOI product path, user/workspace isolation and revocation, rather than treating
fixtures or passing CI as end-to-end readiness.

A model can recall memory through the explicit tool, and must treat retrieved
information as fallible evidence.

Session close retains request-bound HMAC verification of method, path and body
and the Session's provider scope. Edge tokens retain their own owner namespace
and cannot control an HMAC-created Session merely by sharing its IAM subject.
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

The identity callback has a two-second request deadline including response-body
reads, and an 8 KiB response limit for success/error and chunked bodies.
Endpoint-specific pools preserve proxy and no-redirect policies; credentials
remain request-local and identity/grant decisions are not cached. Other
provider actions retain their 30-second deadline and 8 MiB response limit.

Exact memory deletion reports `not_found`, `partial` or `completed` from the
confirmed removal count and the number of distinct requested identities.
When the proxy echoes the requested IDs, they must match the request as a
set without duplicates. A conflicting identity or count cannot confirm a
deletion. Dispatch retires the affected selection even if the receipt is
pending or lost. Recall again before retrying.

MOI built-in read-only grants use product-neutral remediation, while scoped
Memoria logins retain their Connected apps instructions. Authority failures expose
only stable allowlisted categories (service credentials, timeout, transport,
unavailable, invalid response, upstream rejection), never provider body text.
The callback's explicit identity denial is HTTP 403 with error code
`moi_memory_identity_denied`; the resolver returns `Denied` for that exact pair.
Service-authentication failures, unclassified 403 responses, dependency failures
and malformed payloads remain authority errors. A denied account must not be
reported as a backend outage, nor may an outage be converted into consent denial.

For project-specific writes, supply the stable project name in both
`remember.project` and the content. The CLI sends the same Git hint on
later turns so explicit saves and recalls match the automatic index. An exact,
case-sensitive match to the Git root name uses the local Git subject.
Other names use the Memoria subject `project:<name>` and require explicit
lookup. Existing notes keep their subjects. `recall.project` applies the
same exact subject filter before selection. Astra rejects a mismatched page.
Omitting the filter searches across projects within the authorized scope.

This hint guides relevance. Moving a repository can change it, and reusing
the same path, including on another machine, can reproduce it. Account and
workspace authorization still determine access. When memory is disabled, the
model should use available conversation context and user fallbacks without
looking for alternate storage.
