# Client surfaces and deployment

> Status: target design contract.
> Last updated: 2026-12-15.

Client surfaces and deployment owns Web, CLI, TUI, Edge process, API clients, and deployment topology boundaries. It does not own agent semantics.

## Client surfaces

| Surface | Responsibility |
| --- | --- |
| Web | Multi-device UI, streamed run projection, provider selection, task/status display. |
| CLI/TUI | Local interactive interface, local provider control, terminal permission UX. |
| Edge agent | User-owned provider process for workspace/local capabilities. |
| API clients | Programmatic access to sessions, runs, events, and provider bindings. |

All surfaces consume the same backbone state and projections.

Transcript clients consume ordered items, stable source event identities,
`next_before_seq`, and `has_more`. Root conversation, run, and session scopes
remain distinct. Responses contain no physical page references or page hashes;
local fallback selection compares actual conversation coverage. Work views use
the committed transcript cursor and item commitment fields to assess publication.

## Deployment responsibilities

Deployment may provide:

- cloud API server;
- MatrixOne/state store;
- artifact storage;
- queue/workers;
- Edge connectivity service;
- optional managed workspace runtime;
- observability stack.

Astra runtime server does not implicitly become a Kubernetes scheduler or a local executor just because it is deployed in cloud.

### Agent binding addressing

Agent Binding APIs and chat requests remain authenticated. Registration
idempotency is scoped to the authenticated registrant; subsequent read, chat
resolution and disable operations address the binding by ID and do not re-match
the caller's user or principal scope. Product authorization remains the
integrating application's responsibility. Session/run ownership and data/tool
authorization are unchanged. This is a transitional addressing contract; the
complete contract persists the registering provider and requires both provider
identity and binding ID for lookup, runtime use and disable operations.

## Web integration

Web integrations should use runtime contracts, not private implementation assumptions:

- session/run APIs;
- SSE or stream events;
- provider selection APIs;
- task projection;
- artifact metadata/download;
- sync/provider status;
- auth and workspace authority.

## TUI/CLI

CLI/TUI owns local interactive ergonomics but not separate agent semantics. It should expose:

- provider health;
- permission prompts;
- sync status;
- task projection;
- local diagnostics;
- reconnect/resume.

The compact TUI keeps the current turn's elapsed time visible alongside live
output when screen space permits. As completed model requests report usage,
it shows the run's reported input and output subtotals. Input includes
reported cache reads and writes. Input continuations and expanded tool output
respect display-cell width, preserve source whitespace, and adapt to terminal
resizing. Full transcript export uses logical text rather than terminal-width
wrapping and labels user and assistant messages separately. The terminal controls the font, and the TUI provides glyph and color
fallbacks for limited terminals.
Delegated conversation headers use the selected run's observed status and
duration; they do not attribute other agents' activity to it. Tab identity
follows the existing pending-to-bound run projection, and transcript paging is
sized to the space actually available after workspace and approval chrome.


A CLI turn consumes one Server-owned SSE execution stream. Edge callbacks run
inside that stream; their completion never grants the client another model
round. The client uses shared ingestion, context trace and continuity checkpoint
projections without constructing the runtime execution-loop state. Provider
recovery, action admission and completion policy remain with the Server.

For parent processes driving the CLI, the
[external agent stdio contract](external-agent-stdio.md) defines the wire
protocol and how a trusted launcher restricts one caller. The
[CLI reference](../reference/cli-commands.md#stdio-app-server) describes
the supported interface.

Process-local runtime notifications remain with the turn's local control owner
until successful durable settlement. Authentication and session retries resend
uncommitted facts; notifications arriving after request admission remain queued.
Durable user guidance keeps its Server acceptance and disposition protocol.

The TUI composer exposes Enter for ordinary submission and Ctrl+Q for explicit
next-turn conversational input. The latter stays in the existing client-owned
FIFO and never becomes current-run guidance. Enqueueing alone does not close
guidance admission. Buffered paste is applied before later editing, completion,
and external-editor actions; its guarded Enter cannot submit or resolve an
approval. During a run, ordinary messages stay in the existing
pending-intent list until that turn binds its Run, then are submitted in order.
An uncertain delivery is not retried as a new message, and unsent messages
remain editable if the turn cannot hand them off. The ordinary lifecycle
handoff, modal/draft gates, session-change restoration, and guidance custody
rules remain authoritative. Local controls retain their dispatcher semantics.
The primary turn stream carries guidance dispositions. After it closes,
unresolved accepted messages receive one exact receipt lookup; a failed or
still-pending lookup remains unconfirmed and is not resent.
When an acknowledgement is lost, the CLI checks the original intent once
after its turn ends, provided it is still pending in the same account and
session. Opening the root message list with `/messages` or Alt+U is local.
Select an unknown message and press C to check it again after its turn,
Y to copy it, or D then Y to discard the local copy. Discarding does not
cancel server processing. A returned message can be restored to the composer
with R then Y. Restoration parks the current draft and leaves the list open.
Close the list with Esc and review the restored draft before sending it.
An applied receipt shows a short preview for the originating task. Alt+R
opens the full local message while the session remains attached. The local
receipt does not survive replacing the current session view. An
accepted receipt confirms delivery but not use. A failed lookup preserves the
last confirmed status, and checking never resends the message. The lookup adds
no recurring or ordinary-turn query.
The agent navigator's message action targets the selected agent. A previous
message still being sent keeps a later draft editable; if its delivery is
unknown, the user may explicitly send the later message despite possible
reordering. A message the agent did not use stays available in the current
client as a target-scoped draft; Alt+U opens it for editing and retry, copying,
or explicit discard. An unconfirmed message is instead marked as possibly
delivered and is never retried automatically. Pending-message lookup and
retry are scoped to the original account and session. Open child editors and
their unsent edits stay local to that owner and session when switching away
and back. Delivery receipts still update the original message; edited text is
never sent automatically. Retained editors share a bounded local budget: an
explicit switch is refused if the original session is not yet bound or the
drafts cannot fit, and an unavoidable scope change warns if any edits cannot
be kept. Browser sign-in and account changes that would reset an unbound
message are refused until it is resolved or copied and discarded; same-account
password reauthentication can proceed. If a retry cannot be sent, the exact
submitted edit remains locally recoverable within the pending-message budget;
otherwise the editor asks the user to copy it before closing. Closing an editor
can discard later unsaved edits. These drafts are local, not durable, and are
not sent to the main conversation.
Child guidance receipts normally arrive on the existing parent live channel.
If a receipt is delayed, the client performs one owner- and session-scoped
lookup by intent identity; it does not attach another Run stream or replay its
history. An accepted receipt remains pending if the child is paused or has
not yet processed the message. A manual check reports a failed or pending
lookup without changing the last confirmed fact. Reconnection or a failed
lookup never turns an unknown delivery into permission to resend it automatically.
A `/model` selection may be made while a turn is running. The active Run
rechecks the selected Offering and applies it at the next model-round
boundary it observes. The interface reports the request as pending until the
Run confirms application; an already started model request or tool continues
unchanged. Rejected or unconfirmed changes are not presented as applied.
An interrupted model-change commit remains unconfirmed; the Run's original
cancellation and deadline still bound admission and confirmation.
The selected model is also used by this client for later turns, including
queued messages. `/model clear` removes the client's override for later turns.
Permission changes likewise remain visibly requested until the active Run
reports that its execution boundary applied them.
During an active turn, `/allow` and `/allow read_only` use that same permission
control. `/plan` requests read-only planning at the next observed boundary and
submits the planning instruction only after the exact permission application is
acknowledged. Repeating `/plan` requests planning again; `/allow auto` or the
permission picker leaves Plan mode. If the task ends or the request is superseded first, the original
command is returned for editing while the same session remains attached; it is
never inserted into a different session. The request leaves a running tool and
its foreground wait intact. Ctrl+B explicitly moves that work to the background.

The idle and active dispatchers share a read-only `PanelContext` for command
views. A panel identifies the command path and running activity along its
top edge. Focused keys stay on the lower edge, with session status outside
the panel. Measurement, drawing and cursor placement share one content
rectangle. Approvals and conversation tabs retain their own presentation.
Nested Work and memory pages use the existing view stack so returning
preserves selection without repeating reads.

During execution the transcript and agent views use the same live sources
as Ctrl+O and Ctrl+G. Session, statistics and inspection panels label
turn-start values. Context can show live occupancy before assembly evidence
is available. Account reads and pagination use the admitted owner and
session attachment. Late results respect the current focus. The settings
editor saves defaults with the same scope and validation as idle editing.
Tips can change immediately. The existing configuration router refreshes
effective settings after the same session settles. Commands that require
exclusive session access wait in the local queue with explicit feedback.
Opening and closing a view never submits guidance or interrupts a tool.
The explicit `/stop` and `/exit` controls retain their lifecycle behavior.

Only a user-initiated TUI copy can emit an OSC 52 clipboard request. Desktop
helpers run off the input loop. The TUI writes bounded, Base64-encoded
requests between frames and reports terminal delivery as unconfirmed.
Transcript content and redirected output cannot emit this control sequence.

Live controls use the credentials admitted for the physical run. A static
gateway bearer is never replaced or refreshed using an unrelated saved profile.
Local notices and catalog errors remain visible during execution without
finishing an in-flight tool; live transcript deltas reuse unchanged history.
A typed client wake rechecks owner/Session attachment and input gates before
consuming one FIFO entry. Input remains in the FIFO until consumption; terminal
paste protection and popup handling apply to user gestures independently.
A guarded paste-tail Enter on an empty composer is consumed without creating a
new draft; explicit newlines and nonempty drafts retain their handoff gates.
This queue has process-local custody, not durable Server acceptance or recovery
across client restart; it does not add a runtime delivery class or scheduler.

The startup card reserves terminal width before styling and clips text by Unicode
display cells. Native MOI login uses a short `MOI` display label, not its internal
credential profile identifier. Narrow or short terminals use a static presentation;
animated frames must not wrap and invalidate cursor-up row accounting.

Mutable assistant replies use a bounded Markdown tail in both the main viewport
and the Ctrl+O transcript. When the byte window or rendered-row budget omits earlier
text, a preview-only notice occupies one row within that same budget; its wording
shortens to fit narrow terminals. The complete received source remains unchanged.
Once output settles, the complete reply becomes available in the transcript and
is queued for native scrollback through the existing background layout and bounded
drain, independently of the statistics footer. A still-live tool prevents premature
settlement. The notice does not imply a model context limit, and Ctrl+O does not
provide the complete reply while it is still streaming.

Compact chat and primary workspaces draw every transient frame on the
session-owned alternate screen. Compact chat uses a bottom-aligned viewport. The
live cell receives its natural height before a bounded committed-history tail
consumes the remaining rows. Assistant previews reuse a prepared layout or an
independent bounded live-layout cache; they do not synchronously prepare the
complete final Markdown layout or replace its scrollback cache. Physical wrapping
happens before tail clipping, and redundant trailing separators are removed so
short viewports retain the latest nonempty result. Primary workspaces use the
full screen. Ctrl+O opens the scrollable, searchable transcript.
With a bound session, press L there to inspect local history, including command
receipts and inline errors. Local history loads and reflows in the background.
Esc returns to the durable transcript without changing pagination or exports.
Alternate-screen resize consumes only the
latest dimensions and does not issue cursor-position queries, so terminal reflow
cannot move composer/footer rows into normal-screen scrollback.

The normal screen retains pre-launch shell output and committed conversation
history. Ready committed cells cross to that screen in bounded 16-row batches
with a 4-KiB accumulation budget during synchronized history handoffs. A single
logical row over 4 KiB may occupy one batch alone so source and code rows are
not split. Remaining ready work is scheduled for a later frame, and all
remaining rows are appended in order on exit.
If a handoff follows a normal-screen resize, the existing crossterm input owner
performs the bounded cursor reconciliation before committed rows are written.
The old transient footprint is cleared before new history is appended, and the
normal cursor is anchored at the committed-history boundary before entering the
alternate screen. No transient frame is repainted there, and no resize or replay
path emits `CSI 3 J`. Multiline drafts remain in the `BottomPane` throughout
screen transitions.

The agent navigator and typed run transcript are the active inspection surfaces.
The disconnected task-detail overlay and its TaskCell refresh hooks are retired;
local runtime snapshots update navigator status, while typed live events update
run conversations. An unused standalone plan spinner is also retired; active
terminal progress indicators keep their existing owners.

When a live gap races a Server Run-tree read, the navigator can recover run
lineage and the durable transcript route while the tree remains stale. Later
live observations retain their status and attention reason. Staleness clears
cached server actions. A confirmed read restores actions for the runs it
includes. Local controls and pending requests keep their existing authority.

## MOI-managed local client updates

MOI-managed client distributions opt into `moi-client-update-v1` with an
executable-relative `installation.json` marker. Standalone Astra and
image-managed Edge deployments do not opt in. `astra update` delegates to the
paired moi-cli in the same immutable release directory; distribution metadata,
downloads, installation, and recovery have one owner in MOI, not a second Rust
updater. The command runs before application configuration or authentication.

CLI and local Edge retain a shared `runtime.lock` file lock for the process
lifetime. The updater needs an exclusive lock, never kills clients, and cannot
switch while a consumer is admitted. Under the lock, clients reject an
unfinished installation transaction or an executable no longer selected by
`current`. Protocol/version probes are offline; update checks never read UC,
Memoria, Genesis, or provider credentials. TUI startup shows cached notices
below the composer/status strip and launches a bounded anonymous metadata check.
Its completion refreshes the notice in the same TUI session, including while a
turn is running. Notices remain visible in the compact chat surface until the
user exits (modal views keep their existing layout); narrow terminals wrap the
text. They never enter conversation history. Installable releases say
`Update available (<bundle>) · Exit Astra, then run astra update to upgrade.`
The paired moi-cli owns check throttling; this is a startup check, not periodic
polling or automatic installation. Machine/helper commands remain quiet.
Hosted Runner updates remain image deployment operations.

Cached notices distinguish an installable update from
`CLI_UPDATE_COMPATIBILITY_CHANGE`: the latter advertises a new release that
requires a separate installation prefix and Skill search root, preserving the
existing installation and login data. It is not eligible for in-place update.
Notice renderers only display validated bundle identifiers and known reason
messages. Explicit update/check delegates bounded check-lock waiting to MOI;
runtime occupancy continues to fail immediately. Missing derived Skill copies
and same-prefix reinstall recovery are owned by MOI under its exclusive lock,
not by Rust startup or authentication code.

## UI projection rules

- UI displays durable projection, not private local cache as truth.
- Task board is derived from task state.
- Sync state is derived from outbox/ack/degraded facts.
- Provider state is derived from provider decisions and health.
- Cancel/delete/archive must round-trip through durable state.

CLI skill discovery uses the current unified catalog. Skill execution outcomes
and quality ranking remain Server-owned; CLI turns do not load a separate
quality tracker or mirror discovery into session state. Existing workspace
skill history remains an informational field for self-inspection and is retained
when recovery and subsequent turn commits update other workspace facts.
