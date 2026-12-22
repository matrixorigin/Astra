# Astra TUI Architecture Guide

## Visual Layout

The session has two terminal-owned regions. The normal screen preserves shell
output and committed conversation history; the alternate screen contains every
transient frame, including compact chat and primary workspaces.

```text
Normal screen                         Alternate screen (session-owned)
┌──────────────────────────────┐      ┌──────────────────────────────┐
│ pre-launch shell output      │      │ active reply / running tool  │
│ committed HistoryCells       │      │ status / context rail        │
│ written at history handoffs  │      │ composer + draft             │
└──────────────────────────────┘      │ model / mode / workspace     │
                                      └──────────────────────────────┘
```

The alternate screen covers the normal screen while the session is active.
Compact chat gives live output its natural height first, then uses leftover rows
for a bounded tail of committed HistoryCells above the composer. Prepared
assistant layouts are read without synchronous full-message layout or replacing
the final scrollback cache; unprepared cells use a separate bounded live-layout
preview. User messages retain a rolling tail of wrapped rows. Other committed
previews share a bounded cache keyed by cell identity, width and theme. Tabs
in fenced rows expand at eight-column stops even on short lines. Physical wrapping happens before tail clipping, and redundant trailing
separators are removed so short viewports retain the latest nonempty result. An
omission notice marks hidden earlier rows. Ctrl+O opens the searchable transcript.
In attached sessions, L opens a separate snapshot of local history, including
slash-command receipts and inline errors. A single worker per chat widget handles
both initial layout and width changes. Pending resizes keep the latest width.
Esc closes the result channel and returns to the durable transcript. A dismissed
worker stops between cells and wakes the current view when it releases the slot.
Committed cells cross to the normal screen only at bounded history handoffs
and shutdown. Transient composer/footer rows never participate in normal-screen
reflow.

## Core model

The compact chat canvas is a **HistoryCell** projection, but it is not the
authoritative history for every workbench surface. The TUI has two explicit
read paths:

- `ChatWidget` owns the local live conversation projection and committed-cell
  queue. `TerminalGuard` owns when those cells cross to the normal screen.
- Root and delegated transcript workspaces read the canonical ordered run
  transcript. While a root page is catching up, the current local cell is
  shown as a labelled local suffix; it is never merged into durable history by
  matching text.

- **Committed cells** live in `history` and are immutable. They flush to the
  normal screen exactly once (via `drain_new_committed`) at bounded history
  handoffs and shutdown, and persist to
  `~/.astra/transcripts/<session_id>.jsonl` via `HistoryCell::to_persist`.
- **One live cell** at a time lives in `ChatWidget.active_cell`. It's
  rendered above the composer every frame by `display_lines(width)` — no
  cache, so terminal resize / theme changes are handled for free.
- **Events** arrive as `AppEvent` (translated from the on-the-wire
  `TuiAppEvent` by `chat_widget::bridge::translate`). `ChatWidget::handle_event`
  is a single `match` that mutates `history` / `active_cell`.
- **Draw notifications** are coalesced presentation wakes, not a second event
  log. The scheduler keeps at most one pending wake and the next draw reads
  the reducer's newest state. Runtime and input events use their own durable
  or backpressured paths, so reducing redraw notifications cannot discard
  business facts. A delayed scheduler anchors its frame limit to the last
  successfully delivered wake instead of an obsolete timer deadline.
- **Agent runs** use the same transcript item browser as the root run. The
  run navigator only selects a conversation; it never substitutes a task
  summary for that run's working record.

### Screen regions

| Name | Description | Location |
|------|-------------|----------|
| **Normal screen** | Pre-launch shell output and committed HistoryCells, written only at history handoffs and shutdown. | Native terminal scrollback, preserved without `CSI 3 J` |
| **Alternate viewport** | Session-owned region managed by ratatui. Compact chat is bottom-aligned; primary workspaces use the full screen. | Alternate screen |
| **Active-cell area** | Live `HistoryCell` (streaming assistant, running tool, reasoning), with a slim semantic gutter. | Top of the compact viewport |
| **Turn indicator** | Stable turn label, whole-turn elapsed time, reported run token usage and optional current activity. Independent of the active-cell area. | Above the bottom pane while a turn is active |
| **Bottom Pane** | Context rail + composer + status, or an overlay view (HelpView, TranscriptView, …). | Bottom of the alternate viewport |

### Bottom-pane components

| Name | Description | When visible |
|------|-------------|--------------|
| **Context rail** | Request input occupancy and absolute budget. | Above the composer once usage is known |
| **Composer** | A rounded frame surrounds the prompt and aligned continuation lines. On short terminals it yields space to input, approvals and live output. | While editing a message or command |
| **Status** | Model, thinking effort and permission mode on the left. Workspace path and Git branch on the right. A requested change is labelled as pending until acknowledged. | Below the composer, including when idle. On narrow terminals the active permission mode takes priority. |
| **Slash Popup** | Full list of TUI-native commands under the composer; featured commands sort first, and typing filters the list. | Composer text starts with `/` |
| **Skill Popup** | Skill mention list, triggered by `$` | Composer text starts with `$` |
| **Workspace / Overlay Panel** | A primary workspace (root/agent transcript or task board) replaces compact chat; forms and pickers remain bounded overlays. | When a view is pushed onto `view_stack` |
| **Approval Cell** | `⏸ bash wants to run …` with focused button, rendered above composer. | When an approval is pending. Now a `HistoryCell` (not scrollback-committed; `to_persist` is `None`). |

The indicator uses the existing turn start instant across model and tool
activity; stopping does not reset it. Completed provider requests update
the reported run input and output subtotals from runtime feedback. The
context rail shows request occupancy. On short terminals the composer and
approval take priority, followed by the turn indicator and the latest live
output. Optional task and agent details use remaining space.

One Tip shares the empty input row when it fits. Tips rotate every 24 seconds
using the existing draw tick and switch between idle and active-run shortcuts.
Typing, approval and queued messages take precedence. The idle composer has
no permanent keyboard legend. A draft during an active turn can show the
guide and queue keys. The slash menu shows usage for the selection. Tab fills
a path, and Enter keeps a missing required argument editable. A parent followed by a space
keeps its own Enter action until a child is chosen. One action hint inside
the menu shows the current key and its result. The status line remains below
the menu.

Compact chat and primary workspaces share the session-owned alternate screen.
The normal screen keeps pre-launch shell output and committed conversation
scrollback. Ready committed cells use a synchronized normal-screen handoff;
remaining rows are appended in order on exit. No path purges native scrollback.
The layout worker retains a compact suffix for overwide code in settled replies.
At most 48 physical rows plus one omission sentinel are needed. Redrawing the
preview never copies the original long code line. Native scrollback keeps it intact.
The composer is redrawn from its `BottomPane` draft when a workspace closes.
Alternate-screen resize needs dimensions only and never queries the cursor. If
a committed-history handoff follows a normal-screen resize, the existing input
owner reconciles that screen before any rows are written; transient frames stay
on the alternate screen throughout. Glyph profiles provide ASCII fallbacks,
and font selection remains under the terminal's control.
The first visible assistant text uses the start time of its physical model
item. The runtime assigns that clock when it opens an attempt before dispatch.
Live text events, durable transcript payloads and local journals carry the
same model item identity.
Inside a delegated conversation the activity line reads that exact run's
existing status and elapsed evidence, instead of attributing the global agent
summary to the selected child. Unknown and stale status remain qualified;
completed durations do not continue ticking. Pending tabs retain their place
when a run identity arrives, and paging uses the actual area left after
workspace chrome and approval notices.

The `You` and `Astra` headings show local clock times when available.
A streamed reply keeps its model item time when it settles or is replayed.
Older items use the available receipt or record timestamp. In compact chat,
reasoning arriving during an answer with the same explicit model item ID
leaves that answer live. Late reasoning accumulates across alternating text and reasoning deltas.
When the answer closes, meaningful reasoning settles in one expandable Thought
row above it. This row omits elapsed time because the interval also includes
answer generation. Reopening the session also omits whitespace-only reasoning.
Missing or different IDs keep their separate streaming cells.

Tool result previews preserve output whitespace and expand tabs only for
display; the transcript's full text export keeps the original logical lines.
Long previews are bounded by bytes and physical rows, and their remaining
content is available in the transcript. User messages in that workspace wrap
with a hanging indent instead of hiding their overflow.

### Overlay panels (BottomPaneView implementations)

| Name | Trigger | Description |
|------|---------|-------------|
| **ListSelectionView** | `/model` picker, `/stats` selector | Numbered list with `›` selection |
| **HelpView** | `/help` | Featured commands and the full catalog grouped by task |
| **InfoView** | `/stats` detail, `/info`, `/instructions show` | Scrollable key-value display |
| **RootTranscriptView** | `Ctrl+O`, root row in `Ctrl+G` | Canonical root conversation with pagination and labelled local live suffix |
| **AgentTranscriptView** | `Ctrl+G` → selected run | The same browser for a child/grandchild run, with typed live suffix and pagination |
| **SessionPickerView** | `/resume` (no args) | Two-pane recent sessions picker |
| **LoginView / RegisterView** | `/login`, `/register` | Password forms only after shared server discovery; UC/Memoria use asynchronous browser login without leaving the workbench |

### Cell types

All cells live in `history_cell/` and implement the `HistoryCell` trait
(`display_lines` / `as_any*` / `to_persist` / `finalize` / `is_live`).

| Cell | File | Role |
|------|------|------|
| **UserCell** | `user.rs` | `›` accent-bold prefix + user message text |
| **AssistantCell** | `assistant.rs` | Streaming markdown; settled prose and code share a plain two-space gutter without a glyph; code-block rows retain logical line boundaries and source indentation without width-generated hard breaks; blinking cursor while live |
| **ReasoningCell** | `reasoning.rs` | `💭 Thinking` header + compact body; committed on `ReasoningDone` or first answer delta |
| **ToolCell** | `tool.rs` | `• Ran tool (Nms)` header + `│` args + `└` output; diff-aware coloring |
| **SystemCell** | `system.rs` | info / warning / error; error text is humanized (strips `<tool_use_error>` wrappers) |
| **TurnSummaryCell** | `turn_summary.rs` | `─ ⏱ N.Ns │ ⚡ …in ↓…out │ 🛠 N │ Σ N · $C ─` end-of-turn band |
| **ApprovalCell** | `approval.rs` | Inline approval prompt with focused button; not persisted |

## Data flow: streaming token → scrollback

```
SSE Stream
    │
    ▼ (stream_bridge.rs)
TuiAppEvent::Token(text)
    │
    ▼ (mod.rs outer select! → chat_widget::translate)
AppEvent::AnswerDelta(text)
    │
    ▼ ChatWidget::handle_event
on_answer_delta(&text)
    │   ├── active_cell is None or Reasoning?
    │   │       └── commit prior cell, start new AssistantCell (live)
    │   └── push_delta into active AssistantCell.source
    │
    ▼ (next frame)
do_draw reads active_cell.display_lines(width)
    │   — re-renders markdown from source each frame (no cache)
    │   — blinking ▎ cursor appended while live
    │
    ▼ (turn end: TurnComplete event)
ChatWidget::handle_event(AppEvent::TurnComplete(stats))
    │   ├── commit_active() → finalize + persist + move to history
    │   └── commit_cell(TurnSummaryCell { stats })
    │
    ▼ (outer loop)
flush_chat_widget(guard, &mut chat_widget, width)
    │   — drain_new_committed() returns new cells since last flush
    │   — each cell's display_lines pushed to scrollback with a trailing blank
```

## Data flow: slash command

```
User types "/mo" + Tab
    │
    ▼ Composer auto-completes to "/model "
    ▼ Slash Popup filters to matching commands
    ▼ User presses Enter
    │
    ▼
BottomPaneAction::SubmitInput("/model")
    │
    ▼ (mod.rs)
slash_dispatch::dispatch("/model", ctx)
    │
    ├── TUI-native? ──► Handle inline (push view, emit SystemCell::info, …)
    │       /model → ListSelectionView
    │       /help  → HelpView
    │       /stats → menu → sub-view
    │       /copy  → clipboard
    │       /exit  → exit
    │
    └── unavailable in TUI ──► show a structured local explanation
            │  (unavailable commands are excluded from discovery; the TUI
            │   never drops into a second line-mode UI to complete one)
            ▼
        Typed session/model/config completions apply their shared transaction,
        then the compact projection is rebound or replayed only when the
        canonical session identity genuinely changes.
```

The bare `/` popup always lists every TUI-native root command. Featured
commands sort first, but the primary marker never filters the list. `/help`
opens a Featured tab plus task-group tabs whose combined contents are the full
TUI catalog. Commands without native workbench actions stay out of both
discovery surfaces and show an unavailable message if typed. Non-interactive
CLI commands use `command_router`; there is no console slash frontend.

Catalog lookup and request Offering identity are owned by `session_runtime`.
Cost presentation uses `session_stats_scan`; MCP command parsing and completions
live in `slash_dispatch`. Typed workbench inspection lives in `inspection`,
separate from panel rendering. Clipboard process handling is shared through
`cli::clipboard`. CLI workspace review/search use `cli::workspace_inspection`,
not an interactive fallback dispatcher.

## Resume flow (startup or `/resume`)

1. Startup or the native TUI picker calls `restore_session_into_state` → `apply_restored_session`
   repopulates `state.history` / `state.session_id` / `state.runtime_continuity`
   / `state.csl_manager` from the session's CSL or journal on disk.
2. In the TUI, when `state.session_id` changes, `replay_session_into_widget`
   creates a fresh `ChatWidget` seeded from
   `~/.astra/transcripts/<sid>.jsonl` via `chat_widget::load_resume`.
3. The widget's committed cells are painted to scrollback exactly once
   with a `Resumed session <short-sid> — N cells restored` banner, then
   `mark_all_flushed()` advances the watermark so future ticks only
   surface new activity.

## Key files

| File | Role |
|------|------|
| `mod.rs` | Outer event loop, draw cycle, resume replay, turn orchestration |
| `chat_widget/mod.rs` | `ChatWidget` + `AppEvent` + `handle_event` router |
| `chat_widget/bridge.rs` | `TuiAppEvent → AppEvent` translator |
| `chat_widget/resume.rs` | Load JSONL → ChatWidget for resume |
| `chat_widget/turn_driver.rs` | E2E test harness (full turn → scrollback snapshot) |
| `history_cell/*.rs` | The 7 cell types + the `HistoryCell` trait |
| `turn_event.rs` | Discriminated-enum wire format for persistence |
| `transcript_jsonl.rs` | Append / load JSONL at `~/.astra/transcripts/<sid>.jsonl` |
| `status_indicator.rs` | Independent turn indicator, elapsed time, activity and qualified streamed-text estimate |
| `bottom_pane/` | Composer, popups, overlay views, approval queue |
| `slash_dispatch.rs` | TUI-native slash command handling and typed workbench actions |
| `terminal.rs` | `TerminalGuard` lifecycle, inline viewport, `with_restored` |
| `custom_terminal.rs` | Dual-buffer diff terminal (inline-viewport with scroll) |
| `wrapping.rs` | URL-aware span-preserving word wrap |
| `markdown_render.rs` | pulldown-cmark → ratatui Lines with syntect code highlighting |
| `insert_history.rs` | ANSI escape sequences for writing to terminal scrollback |

## Keyboard shortcuts

| Key | Context | Action |
|-----|---------|--------|
| `Enter` | Composer | Submit text / dispatch slash command |
| `Shift+Enter` | Composer | Insert newline (multi-line input) |
| `Ctrl+C` | Turn active | Cancel/interrupt turn |
| `Ctrl+B` | Foreground bash, or task navigation | Detach active bash to a background shell task; otherwise open the task panel. Agents already run asynchronously |
| `Ctrl+C` | Composer non-empty | Clear draft |
| `Ctrl+C` | Idle | Quit |
| `Ctrl+D` | Composer empty | Quit |
| `Ctrl+L` | Any | Force full redraw |
| `Ctrl+O` | Global, including active turns | Toggle the root conversation workspace; it remains live while the run streams |
| `Ctrl+G` | Compact chat or conversation workspace | Open active/uncertain runs and their ancestors; H toggles completed history; Enter/Right switches to the selected root or agent transcript, Left/Esc returns |
| `Ctrl+E` | Transcript / activity | Toggle all expandable reasoning and tool details; in composer it remains line-end |
| `Alt+E` | Composer | Open the external editor |
| `↑` / `↓`, `Tab` | Composer with a history match list | Select a fuzzy history match as you type, then insert the highlighted match for editing |
| `Ctrl+R` | Composer, including non-empty drafts | Inline readline-style history search: `(reverse-i-search)` stays in the input box; type to filter, repeat Ctrl+R for older matches, Enter inserts, Esc restores the draft |
| `Shift+Tab` | Composer or active turn | Cycle Ask → Edits → Read-only → Auto → Bypass → Ask; show `next: …` until the server acknowledges application before the next model round |
| `Ctrl+U` | Composer | Kill to start of line |
| `Esc` | Overlay/Popup | Close and return |
| `/` | Composer | Slash command popup |
| `$` | Composer | Skill mention popup |
| `Tab` | Slash popup | Autocomplete selected command |
| `↑/↓` | Popup/View | Navigate items |
| `←/→` | HelpView / Approval | Switch tab / focus button |
| `Ctrl+A/E` | Composer | Line start/end |
| `Ctrl+K/Y` | Composer | Kill line / yank |
| `Ctrl+W` | Composer | Delete backward word |
| `Ctrl+←/→` | Composer | Word jump |

## Design doc

The current product contract and phased implementation plan live in
`plans/astra-tui-agent-workbench-productization-2026-07-11.md`.

### Settled code in native scrollback

The Markdown renderer marks code rows, and the immutable cached rows retain that
classification through lazy history batching and the final terminal writer.
Every settled assistant row gets a plain two-space prefix, including fenced
code. Code rows retain their source line boundaries and source indentation, and
the terminal soft-wraps them without inserting hard line breaks. A terminal
selection includes the two gutter spaces on each code row. Final writes count
physical rows at the current terminal width. Sanitization and structured-link
trust remain independent of this layout hint. Zellij lets content flow before
reserving space for the input area, preserving multi-screen code across input
redraws and later replies. A full-height input area uses the same operation to
move output into native scrollback.

Astra adds no vertical-bar glyph or width-generated hard breaks to code rows;
the two-column prefix is plain text. Native clipboard selection still depends
on the terminal and multiplexer; tabs, Unicode width policy, and Markdown
newline normalization
are not a portable byte-for-byte clipboard contract. The live streaming gutter
is a separate presentation path and is unchanged here.
