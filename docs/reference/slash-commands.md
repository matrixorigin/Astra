# TUI Slash Commands Reference

This is the complete catalog of the slash-command roots with a native TUI
interaction. The canonical metadata lives in
[`command_registry.rs`](../../crates/astra-cli/src/cli/command_registry.rs).

## Discover commands

- Type `/` to open the complete TUI command list. Featured actions sort first;
  every other native command remains in the list and is reachable by scrolling
  or typing a filter.
- Use **↑↓** to choose a command and **Tab** to insert it for editing. Type
  a space after a parent command to explore its actions. After `/session ` the
  menu lists actions without selecting one. **Enter** opens the overview.
  The first **↓** selects `analyze`. The menu shows what **Enter** or **Tab**
  will do with the current selection.
- **Enter** runs an exact command, the first listed match for a registered
  command prefix, or a deliberate selection. Fuzzy-only suggestions still
  require selection. If a required argument is missing, the command stays
  editable. **Esc** dismisses the menu and keeps the draft.
- Run `/help` for the Featured tab and the complete catalog arranged by task.
  Select an entry to insert it into the composer.
- Run `/help keys` for the current workbench keyboard shortcuts.

The menu marks **Commands** and **Actions** separately. An open command
panel shows its path at the upper left, current activity at the right and
relevant keys along the lower edge. The model, permission mode and workspace
stay below the panel. On small screens the selected item or editor gets
priority over the frame.

In searchable lists, type or paste to filter. **Ctrl+U** clears the filter.
**Enter** with no matches keeps the filter editable. Use **Home**, **End**,
**PgUp** and **PgDn** for long lists. **Esc** from a memory or Work detail
returns to the same page, filter and selection. Pasting into a panel leaves
the underlying message draft alone.

Commands without a native workbench action are omitted from TUI completion.
Typing one shows an unavailable message. There is no separate console slash
frontend; non-interactive commands use the [CLI routes](cli-commands.md).

## Input delivery

While a run is active, **Enter** submits conversational input as guidance when
the run still admits it; startup and settlement fallback rules may instead queue
it. **Ctrl+Q** explicitly queues conversational input for the next turn, so the
current run does not receive that message as guidance. You can still use Enter
to guide the current run after queueing a follow-up. **Shift+Enter** and
**Alt+Enter** insert a newline.

The next-turn queue runs in FIFO order through ordinary submission after the
existing lifecycle permits a safe handoff. Failed/interrupted turns, session
changes, or a draft being edited retain input for review instead of sending it
automatically. Queueing is local to this client process; it is not a durable
Server acknowledgement and does not survive closing the client. When idle,
Ctrl+Q submits normally. During a run, Ctrl+Q queues both `/plan` and
`/plan <goal>` for the next turn. Local slash and shell controls keep their
ordinary behavior, and a focused modal retains its keyboard input. Neither
Enter nor Ctrl+Q substitutes the first fuzzy match for a partially typed argument.

### While a task is running

Opening a panel leaves tools running in the foreground. You can close the
panel and return to the task. A delayed result cannot replace a new draft,
picker or approval.

| What you need | What to open |
| --- | --- |
| Watch progress | `/history` or **Ctrl+O**, `/agent` or **Ctrl+G**, `/tasks` and `/work status` show live activity. |
| Check the session | `/session`, `/session status`, `/session analyze`, `/timeline`, `/info`, `/inspect`, `/stats` and `/context`. Panels label turn-start data. Context shows available request usage while assembly details are pending. |
| Browse | `/help`, `/resume`, `/work`, `/memory`, `/skill`, `/mcp`, `/diff`, `/worktrees` and `/explain report`. Choosing another session queues the switch. |
| Review settings | `/model info`, `/instructions show`, `/allow rules` and `/allow trace`. Use `/config` to filter, edit and save defaults. |

The Tip preference takes effect immediately. The current run keeps its
configuration. After the turn, Astra applies defaults subject to saved and
invocation overrides. Commands that need exclusive session access, including
`/clear`, `/resume <id>` and `/reflect`, wait in the local queue.
`/session status details` reports delivery once the turn finishes.

Use **Ctrl+B** to background foreground work, `/stop` to cancel the current
run or `/exit` to close Astra after the run settles. The [settings](#settings)
section describes live permission and planning controls.

## Common

| Command | What it does |
| --- | --- |
| `/help` | Browse the full command catalog. |
| `/model` | Choose, inspect, or switch the active model. |
| `/copy` | Copy the latest assistant response. |
| `/exit` | Exit Astra. |

`/copy` uses the visible reply, which may still be streaming. If the model
has not started answering, it uses the last available reply. The command
copies the Markdown source, excluding hidden thoughts.

On macOS, Astra uses `pbcopy`. On Linux it tries `wl-copy` on Wayland and
`xclip` or `xsel` on X11. Over SSH or without a working desktop helper,
Astra sends an OSC 52 request to the terminal. Try pasting to confirm.
Your terminal must allow clipboard writes and a terminal multiplexer may
need passthrough enabled. For text over 100,000 bytes or a blocked request,
select fewer lines in the transcript or use `/session export`.

`/model` opens the picker with no arguments. Use `/model info` to inspect the
current model, `/model clear` to clear the selection, or `/model <name>` to
switch directly. `/model list` also opens the picker. Use `/model add` to
connect a personal model and `/model manage` to manage connections.

For an admitted effort-capable model, `/model <name>(thinking:low)` and
`/model <name>(thinking:high)` request a thinking depth; `/model <name>` keeps
the provider default. The picker only exposes options admitted by the model's
catalog capability and protocol. `effort_only` does not support Off. Custom
gateways may need an administrator-verified protocol declaration and a fresh
model check; see [model management](cli-commands.md#astra-admin).

The selected model name, Offering identity and catalog pricing form one session
selection. Switching or clearing it replaces that selection; unknown catalog
prices stay unknown, while explicit zero prices remain zero. `/model info <name>`
shows that model's catalog prices. `/stats cost` estimates session usage at
the current model's rates, including usage before a model switch.

Without an explicit model, Astra loads the server's configured default. Model
catalog requests allow up to 30 seconds per page. If that lookup fails, the turn
reports the lookup failure before model or tool execution; it does not report
that you forgot to select a model. After sign-in, a model lookup failure leaves
the completed login intact. Retry your message or use `/model` to choose a model
once the service is available. `missing_model_selection` is reserved for a
successful lookup with no usable default and no explicit selection.

A model-catalog HTTP 401 can enter the existing session refresh-and-retry path
when refresh credentials are available. HTTP 403 and provider authentication
failures do not trigger that session refresh. Inconsistent catalog pagination
or default-selection data is reported as `contract_violation`, not as a missing
model selection.
UC native credentials continue to rotate through their bearer provider before
dispatch; a rejected native token never falls back to legacy profile refresh.

## Sessions

| Command | What it does |
| --- | --- |
| `/clear` | Start a fresh conversation. |
| `/history` | Open the complete conversation transcript. |
| `/compact` | Compact the current session's context on the Server. This is an explicit operation; it does not send a chat message. |
| `/resume [session_id]` | Choose a recent session or resume a specific session. |
| `/rename <name>` | Set a local display name and update the interactive terminal title. |
| `/timeline` | Browse this session's turn-by-turn journal. |
| `/session` | View this session's overview and related actions. |

You can name a new session before its first message. Astra updates the terminal
title immediately and keeps the name through the first sign-in. The name is
saved when the first message or `/work start` creates the session.
Session names are stored in local workspace metadata. Resume restores the saved
name, the session picker displays and filters by it, and `/clear` starts an
unnamed session. Terminal titles are emitted only to an interactive TTY;
redirected and machine-readable output does not receive title escape sequences.
An unnamed session preserves a pre-existing title. Once Astra sets a named
title, it clears that title when the session becomes unnamed or the TUI exits.

`/session status` checks whether you can send a message. Use
`/session status details` to see the last turn's tool delivery details.
`/session save` saves the committed cloud continuation and shows the
`/resume <session-id>` command to use on another device.

`/session analyze [id]` opens a concise session summary. `/session history [id]`
opens its transcript, and `/session export [id]` writes it as Markdown in the
current working directory without replacing an existing export. `/session list`
also opens the `/resume` picker. The workbench does not support `/session fork`.

Starting a new session in a directory already used by another session is
allowed when the new session has no unresolved execution debt. Sessions keep
their own binding and history; they do not take over one another. Physical
workspace operations are serialized by the executor-owned lease, and a
temporarily unavailable lease returns a typed retryable result. Use `/resume`
only when you intend to continue the existing session.

`/compact` accepts no arguments and operates only on the idle session currently
bound to this TUI. It uses the selected model offering and attached Server
cursor, then reports the committed result (`applied` or `unchanged`) with the
estimated history token counts. If a turn is running, wait for it to finish.
During compaction, you can still use local commands such as `/help` and
`/exit`. A chat message for that session stays in the composer until you
send it again. If the response is lost or a gateway times out, Astra retries
the same action once. Use `/resume` to refresh the session if the outcome
remains unknown. Switching sessions keeps the old result out of the new chat.
Type `//compact` to send literal `/compact` text to the model.

## Workspace

| Command | What it does |
| --- | --- |
| `/diff [path…]` | Show tracked changes against HEAD. Put paths containing spaces in quotes. |
| `/diff staged` or `/diff unstaged` | Compare the index with HEAD or the working tree with the index. |
| `/diff stat` | Summarize files changed against HEAD. |
| `/diff show <revision> [path…]` | Inspect the patch from a commit, tag or branch. |

Git reads run locally in the background. Use a path to narrow a large patch.

## Work

| Command | What it does |
| --- | --- |
| `/worktrees` | Browse repository worktrees and their session counts. |
| `/stop` | Stop the active run. |
| `/plan [goal]` | Enter plan mode and request a plan. Use `/allow auto` or the permission picker to leave plan mode. |
| `/work` | Browse saved Work and choose an item to inspect or continue. |
| `/work start <goal>` | Track this conversation as durable Work. |
| `/work status` | Open the current conversation's plan and task board. |
| `/work continue <work-id> <message>` | Send a message to saved Work. |
| `/work execution` | View the current executor and available targets. Use the Web Work card to switch Edges. |
| `/work retry <request-id>` | Retry a pending Work request in this client. |
| `/tasks` | Open the live background task panel. |
| `/agent` | Open the agent monitor for active and recent runs. |

If this TUI has not sent a message yet, `/work start <goal>` creates and
attaches a durable session automatically. Messages submitted while that first
Work action starts appear in the queue and run once the same session is
attached. Switching sessions leaves the message in the composer for review.

`/tasks` and **Shift+Down** open the live shell and local-agent task panel.
Use **Ctrl+B** to move foreground shell work to the background. Agents
already run asynchronously.

Selecting an agent in `/agent` opens its conversation and work record, where
you can inspect, guide, pause, resume, or stop the run. `/agent list` remains
accepted as an alias for the monitor.

## Inspect

| Command | What it does |
| --- | --- |
| `/explain [on\|verbose\|off] [--format html\|markdown\|text]` | Show measured execution facts at the selected detail and choose the derived local report format. A bare `/explain` is the idempotent `on` form; format-only commands keep the current mode. |
| `/explain report` | Open the latest settled report in the TUI. Enter toggles evidence, and A drafts a follow-up for the selected run. |
| `/reflect` | Review session evidence with a read-only reflection. |
| `/inspect` | Inspect runtime evidence. Add `state`, `capability`, `context` or `harness` for one section. |
| `/stats` | Browse session, tool, cost, health, and learning stats. |
| `/context` | Inspect the context window. |
| `/info` | View version, session, model, permissions, and skill status. |

`/reflect [topic[/facet] [depth] [question]]` narrows the reflection; `/reflect
diff` compares evidence. `/stats` opens a selector, or you can open a focused
view with `/stats overview`, `/stats cost`, `/stats health`, `/stats history`, `/stats learn`, or
`/stats tools`. `/context dump [path]` writes a JSON snapshot to a file.

`/explain` changes presentation only; it never changes the recorded execution
facts. Chat keeps its ordinary progress display while work is running and
adds one execution tree after settlement. `on` shows a concise report, `verbose` adds context,
dependency, and coverage details, and `off` suppresses the projection for
subsequent execution while retaining durable evidence and already recorded
history. The local report defaults to HTML; Markdown and text remain explicit
derived representations. Invalid arguments leave both mode and format
unchanged.

After an explained turn, ask a normal follow-up in the same session, such as
“Which call took the longest, and which attempts failed?” The agent can read
the server's report on demand even after `/explain off`. To ask about an older
report, include the run ID at the top of its HTML export. Missing timings,
token usage, and failure reasons appear as gaps in the record.

## Tools

| Command | What it does |
| --- | --- |
| `/memory` | Browse and search saved memories. |
| `/skill` | Browse available skills and insert one into your draft. |
| `/mcp` | Explore connected MCP servers, tools, prompts, and resources. |

To turn conversational memory off or back on, open `/config`, filter for
`memory.enabled`, toggle **Use memory in conversations**, and save to **User**.
The change applies from the next turn. When enabled, Astra can reuse up to
five saved preference excerpts and three matching project excerpts across
requests. Short topic hints from the same pages help Astra find other
notes without loading their full text. Chat continues if the check is still running. For a repository
decision, give Astra the exact Git root name. Linked worktrees share project
hints. Separate clones in different directories have different hints, even
with the same name.
After moving a checkout, use `/memory` to find an older note.
Turning memory off keeps existing records and chat history. You can still
manage entries explicitly with `/memory`.

Use `/memory context` or choose **Last prompt** from the **Tab** menu to
see which saved excerpts reached the last request of the completed turn,
including session notes supplied to `/memory organize`. Rows marked **Topic**
show the start of a note. Select one to prepare a full read. The view distinguishes
reused notes, a checked window with no eligible notes, a check that was
skipped or still running, and a failed or partial check. Session notes checked
after compaction have their own status. Earlier memory tool results are
listed separately when they remain in the request. They may
refer to notes that have since changed or been deleted.

This local view makes no service or model request. Select a note and press
**Enter** to prepare `/memory show`. Submit it to check the current record
with your current permissions. “Memory details unavailable” means the trace
cannot confirm what was included. An empty preview cannot establish that
storage is empty.
Use `/memory search <topic>` to look further.

Use `/memory organize` after settling a lasting preference or project decision.
The current model compares recent conversation excerpts with saved notes
from this session. It can look up related notes, save a new decision, correct
an existing one or explain why nothing changed. It does not scan every past
chat or remove records. After a successful review the CLI shows how many
user messages and saved previews reached the model and flags a partial view.
Open `/memory context` to inspect those previews.
Looking up details and writing can take several
model requests. A busy chat queues the command behind the current task.

The command takes no arguments. Enable memory in `/config` and leave Plan
mode first. If the initial memory check fails, the command stops without
writing. If a later change is unconfirmed, check `/memory` or
`/memory search <topic>` before trying again. Earlier saves can still apply.

Interactive tool completions show confirmed saves, corrections and removals.
A pending or unconfirmed change can be checked with `/memory` before trying
again. A search count means the tool found matches. It does not establish
which memories influenced the answer. The completion line omits note contents.

Open `/memory` and press **Tab** to search all memories, organize this chat
or browse by type. If the list or search has no results, the actions open
automatically. Choose an action with **Enter**, review the command and
press **Enter** again to run it. Typing in the list filters the current page.
List and search results mark shortened previews with `…`. Press **Enter** for
the full memory, or run `astra memory show <full-id>` from the shell.
Press **Delete** to prepare its deletion command.
Review the ID and press **Enter** to submit, or **Esc** to cancel.

Other TUI actions are `/memory search [--type <type>] <query>`,
`/memory show <full-id>`, `/memory forget <full-id> [--reason <text>] [--if-session-id <session>]`,
and `/memory health`. `/memory stats` shows the same
per-type inventory as `/memory health`; counts include inactive and
superseded records. `/memory list` and `/memory ls` are aliases for the list.
Deletion is acknowledged only when the server confirms the exact request;
if its outcome is unknown, inspect the memory before trying again. Deleting a
memory removes that record, not conversation history; a later explicit memory write can create a similar fact.

Use `/memory list --type <type>` or `--limit <n>` to narrow the list.
Use `/memory list --cursor <cursor>` to continue from a previous page.
Closing a detail view returns to the same search or page.

`/skill` and `$` open quick insertion. `/skill list` opens a searchable catalog.
Use `/skill search <query>` to find skills, or `/skill info <name>` to inspect
one before inserting it. `/skill refresh` refreshes discovery and retries failed
sources. Already connected MCP servers reuse their cached skill resources.
Marketplace installation and publishing stay outside the workbench.

`/mcp` opens usage guidance. Its TUI discovery actions are `list`, `servers`,
`tools`, `inspect`, `prompts`, `resources`, `read`, `ping`, and `history`.
`/mcp status` remains accepted as an alias for `/mcp list`. The TUI MCP surface is
read-only; server configuration changes are not available here.

## Settings

| Command | What it does |
| --- | --- |
| `/config` | Edit runtime configuration. |
| `/allow` | Choose a permission mode and manage workspace trust. |
| `/instructions` | View, reload, or disable project instructions. |
| `/login` | Discover the connected server's login method: UC/Memoria browser sign-in or a self-hosted password form. |
| `/register` | Open the discovered provider's website for registration, or the self-hosted registration form. |

`/config edit` remains accepted as an alias for `/config`. `/allow` opens a mode
picker with no arguments. Its modes include `auto`, `bypass`, `read_only`,
`accept_edits`, `prompt`, and `deny`; additional actions show rules, manage
workspace trust, or inspect the permission trace. The picker asks for confirmation
before enabling `bypass`. `Shift+Tab` explicitly cycles
`Ask → Edits → Read-only → Auto → Bypass → Ask`; `Deny` remains an explicit
`/allow` choice. Shift+Tab also works while an inline approval is waiting;
Tab navigates approval entries, while open modal pickers retain their own navigation.
During execution the selected mode appears as `requested: …` until
the server applies it before the next model round. It does not wait for another
user message. Already executing tools retain their captured policy. The pending indicator clears after execution acknowledges the change. If the response
ends first, the selection becomes the next response's mode.

`/instructions` opens the project-instructions actions. The accepted forms are
`/instructions show`, `/instructions reload`, and `/instructions off`.

Bypass lets ordinary model-authored plans finish under the current permissions.
An explicit request for plan review still needs a decision. Running `/plan`
switches to read-only planning. The review panel shows the selected action,
and Enter confirms it. Waiting or pressing Esc never grants approval.

## Accepted aliases and availability

The command picker shows one entry per action. Accepted aliases remain
available when typed, so existing workflows continue to work without adding
redundant completion rows:

| Suggested form | Also accepted |
| --- | --- |
| `/model` | `/model list` |
| `/work` | `/work list` |
| `/memory` | `/memory list`, `/memory ls` |
| `/agent` | `/agent list` |
| `/config` | `/config edit` |
| `/mcp list` | `/mcp status` |
| `/skill` | `/skill browse` |
| `/resume` | `/session list` |

Workspace commands such as `astra grep` and `astra review`
use non-interactive CLI routes, not a console slash loop. Use `/` to see every
root command that the workbench can complete.
