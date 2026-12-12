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
- **Enter** runs an exact command, a unique registered prefix or a deliberate
  selection. If a required argument is missing, the command stays editable.
  **Esc** dismisses the menu and keeps the draft.
- Run `/help` for the Featured tab and the complete catalog arranged by task.
  Select an entry to insert it into the composer.
- Run `/help keys` for the current workbench keyboard shortcuts.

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
Ctrl+Q submits normally. Slash/shell controls keep their ordinary dispatcher
semantics, and a focused modal retains its keyboard input. Neither Enter nor
Ctrl+Q silently substitutes the first fuzzy match for a partially typed argument.

During a turn, /history and /agent use the same live views as Ctrl+O and Ctrl+G.
You can also open /tasks, /help, /config, /session and /info. The session and
information panels label their turn-start snapshot. Settings can be filtered,
edited and saved during a run. Saving applies the Tip preference immediately
and leaves the running turn's configuration intact. Changes to session defaults
are reconciled after settlement, subject to saved and invocation overrides.
Other commands that require exclusive session access
wait in the local queue. Browsing or changing the plan mode leaves running
tools in the foreground. Ctrl+B explicitly backgrounds work. Use /stop to
cancel the current run or /exit to close Astra after the run settles.

## Common

| Command | What it does |
| --- | --- |
| `/help` | Browse the full command catalog. |
| `/model` | Choose, inspect, or switch the active model. |
| `/copy` | Copy the latest assistant response. |
| `/exit` | Exit Astra. |

`/model` opens the picker with no arguments. Use `/model info` to inspect the
current model, `/model clear` to clear the selection, or `/model <name>` to
switch directly. `/model list` remains accepted as an alias for the picker,
but the bare command is the suggested form.

For an admitted effort-capable model, `/model <name>(thinking:low)` and
`/model <name>(thinking:high)` request a thinking depth; `/model <name>` keeps
the provider default. The picker only exposes options admitted by the model's
catalog capability and protocol. `effort_only` does not support Off. Custom
gateways may need an administrator-verified protocol declaration and a fresh
model check; see [model management](cli-commands.md#astra-admin).

The selected model name, Offering identity and catalog pricing form one session
selection. Switching or clearing it replaces that selection; unknown catalog
prices stay unknown, while explicit zero prices remain zero. `/model info <name>`
shows that model's catalog prices. `/cost` evaluates usage at the current model's
rates; it is not a historical invoice across model switches.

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
| `/rename <name>` | Save a local display name and update the interactive terminal title. |
| `/timeline` | Browse this session's turn-by-turn journal. |
| `/session` | View this session's overview and related actions. |

Session names are stored in local workspace metadata. Resume restores the saved
name, the session picker displays and filters by it, and `/clear` starts an
unnamed session. Terminal titles are emitted only to an interactive TTY;
redirected and machine-readable output does not receive title escape sequences.
An unnamed session preserves a pre-existing title. Once Astra sets a named
title, it clears that title when the session becomes unnamed or the TUI exits.

`/session analyze [id]` opens a concise session summary; `/session history [id]`
opens that transcript; and `/session export [id]` writes it as Markdown in the
current working directory without replacing an existing export. `/session list` remains accepted as an alias for
`/resume`. `/session fork` is not supported by the workbench.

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
| `/work` | Open the Work board or start durable work. |
| `/tasks` | Open the live background task panel. |
| `/agent` | Open the agent monitor for active and recent runs. |

`/work` opens the canonical durable Work board. Use `/work start <goal>` to track the
current conversation as durable Work. If this TUI has not sent a message yet,
the command creates and binds its durable Session automatically; no throwaway
message or `/resume` is required. `/work status` remains accepted as an alias
for the board. If you press Enter with a normal message while that first Work
action is still starting, the message is shown in the queue and sent after the
same Session is attached. A deliberate Session switch leaves the message in
the composer for review instead of sending it to the wrong conversation. `/tasks`
opens the live shell and local-agent task panel. Shift+Down/Ctrl+B detaches
foreground shell work; agents already run asynchronously. The panel reuses the
same session-bound registry and controls.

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
| `/skill` | Browse available skills and activate one. |
| `/mcp` | Explore connected MCP servers, tools, prompts, and resources. |

`/memory` lists saved memories. Other TUI actions are `/memory search <query>`,
`/memory show <full-id>`, `/memory forget <full-id> [--reason <text>]`,
and `/memory health`. `/memory stats` shows the same
per-type inventory as `/memory health`; counts include inactive and
superseded records. `/memory list` and `/memory ls` are aliases for the list.
Deletion is acknowledged only when the server confirms the exact request;
if its outcome is unknown, inspect the memory before trying again. Deleting a
memory removes that record, not conversation history; a later explicit memory write can create a similar fact.

Use `/memory list --type <type>` or `--limit <n>` to narrow the list.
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
| `/work` | `/work status` |
| `/memory` | `/memory list`, `/memory ls` |
| `/agent` | `/agent list` |
| `/config` | `/config edit` |
| `/mcp list` | `/mcp status` |
| `/skill` | `/skill browse` |
| `/resume` | `/session list` |

Workspace commands such as `astra grep` and `astra review`
use non-interactive CLI routes, not a console slash loop. Use `/` to see every
root command that the workbench can complete.
