# Web Agent runner

> Status: target design contract.
> Last updated: 2026-07-07.

The Web Agent runner is the Web surface over the shared agent backbone. It owns Web-specific session UX and streaming behavior, not separate agent semantics.

## Ownership

This document owns:

- Web session/run stream behavior;
- Web provider selection UX;
- Web-visible blocked/degraded states;
- browser disconnect/reconnect behavior;
- Web projection of tasks, sync, artifacts, and provider state.

It does not own:

- provider priority and admission, owned by [capability-system.md](capability-system.md);
- local runtime authority, owned by [edge-runtime-tool-boundary.md](edge-runtime-tool-boundary.md);
- lifecycle state machine, owned by [runtime-lifecycle.md](runtime-lifecycle.md);
- context/prompt semantics, owned by [context-and-prompt.md](context-and-prompt.md).

## Goals

- Preserve the same session/run/turn lifecycle as CLI and Edge.
- Preserve context, trace, introspect, reflect, checkpoint, resume, and audit semantics.
- Route tools through explicit capacity providers.
- Support Web-only operation through server-safe and request-scoped providers.
- Expand capability when Edge/CLI or cloud workspace providers are connected.

## Non-goals

- The server does not provide default bash, arbitrary file writes, git mutation, or host executor access.
- Web does not maintain a separate context pipeline from CLI.
- Web does not silently fall back to server tools when a user-bound Edge provider is offline unless policy allows fallback.
- Web UI state is not the source of truth for run/task/session state.

## Web-only operation

Without Edge, Web Agent still has:

- durable session/run/turn/task state;
- transcript and context continuity;
- trace and audit facts;
- checkpoint and resume;
- introspect and reflect;
- server-safe tools and request-scoped MCP;
- server-configured `web_fetch` when enabled;
- clear diagnostics for unavailable local capabilities.

It does not pretend to have local shell/file/git authority.

## Web with Edge or workspace provider

With a provider binding, Web can surface additional capacity:

- local workspace file tools;
- shell/git execution;
- local MCP;
- user-local browser/network context;
- cloud workspace runtime tools;
- local permission prompts through provider UX.

The UI should present this as provider capacity, not as a different agent mode.

## Stream behavior

The Web stream should carry:

- session/run identity;
- transcript deltas;
- tool call/result events;
- provider blocked/degraded events;
- task projection changes;
- artifact metadata;
- terminal outcome.

Malformed or out-of-order non-critical stream events should be isolated where possible. Critical identity or state corruption should fail closed with a structured error.

## Browser interaction and recovery

- Confirming an input method candidate preserves the draft in chat, Work
  creation and Work guidance. Choosing a starting point preserves tool choices
  and asks before replacing an edited draft. Moving a chat updates its URL in
  place so the transcript and unsent input stay mounted. Persisted chats patch
  the bound Session's project metadata before publishing the move. A move
  during Session creation waits for that binding.
- When the user stays on Home or a project, the destination chat sends the
  first message. If the user navigates away before creation returns, the
  submitting page asks the same stream endpoint to consume the stored pending
  turn. It stops observing at the root run ID and offers a link back to the
  chat. An interrupted response before that ID leaves the start unconfirmed.
  The browser does not resubmit automatically.
- Archive notifications update only archive metadata. A retained page checks
  for missed changes when shown again. An interrupted or failed check stays
  unconfirmed until a matching read or notification arrives. The composer
  keeps the draft and pauses submission during recovery. Users can retry a
  failed check immediately or return to the page to resume it. The stream
  continues to own the transcript and run binding. A run snapshot updates each
  independent field unless a newer archive, move, model or workspace change
  supersedes it. Model and environment changes save in click order per
  field. Each picker can change while the other is saving. A pending choice
  stays separate from the confirmed value. Reopening the same chat while a
  save is in flight applies only the acknowledged field to the matching user
  and Session. A failed save falls back to the last confirmed value.
  A pending Session insert supplies the binding for edits made during creation.
  The first turn sets `initial_model`. A saved picker choice takes precedence
  for `current_model`.
- A new turn carries the environment shown in the composer, including
  `workspace: null` for Web without file access. Omitting the field inherits
  the chat preference. Binding a turn checks the selected Edge and leaves
  the preference unchanged. Only an acknowledged save updates that preference.
  The Session keeps the selected access mode. Only an omitted access mode
  uses the default. Invalid modes are rejected. Clearing the environment
  overrides a cached Edge choice.
- Chat metadata PATCH requests share a 15-second deadline across authentication,
  lookup, validation and persistence. Cancellation prevents dispatch of a
  delayed write. A write already sent to the runtime may still take effect.
  The browser allows 20 seconds for the round trip.
- Queued input and Resume send the displayed `sessionId` and `runId` to
  the Web chat routes. Web checks the selected conversation and rejects a
  changed target without scanning the user's other sessions or runs.
  A failed or cancelled lookup stops the action before dispatch.
  For input, the existing run status read supplies the bound workspace and
  executor. A new picker choice cannot change them. Without a verified
  binding, plain guidance remains available and local file paths are rejected.
- The Agents tab opens an active child by default. Collapsing its card stops
  detail polling and keeps it closed across activity updates for that run.
  One detail request runs at a time while the page and the panel or transcript
  are visible. Switching between mobile and desktop layouts stops polling
  hidden cards. Changing the selected run cancels the previous projection
  and transcript read.
- Starting Work navigates only from the originating visit. If creation
  completes after navigation, the shared notification offers a link to open it.
- Work reads fork and deletion progress through a cancellable, authenticated
  GET for the exact Work, branch and operation. Browser authentication and
  the upstream read share a 15-second deadline. The browser allows 20 seconds
  for the round trip.
  Leaving cancels the read. A retained page keeps the pending fork's operation
  ID and original request. **Check progress** only reads that operation.
  If bounded checks still report it as pending, **Resume creation** reuses the
  exact request ID, branch revision and saved cursor so the Server can reclaim
  an expired executor lease. Web never replays the write automatically.
  An interrupted receipt, expired login, throttling or generic HTTP error
  leaves the same operation available to check. Only a matching missing-resource
  response releases the controls on a failed progress check. Web refreshes
  the approaches without claiming creation or cancellation succeeded.
  A confirmed outcome takes precedence over a late stop response. Only the
  originating visit navigates to a new approach. A pending deletion remains
  available for a manual check after a transient failure, even if its row
  leaves the current page. A fork or deletion conflict can occur after
  admission. Manual retries keep the original request ID and payload until
  the operation is resolved. Archive and restore retries survive unrelated
  Work edits. A newer branch revision invalidates earlier archive and restore
  requests and requires fresh confirmation for permanent deletion.
- The skill picker commits the page and its continuation together. Failed or
  cyclic pages leave the preceding results available for an explicit retry.
  Retrying a slash command lookup restores the caret at the end of the query.
- Chat and project lists use non-negative decimal offsets and positive decimal
  limits within the JavaScript safe integer range. Invalid values return HTTP
  400. The chat list announces load failures without moving focus or including
  the retry control in the alert. A continuation belongs to its query and
  sort order. A failed page can be retried without losing earlier results.
  Overlapping pages show one row per ID. Offset pagination does not guarantee
  a snapshot during concurrent writes. Star and unstar responses include the same `updatedAt` as the
  project list so a delayed response cannot replace a newer star selection.
- Leaving a project creation form does not cancel a submitted write. If the
  form stays mounted after success, it shows a link to the created project
  and clears the submitted draft without repeating the write.
- Refreshes keep local instruction edits separate from persisted project data.
  A failed refresh retains the last confirmed details. After an uncertain
  upload, refreshing the file list does not resend the file. If another
  project read supersedes that refresh, it takes responsibility for confirming
  the file list. A read during the upload cannot release the upload control.
- Archive cleanup checks the current session binding before each delete. If
  cleanup stops partway through, the Web store removes only confirmed deletes
  that still match their original bindings. Cleanup invalidates the lists even
  on partial failure. The open archived chat checks its own identity before
  leaving. Only a confirmed missing Web chat causes a redirect.
- Workspace search distinguishes unavailable results from an empty match.
  Missing events make exact peak concurrency unknown. Failed initial Insights
  reads wait for an explicit retry.

## Browser disconnect

Browser disconnect is not the same as run cancellation.

- If the user explicitly cancels, transition run state.
- If the network drops, preserve durable run state and allow reconnect.
- If backend dispatch is blocked, surface blocked provider state.
- If a stream cursor is malformed, do not corrupt active run projection.

Only a matching root `run_finished` with a supported explicit status establishes
the run outcome. Text reconciliation (`text_done` or `turn_complete`), `[DONE]`
and transport EOF do not prove completion. An observation interrupted while the
root is running preserves its partial answer, parser state, applied cursor and
active binding; the Web error envelope reports `stream_observation_interrupted`
without recording a run failure. POST recovery uses the existing bounded GET
attachment flow and never automatically resubmits a turn. Paused, waiting and
blocked observations retain their resumable state. Finite observation-only
replay does not settle the run or require a terminal receipt.
The selected binding keeps its retry budget across transport admissions;
changing the binding or leaving an attachable lifecycle retires that budget.
A confirmed resume retires the matching paused receipt before reconnect;
newer applied root facts take precedence over a delayed acknowledgement.
If the recovery read already shows a settled outcome for that Session and
root with no pending or active turn, Web displays the recorded answer and
stops reconnecting.
Upstream run-observation failures do not become missing-Web-chat errors.

## Web-visible diagnostics

A Web user should see:

- provider offline/reconnect required;
- capability blocked by policy;
- tool unavailable because no provider binding exists;
- fallback selected;
- sync degraded/action needed;
- whether the run can continue, retry, or needs user action.
