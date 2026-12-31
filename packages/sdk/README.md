# @astra/sdk

TypeScript SDK for the Astra agent runtime: JWT auth, sessions, runs, **run list**, **multi-agent delegation**, **session lifecycle** (update / close / resume / cancel / activity), **reflect** and **decision-trace**, **events** (session timeline and causal chains), **edge connection status**, memory, **§5.5** edge callbacks, **SSE** (`POST /chat/stream`), and **WebSocket** (`/chat/ws`).

Supported paths match the currently registered Rust runtime routes and [`astra-thin-client`](../../crates/astra-thin-client/src/paths.rs) (no `/api` prefix by default). Use `pathPrefix` if your gateway mounts the API under a prefix (for example `/api` → `https://host/api/auth/login`). Work and Run APIs use the current Server-owned lifecycle. Retired task-lease, task-plan, and agent-job routes are unavailable and are not exposed by this SDK.

The final options argument to `getWorkBranchForkOperation` and
`getWorkBranchDeletionOperation` accepts an `AbortSignal` as `{ signal }`.
Aborting a read leaves the durable operation running. Check the same operation
ID again to learn its outcome.

**Distribution:** This package is versioned in the Astra monorepo and configured
as a public scoped npm package. Publishing remains an explicit release action;
no repository workflow publishes it automatically. The Web app consumes the
workspace copy via `file:../packages/sdk` (see `web/package.json`).

## Installation

Before the first npm release, use a local checkout. The package exports point
at `dist/`, so first install the SDK's own dependencies in `packages/sdk`;
`npm ci` also runs the `prepare` hook that builds `dist/`:

```bash
cd ../Astra/packages/sdk   # path to your Astra checkout
npm ci
```

Then, from the consuming project, install the prepared directory:

```bash
npm install file:../Astra/packages/sdk
```

Alternatively, after `npm ci`, run `npm pack` in `packages/sdk` and install the
generated `astra-sdk-<version>.tgz` from the consuming project.

After the package has been published to the npm registry, install it with:

```bash
npm install @astra/sdk
```

## Quick start

### REST client (direct to `astra-server`)

```typescript
import { AstraClient } from '@astra/sdk';

const client = new AstraClient({ baseUrl: 'http://localhost:17001' });

const auth = await client.login('alice', 'password');
// auth: access_token, refresh_token, token_type, expires_in

const session = await client.createSession();
// session.sessionId, createdAt, lastActive (normalized from server snake_case)

const run = await client.createRun({
  message: 'Hello',
  sessionId: session.sessionId,
});
```

`register(username, password, { email?, displayName? })` sends `email`; if omitted, a placeholder `{username}@users.local.astra` is used so the server’s required field is satisfied.

Custom HTTP headers are merged case-insensitively. The current access token
replaces a configured Authorization header for REST and SSE requests; explicit
per-request headers retain their override precedence. SSE POST requests preserve
a custom Content-Type regardless of its casing.

### Runs, delegation, and session observability

For HTTP chat streaming, `modelSelection: "auto"` opts into the Server's
configured model-routing policy. Explicit `{ offeringId: "..." }` selection
keeps its existing behavior. Auto requires a qualified Server-catalog pair;
provider model gateways and WebSocket chat continue to use explicit Offerings.
See [model routing](../../docs/design/model-routing.md#deterministic-auto-selection-stage-3).

```typescript
// List durable runs (GET /runs)
const firstPage = await client.listRuns({ limit: 20 });
const secondPage = firstPage.nextCursor
  ? await client.listRuns({ limit: 20, cursor: firstPage.nextCursor })
  : null;

// Sub-runs for a parent run (GET /chat/runs/{id}/delegations)
const { sub_run_ids } = await client.listDelegations(parentRunId);

// Delegate to multiple agents (POST /chat/runs/{id}/delegate) — body matches server DelegationRequest
const me = await client.getMe();
await client.delegateRun(parentRunId, {
  delegation_id: crypto.randomUUID(),
  parent_run_id: parentRunId,
  task: 'Review and summarize',
  pattern: { sequential: { agent_ids: ['agent-a', 'agent-b'], stop_on_success: false, timeout_sec: 0 } },
  user_id: me.user_id,
  depth: 0,
  context: {},
});

await client.pauseDelegations(parentRunId);
await client.resumeDelegations(parentRunId);

// Session ops + activity log
await client.updateSession(sessionId, { title: 'Renamed' });
await client.closeSession(sessionId);
const activity = await client.getSessionActivity(sessionId, { limit: 50 });

// Cancel execution without deleting history. A pending response is not success:
// keep showing "Stopping" and repeat this operation until executionSettled.
const cancellation = await client.cancelSession(sessionId);
if (!cancellation.executionSettled) {
  console.log('Stopping; execution is not yet confirmed idle', cancellation.runs);
}

// Reflect / tool-selection evidence (GET /chat/session/.../reflect | decision-trace)
const report = await client.getSessionReflect(sessionId, { focus: 'auto', last_n: 20, question: '' });

// Event pipeline (GET /events/session/... , GET /events?... , GET /events/causal-chain/...)
const timeline = await client.getSessionEvents(sessionId, { limit: 100 });
const filtered = await client.listEvents({ sessionId, eventType: 'tool_result', limit: 50 });
const chain = await client.getCausalChain(causalChainId);

// Connected edge agents (GET /edges/status)
const { edges } = await client.getEdgesStatus();
```

Delegation requires a configured **delegation engine** on the server; otherwise the API returns **503** — the SDK forwards errors as `AstraApiError`.

### Session artifacts

Pass the entire `next_cursor` to `listSessionArtifacts` and keep the same
`artifact_kind` filter for subsequent pages. The server uses both the original
timestamp and the artifact ID to break ties. Converting the timestamp to a
JavaScript `Date` loses precision. Stop when the cursor is null or absent.

```ts
const options = { limit: 50 };
let page = await client.listSessionArtifacts(sessionId, options);
while (true) {
  for (const artifact of page.artifacts ?? []) console.log(artifact.artifact_id);
  if (!page.next_cursor) break;
  page = await client.listSessionArtifacts(sessionId, { ...options, cursor: page.next_cursor });
}
```

### Streaming (SSE)

Calling `SSEClient.close()` or aborting its external signal interrupts a pending
stream read, HTTP error body read, or retry delay and settles `connect()` without
another fetch attempt. This includes error bodies returned by custom transports
that do not observe the fetch signal. Explicitly
calling `connect()` again can reopen a closed client if its external signal has
not been aborted.
Heartbeat timeouts abort the stalled fetch and use the same bounded retry
budget as transport failures. Each timeout emits one error whose `retryable`
flag reflects the remaining budget; user cancellation still interrupts backoff.

For failed HTTP responses the default stream client reports the server's
`error_code` and `request_id` when available. A nonblank `x-request-id` header
takes precedence over the body. An interrupted observation keeps
`code: "stream_observation_interrupted"` so callers can distinguish transport
status from the underlying cause. These diagnostics do not authorize retries.

Synchronous exceptions in `onStateChange`, `onRawLine`, `onEvent`, or `onDone`
do not interrupt delivery, change retry decisions, or prevent cleanup.
To stop the stream from a callback, call `close()` or abort its signal.

`streamChat` uses **`POST /chat/stream`** with a **JSON body** (the Web
dashboard's typed BFF integration lives in
`web/app/api/chats/[chatId]/stream/route.ts`).

```typescript
const stream = client.streamChat(
  { message: 'Explain quantum computing', sessionId: 'sess-1' },
  {
    onEvent(event) {
      if (event.type === 'text_delta') {
        process.stdout.write(event.content);
      }
    },
  },
);

// stream.close() to cancel
```

### WebSocket

The runtime exposes **`/chat/ws`** (not under `/api` unless you set `pathPrefix`).

```typescript
import { AstraWebSocket } from '@astra/sdk';

const ws = new AstraWebSocket({
  url: 'ws://localhost:17001/chat/ws',
  token: auth.access_token,
});

await ws.connect();
ws.on('text_delta', (event) => console.log(event.content));
ws.sendMessage('Build a REST API', { sessionId: 'sess-1' });
```

Concurrent calls to `connect()` share one connection attempt. It resolves after
authentication and any active run's reattachment, before success callbacks run.
`close()` rejects unfinished attempts, stops automatic reconnection, and closes
the local transport without cancelling the server run. State and event callbacks
may reconnect synchronously; callback exceptions are isolated from the transport.
Closing or reconnecting in a stream callback does not interrupt delivery of an
already accepted frame to other subscribed callbacks.

### Browser apps and the BFF pattern

Within one `AstraClient`, concurrent REST, live streams and buffered run-event requests share
one token refresh. A delayed 401 reuses the rotated token. Refresh responses
started before `setTokens`, successful login/registration, or logout cannot
restore the previous credentials or retry an old request under a new account.
`setTokens(accessToken)` clears any previous refresh token; pass both tokens
when replacing a credential pair. Pending login and logout operations cannot
overwrite a newer authentication decision.
This coordination is per client instance, not across separate BFF requests.

`onTokenRefresh` may be asynchronous and call the same client. Requests already
awaiting its rotation still wait for the callback, so the callback must not
await a request that has already joined that rotation. A delayed old-token 401
returns its original error while that notification is pending or has failed
without a recovery in progress, so it cannot use credentials whose persistence
is uncertain. Callback failure
preserves the rotated credentials in memory. Requests made during notification
can use the current token, but a 401 does not start another refresh until the
notification finishes. This prevents overlapping persistence callbacks from
storing a superseded refresh token. A delayed 401 joins a newer in-flight
rotation when no notification is active.
If credentials can be replaced while a callback writes to external storage,
that storage must use an atomic conditional write or another ordering mechanism
to prevent an older callback from overwriting newer credentials. Checking
`getTokens()` before an asynchronous write alone is not sufficient.
The Web runtime client persists a captured pair only if it still matches that
instance's current credentials after asynchronous cookie acquisition.

The Web runtime's raw HTTP requests share this SDK refresh owner. Its API URL
is origin-relative: a pathname suffix is not a gateway prefix. Standalone SDK
`baseUrl` and `pathPrefix` routing are unchanged. Web refresh or notification
failure returns the original 401, which its typed adapter converts to a runtime
error; initial transport errors still propagate.

`fetchResponse(path, init, { auth })` returns an unconsumed response, including
non-2xx responses, without inferring a JSON content type. Its default auth is
`"optional"`; `"none"` suppresses default authorization and automatic refresh.
Explicit request headers still override defaults and are not automatically
refreshed using the client's credentials. Raw mutation requests are not retried
unless `retryUnauthorized` is explicitly enabled for an endpoint that rejects
authentication before admitting the operation. Streams and one-shot bodies
are never replayed after acceptance. `getTokens()` returns a
detached snapshot of current credentials, not the initial configuration.
Bodies must remain replayable for the single automatic retry.

Buffered `getRunEvents` uses the same authenticated request and structured
`AstraApiError` decoding as REST, including error codes and action hints.
It reads the durable event range captured by the server. Pass `{ follow: true }`
to wait for the live attachment to close. Use `getRunEventReplay` for the
server-confirmed next index, including positions without visible events. The
reader times out after 60 seconds without bytes from the server.

React's `useAstraRun` observes status and durable Run history. Its `error`
preserves the SSE error frame or the underlying request error. Pause
reconciliation ends when the server observes that the Explain Run resumed.
For interactive observation, connect an `AstraWebSocket` and use `attachRun` with its event
handlers. An approval owned by a child Run can appear on the live attachment
without appearing in the parent Run's replay.

Do not expose long-lived **refresh tokens** in browser-accessible JavaScript.
The dashboard (`web/`) keeps tokens in **httpOnly cookies** and routes browser
requests through explicit **Next.js Route Handlers** such as `/api/chats`,
`/api/models`, `/api/skills`, and `/api/chats/{id}/stream`. Those BFF handlers
construct an authenticated `AstraClient` server-side and call the runtime with
typed SDK methods. Avoid adding a generic browser-visible runtime proxy; add a
small typed BFF route instead when a new browser surface needs runtime access.

### Gateway prefix

```typescript
const client = new AstraClient({
  baseUrl: 'https://api.example.com',
  pathPrefix: '/v1',
});
// e.g. login → https://api.example.com/v1/auth/login
```

### React hooks

```tsx
import { useAstraChat } from '@astra/sdk/react';
import { AstraClient } from '@astra/sdk';

const client = new AstraClient({
  baseUrl: 'http://localhost:17001',
  accessToken: token,
});

function Chat() {
  const {
    messages,
    sendMessage,
    isStreaming,
    plan,
    tasks,
    agents,
    toolCalls,
    usage,
  } = useAstraChat({
    client,
    agentId: 'optional-agent',
    model: 'optional-model',
    executionBudget: { initialTurns: 4, hardTurnLimit: 24 },
    capabilities: ['multi_agent', 'reflect'],
    allowTools: ['github'],
    explain: true,
  });

  return (
    <div>
      {messages.map((m) => (
        <div key={m.id}>{m.content}</div>
      ))}
      <aside>
        {tasks.map((task) => (
          <div key={task.id}>{task.title}: {task.status}</div>
        ))}
        {agents.map((agent) => (
          <div key={agent.agentId}>{agent.description}: {agent.status}</div>
        ))}
        {toolCalls.map((tool) => (
          <div key={tool.callId}>{tool.tool}: {tool.status}</div>
        ))}
      </aside>
      <button type="button" onClick={() => sendMessage('Hello!')}>
        Send
      </button>
    </div>
  );
}
```

`useAstraChat` accumulates observed usage across turns. For runtime accounting
frames, `promptTokens` counts fresh input and `totalTokens` includes fresh input,
cache reads, cache creation and output. A reported run total replaces that
turn's increments. Partial reports contribute only their reported counts.
An unavailable report leaves the current counters unchanged. These counters
are observed subtotals and do not establish full billing coverage. Older
prompt/completion frames retain their original sum.

When the live stream supplies progress text, `useAstraChat` appends it to the
current assistant message's optional `thinking.content`. A completion event
sets `thinking.done` to `true`. A completion marker alone leaves `thinking`
absent. The assistant's answer stays in `content`.

`useAstraChat` projects task-board snapshots and agent lifecycle events into
stable `tasks` and `agents` arrays while retaining raw `agentEvents` for custom
audit or visualization needs. Integration boundaries such as
`agentBinding`, `runtimeProfile`, `executionBudget`, `capabilities`, `explain`,
`context`, `allowSkills`, `allowTools`, `workspaceBinding`, and
`executorBinding` are passed through the same typed chat request rather than
being flattened into prompt text. `workspaceBinding` uses the canonical request
shape (`kind` plus optional `display_name`, `root`, `source`, and `authority`);
the workspace object observed in runtime events is a separate response shape.

`cancelRun(runId)` returns the acknowledged Run's `runId`, `status`,
`executionSettled` and optional `contextNotSaved`. A successful command with an
invalid or missing receipt returns `null`; it must not be treated as a rejected
cancellation. An unsettled acknowledgement does not confirm Context saving.
The matching `run_finished.context_not_saved` field is `true` for lost Context,
`false` for saved/unchanged Context, and absent when unconfirmed. The chat hook
exposes this as `ChatMessage.contextNotSaved` (`null` means unconfirmed), and
`contextSaveWarning` provides the shared display text without changing the
assistant's content. Cold conversation items carry the same receipt projection;
a `cancellation` item represents a stopped Run without a visible assistant.

## §5.5 Edge protocol (from TypeScript)

When a **local edge** runs tools, use the same routes as `astra-thin-client`:

| Method | Client API | Route |
|--------|------------|--------|
| Tool result | `postToolResult(body, { edgeExecutorId })` | `POST /tools/result` + `X-Astra-Edge-Id` |
| Approval | `postApprovalRespond(body)` | `POST /approval/respond` |
| Register edge | `registerEdge(body, { edgeTransportId })` | `POST /agents/edge` |
| Heartbeat | `postEdgeHeartbeat(body, { edgeTransportId })` | `POST /agents/edge/heartbeat` |

Constants and path helpers are exported from `@astra/sdk` (for example `PATH_CHAT_STREAM`, `joinApiPath`, `ASTRA_EDGE_ID_HEADER`).

## API reference (high level)

### `AstraClient`

| Method | Description |
|--------|-------------|
| `register(username, password, options?)` | Register; optional `email`, `displayName` |
| `login` / `logout` / `getMe` | Auth (`logout` posts `refresh_token`) |
| `createSession` / `getSession` / `deleteSession` | Sessions |
| `listSessions()` | Follows all session pages in server order. A failed page or invalid continuation rejects the call. Concurrent activity can change the order between requests. |
| `listRuntimeSessions(params?)` | Reads one page with raw metadata and `next_cursor`. Pass it as `params.cursor` to resume. |
| `updateSession` / `closeSession` / `resumeSession` / `cancelSession` | `PUT` / `POST` under `/sessions/{id}` |
| `listSessionArtifacts` | Reads one page with an optional `artifact_kind` filter and a [continuation cursor](#session-artifacts). |
| `getSessionActivity` | `GET /sessions/{id}/activity` |
| `getSessionAudit` | `GET …/audit/summary` → `SessionAuditSummary` |
| `getSessionReflect` / `getSessionDecisionTrace` | `GET /chat/session/{id}/reflect` · `…/decision-trace` (optional query: `focus`, `last_n`, `question`) |
| `createRun` | `POST /chat` (non-streaming run) |
| `listRuns` | `GET /runs?limit&after_updated_at&after_run_id` → `RunListResponse` (`runs` normalized to `RunStatus[]`, seek cursor preferred) |
| `getRunStatus` / `cancelRun` / `pauseRun` / `resumeRun` | `GET`/`DELETE`/`POST` under `/chat/runs/{id}` |
| `getRunEvents` | `GET /chat/runs/{id}/stream` (buffered replay from an inclusive index) |
| `delegateRun` / `listDelegations` / `pauseDelegations` / `resumeDelegations` | Multi-agent: `POST …/delegate`, `GET …/delegations`, `POST …/delegations/pause` · `resume` |
| `streamChat` | `POST /chat/stream` (SSE) |
| `getSessionEvents` / `listEvents` / `getCausalChain` | `GET /events/session/{id}`, `GET /events?…`, `GET /events/causal-chain/{id}` |
| `getEdgesStatus` | `GET /edges/status` |
| `memoryStore` / `memorySearch` / … | `/memory/*` |
| `listSkills` | `GET /skills` (maps `skills[]` to `SkillInfo[]`) |
| §5.5 | `postToolResult`, `postApprovalRespond`, `registerEdge`, `postEdgeHeartbeat` |

`memoryStore(entry)` resolves to `{ id }` for a completed write. It accepts
the runtime's `memory_id` and the legacy `id`. A pending response (including
HTTP 202) or an invalid success receipt raises `AstraApiError` with code
`memory_store_unconfirmed` and `retryable: false`. Check the stored state
before retrying, since the write may already have taken effect.

If a hosted memory request raises `AstraApiError` with `status === 403` and
`code === 'memory_access_disabled'`, confirm you're signed in to the intended account.
Ask the server operator to check the account connection and the deployment's
built-in memory configuration. See [memory access troubleshooting](https://github.com/matrixorigin/Astra/blob/main/docs/reference/cli-commands.md#memory-commands).

### `AstraWebSocket`

| Method | Description |
|--------|-------------|
| `connect()` / `close()` | Lifecycle |
| `on` / `off` | Event subscription |
| `sendMessage` | Chat message (`session_id` in payload when given) |
| `attachRun(runId, lastIndex?)` | Observe an existing Run and its live interactions |
| `cancelRun(runId?)` / `pauseRun(runId?)` / `resumeRun(runId?)` | Target the supplied Run or default to the attached Run. A connected socket throws if neither supplies a nonblank ID. |
| `approveToolCall` | Tool approval |

### Utilities

Both live streams and `parseSseDataEvents` accept LF, CRLF, and CR line endings.
Live parsing preserves events across split line endings and UTF-8 byte chunks;
multiple `data:` lines are joined with a newline. The SDK retains its tolerance
for a final JSON event without a trailing blank line.
The shared parser removes exactly one leading BOM for direct text, buffered
HTTP, and live streams. Raw-line callbacks include blank event separators.
Terminal events parsed during the final flush also suppress trailing socket
errors and reconnect attempts.

| Export | Description |
|--------|-------------|
| `normalizeRunWaitingFor(status, value)` | Trim a wire reason and remove its optional `waiting:` prefix. Empty reasons become `user_resume` for paused runs and `undefined` otherwise. Used by `getRunStatus` and `listRuns`. |
| `parseSseDataEvents` | Parse full SSE text body into `StreamEvent[]` |
| `buildQueryString` | Build `?a=1&b=2` from a params object (skips undefined/null) |
| `PATH_*`, `joinApiPath`, `sessionClosePath`, `chatRunDelegatePath`, `eventsSessionPath`, … | Path constants and helpers aligned with Rust `astra-thin-client` |

## Types

Stream event types, `ChatRequest`, `RunListResponse`, `SessionAuditSummary`, `SessionUpdateBody`, `SessionActivityResponse`, `ReflectReport`, `ReflectQueryParams`, `DelegationRequestBody`, `DelegationResponse`, `EventResponse`, `EventListResponse`, `EventListFilters`, `EdgeStatusResponse`, §5.5 request bodies, and more are exported from `@astra/sdk`.

## Testing

```bash
cd packages/sdk
npm ci
npm test
npm run build
```

Vitest config: `vitest.config.ts`. Suites cover `AstraClient`, SSE/WebSocket helpers, React hooks, and **`paths`** (`buildQueryString`, `joinApiPath`, path encoders).

## License

Apache-2.0. See the repository's [LICENSE](../../LICENSE).

## Node subprocess client

Use the Node-only `@astra/sdk/stdio` entry point with a
[trusted caller profile](../../docs/reference/cli-commands.md#stdio-app-server).
The browser entry point does not depend on Node subprocess APIs.

```ts
import { StdioClient, type Pending } from '@astra/sdk/stdio';

async function summarize(save: (record: Pending) => Promise<void>) {
  const client = new StdioClient({ profile: 'reviewer', save });
  return client.run({
    request: { input: [{ type: 'text', text: 'Summarize the discussion.' }] },
  });
}
```

Provide a protected, durable `save` implementation. It receives the full
request before submission and subsequent identity and Stop updates. On
restart call `client.run({ pending: record })` with that saved record. The
client reattaches by action key and never reissues `turn/start`. Keep one
owner per action. A failed Stop save rejects `interrupt()` and leaves the
previously committed intent unchanged. Reattachment waits for outstanding
saves before choosing observation or interrupt. Retire the record after durably accepting a conclusive
receipt. Preserve it on pending, paused or uncertain outcomes.
A pending result includes the original `pending` record and a separate
`reason` from the last attempt, such as `action_not_visible`, `pipe_lost`
or `rpc_timeout`. Resume with the saved record, never a new submission.
Use `Rejected.method` to distinguish a rejected submission from a failed
observation or control. The Node client raises `RangeError` for non-finite
numbers and integers outside ±(2^53 − 1) before delivering them to callbacks.
Use strings for large identifiers or the Python client for exact integer JSON.

The SDK checks the 8 MiB UTF-8 frame limit before saving a new action.
The optional async `event` callback receives notifications. Adjacent deltas
from one model item can arrive combined. Under pressure previews may stop
until the next snapshot. When the queue fills, the SDK removes queued
previews first, then waits for consumer capacity. While an RPC is pending
the reader can buffer up to 2,048 events or 16 MiB to reach its reply.
Exceeding either limit triggers recovery by action key. Keep callbacks short
and use the receipt for the final answer. Use `guide` with
a stable intent UUID or `interrupt` on an active client. Only a configured
async `approve(approval, signal)` handler returning `true` can approve once in prompt mode.
Listen for the AbortSignal to dismiss closed prompts. The SDK continues
processing events while a decision is pending and ignores late answers.
If the approval has already closed, the client keeps observing the task.

The CLI checks the original login before granting a local action. If guidance
replaces the prompt during token refresh, the old decision is discarded
without waiting for the issuer. An explicit
retryable `credentials_busy` rejection allows at most two retries of the same
approval or live Stop on that connection. An unresolved approval returns a
pending action and credential reason. A failed Stop leaves the saved Stop
intent intact. Reattachment retries observation or Stop with the original key
and configured retry budget. If reconnect initialization reports unavailable
credentials, `run` returns the saved action, Stop intent and reason after cleanup.
An initial login failure still raises an error. Resume the action without
replaying an approval decision. Other approval errors propagate.

On shutdown the client waits for the CLI to finish any in-flight credential
rotation. It returns as soon as the child exits and forces termination after
22 seconds. A turn timeout bounds admission separately from this cleanup.

Use independent clients for concurrent sessions. The request, frame and
profile schemas are exported as `@astra/sdk/stdio-v1.schema.json`.
