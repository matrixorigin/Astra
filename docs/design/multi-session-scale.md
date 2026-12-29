# Multi-session and multi-server scale

> Status: staged implementation contract.
> Last updated: 2026-10-24.

This document owns the capacity and availability contract for deployments with
many users, many sessions, and more than one Astra Server. It describes the
limits that must agree before a capacity claim is meaningful. Durable run,
session, Edge, and observation semantics remain owned by their existing design
documents.

## Product target

An Astra Server deployment should be able to keep hundreds or thousands of
sessions connected without turning an idle session into a runtime task. A
session that is actively executing is a separate capacity unit from a session
that is waiting for a user, Edge, or provider. Increasing the number of server
pods must increase execution capacity only when the provider and database
budgets also allow it.

The target is measured with real workloads. “A thousand sessions” is not one
number: idle connections, waiting runs, short turns, long contexts, slow tools,
and active provider calls exercise different limits.
Stored sessions and previously opened chats do not create run-stream polling;
observer read load follows concurrently attached live runs and their subscribers.

The Web sidebar loads bounded recent and archived Session pages on open,
visibility return, and local chat changes. An idle sidebar has no timer and
does not hydrate chat history or Runs. The conversation reader resolves a
cold Web chat by its exact owner-scoped identity before loading its snapshot.

## Capacity layers

Each deployment declares one capacity snapshot:

| Layer | Scope | Meaning |
| --- | --- | --- |
| Run slots | one server process | Maximum agentic loop tasks executing on that process. |
| Cluster run slots | deployment planning | Sum of process limits; no exact database quota. |
| Owner share | one user on one process | Hard ceiling within the process admission budget. |
| Database pool | one process and the database cluster | Connections available to admission, leases, durable events, Edge relay, and reads. |
| Provider budget | external provider | RPM/TPM and actual provider concurrency. |

`ASTRA_RUN_CONCURRENCY_LIMIT` controls per-process run slots. Cluster estimates
multiply by `ASTRA_CAPACITY_POD_COUNT` for planning only. Admission does not
store a deployment budget, reserve database credits or coordinate budget hashes
across pods. Each process enforces its own resource and owner ceilings; routing,
provider capacity and database capacity determine effective deployment capacity.

### Per-process defaults

Idle CLI connections consume no run or tool slots. For active work, size
each limit for its own resource. Raising a limit does not enlarge the
database pool or a model provider's quota.

| Budget | Default | Scope and behavior |
| --- | ---: | --- |
| `ASTRA_RUN_CONCURRENCY_LIMIT` | 1000 | Executing run loops per process. The process and owner admission checks can reject a request with HTTP 429 before the timed execution wait (30 seconds). |
| `ASTRA_MAX_CONCURRENT_TOOL_EXECUTIONS` | 10 | Shared dispatch slots for parallel tool batches in a process. Serial dispatch is separate. A server batch has at most four calls in flight, including receipt lookups. Slots are reused as calls finish and results retain input order. |
| `ASTRA_MAX_CONCURRENT_AGENTS` | 10 | Active dynamic children per agent tree, including reserved fanout slots. Clones share occupancy. Separate roots have separate limits. |

Invalid or zero overrides use the defaults. The 256 KiB scratch allowance
counts toward resident memory and CPU. The context budget counts incoming
text and hydrated history separately, excluding encoded image payloads.
For example, with 1,000 configured run slots a single owner can reserve at
most 800 provider slots. Long contexts can exhaust the token budget earlier.
Admission tests cover simultaneous reservations and their release. They do
not predict production throughput.

## Horizontal scaling invariant

HTTP, SSE, WebSocket reconnect, and status reads may land on any server. The
database remains authoritative for session heads, Run ownership and leases, explicit Controller authority, events, checkpoints, interactions, and Edge dispatch results.
Process-local maps and channels are delivery accelerators only. They may be
lost on restart and must never be required to prove ownership, idempotency, or
completion.

Run observers read an owner-scoped status and event high watermark before
fetching any event tail. A caught-up cursor needs no event-table scan. A tail
read stops at the captured high watermark; a concurrent append is delivered
on a later read. SSE and WebSocket share one durable attachment reader. It
polls promptly while events arrive. Caught-up remote observers back off to
two seconds and submit narrow watermarks to the existing Run control batcher.
An unchanged active watermark needs no event-window read. A changed watermark
or settled status goes through the same durable window read as replay.
The database remains the source of truth for reconnect and cross-pod delivery. This bounded display
delay must not weaken durable event ordering, terminal status, or Explain
publication outcomes.

The first live page reuses the validated Run opening and its watermark.
Later pages and replay-only SSE use the same window reader. Each window
covers at most 128 event positions. MatrixOne transfers up to 2 MiB of
physical event JSON per window, with an oversized first record delivered
separately to preserve exact replay. Opening frames and canonical completion
frames also count against the application page budget. A single exact answer
still uses its canonical record limit. Live attachment queues one frame
beyond the current page and releases database connections before delivery.

Replay-only SSE captures its upper watermark at attachment and finishes when
that range has been delivered. Durable attachments publish the next position
they covered as the SSE `id` of `[DONE]`, including positions that produced
no client event. Failed reads cannot confirm the unread tail. Live attachment
continues across watermarks,
including after a wake from the execution's local broadcast. A ten-second
fallback wait covers missed hints and writes from other Servers. Explain
attachment looks up publication evidence by Run and event kind, including
when the publication predates the cursor. It keeps the same publication
deadline and one final bounded reconciliation read. If the final read
discovers a longer outstanding tail, the attachment reports interruption
so the client can resume from its last observed index.

Browser WebSocket clients authenticate in the first frame, then may send
`attach_run` with an owned `run_id` and inclusive `last_index` cursor after a
disconnect. The server verifies run ownership before binding the connection
for event replay and durable approval or ask_user responses. Clients replay
the last seen event index because one durable event may produce several wire
frames, and suppress frames they already displayed. The `session_info` frame
accepts an attachment. A retryable lookup failure closes the socket so bounded
reconnect can retry; a terminal rejection leaves the authenticated connection
available for a different run. WebSocket terminal delivery follows the same
bounded Explain publication reconciliation as SSE;
the artifact publication or explicit unavailable outcome precedes the final
`run_finished` frame. A replayed terminal derives failure from its own durable
error facts even when the preceding `run_error` is before the reconnect cursor.
Clients accept that bound terminal at its original lower event index. Until it
arrives, reconnect replay starts before the publication
so the original terminal and its owner generation remain recoverable. The
bounded run-status snapshot includes the root Explain request flag from the
already-read `run_started` fact. Its opening, cursor, and selected binding and
accounting facts share one SQL statement snapshot. Ordinary non-Explain WebSocket terminals,
including reattachments, deliver directly from the captured tail without
hydrating the full run history for publication reconciliation.

SSE observer demand follows the run lifecycle:

| Run and client state | Durable observation behavior |
| --- | --- |
| Historical session without a live attachment | No recurring run read. |
| Running or waiting run with an attached client | Follow its cursor; an empty tail backs off. |
| SSE client disconnects | Stop that attachment; the run remains durable and can be reattached by cursor. |
| Paused or ordinary terminal run | Deliver the captured tail and close the attachment. |
| Terminal Explain run awaiting publication | Keep the bounded publication grace, perform a final durable check, then deliver the real publication or an explicit unavailable outcome. |

Pod loss and reconnect use the same owner-scoped durable cursor. A local
notification can shorten delivery latency but cannot replace that read.

The existing owner lease and durable Edge dispatch relay own cross-pod
execution. A new scheduler, sticky-session requirement, or process-local
parallel state machine must not be introduced to make a scale test pass.

Fresh run-control observations share an on-demand read queue in `RunEngine`.
Concurrent requests across owners use at most 128 logical requests per batch,
four concurrent queue-owned reads, and a maximum 25 ms collection window
measured from admission. Normal SQL has at most 128 positional lookups; failure
recovery can use up to 256 physical positions for those same 128 requests.
A dropped statement can continue server-side, and existing ancestor reads are
outside the queue's concurrency bound. Full batches and partial batches whose oldest request has already
waited that window dispatch without another collection delay.
The queue admits at most 8,192 outstanding reads and 4,096 per owner, including
in-flight queries, with bounded identity bytes and owner-rotating dispatch.
Database equality associates each request with its result; missing or malformed
rows do not leak into another request. A bound candidate run-ID filter keeps
unrelated historical runs out of the base-row join work; query-count reduction
must be validated together with the actual scan plan. Observations are never
cached, polling intervals and ancestor controls remain unchanged, and no idle
queue issues SQL.
Overload and storage failures are explicit; this queue is not execution
authorization. Lease renewal and provider/action fences retain their owners.
The collection window is not a total-latency guarantee: query attempts have a
three-second deadline and callers have a four-second overall read budget.
A direct child's watcher may supply the parent already loaded during
materialization as an untrusted lookup hint. A batch with at least four
bounded hints reads matching parents in the same owner-scoped query; smaller
batches retain the indexed ancestor read. When such a batch also contains
unhinted requests, the existing queue dispatches the two groups independently,
so a joined-query error does not directly fail an unhinted observation. At most
three of the four batch workers run joined reads; the remaining worker can
select unhinted requests even behind hinted backlog. Hinted admissions stop
one batch below the existing global and per-owner limits, leaving space for
unhinted work under a hinted backlog. The global space is shared across owners;
unhinted traffic can still reach the hard limits, and mixed load may reject a
hinted observation before the hard limits. All observations share the database
pool. Restored requests keep their original admission and deadline. The
consumer validates durable lineage before using a prefetched result, and
missing, stale or unsupported hints use the existing ancestor path. If a
joined database read fails or times out, still-live requests can use one
unjoined recovery query for their own and candidate parent records. It retains
the original request deadlines and worker reservation; the database may still
be finishing the abandoned joined query. A stale or deeper lineage can require
the existing per-child ancestor read. Custom stores retain their old failure
behavior unless they explicitly support this recovery. Root-only and healthy
joined batches retain their original SQL.

Direct-child completion waits are a delivery concern, not a new lifecycle
authority. Local children notify their parent in memory. Remotely owned
children are observed by one Server-instance coordinator that batches exact
owner/session/run identities across waiting sessions; it reads existing
durable facts and only wakes the affected parents. A parent must not start
its own fixed-interval database poll. With no remote waiters, the coordinator
makes no database requests. A wakeup is only a hint: the parent revalidates
the durable status and result before final synthesis. Capacity evidence must
count the pre-existing run-control and live-stream observers as well as this
coordinator, rather than presenting the coordinator's isolated query rate as
the deployment total.

A parent awaiting children must not retain an execution permit, weighted
admission reservation, full agentic-loop state, or per-run control poll for the
duration of the wait. It may retain the logical session-writing exclusion, but
must durably record a continuation before releasing execution ownership. A
child-completion hint resumes that continuation through normal capacity
admission and generation fencing; it cannot synthesize an answer from a stale
in-memory parent. Cancellation and explicit user pause take precedence over
automatic resume. A normal conversation with no child wait does not pay this
checkpoint or observer cost. Merely batching child polls while leaving the
parent loop alive does not meet the multi-session scale target.

The staged shared observer does not yet satisfy this whole invariant: parent
parking, durable same-run continuation, and automatic re-admission remain
required before claiming scale for 1,000 waiting parents. The execution handoff
preserves the original absolute work and total deadlines; restoring those
cutoffs must use the current wall clock, not grant another remaining-duration
budget or recompute the synthesis reserve. This deadline snapshot is not an
executable continuation or evidence of released admission capacity.
Current recovery
also fails explicitly when one selected set exceeds 1,024 exact IDs or its
event projection exceeds 2,048 rows, 16 MiB total, or 2 MiB per event. These
limits prevent silent omission and unbounded loading; they are not a substitute
for paged discovery and a completeness-aware parent barrier for very large
fan-in.

## Admission and failure behavior

- A run waits only at the existing bounded process-local admission boundary,
  with an explicit deadline. It holds no database connection while waiting.
- Capacity rejection is explicit, typed and retryable; it must not look like a
  provider failure. Cancelled waiters leave no local permit behind.
- Cancellation and execution drain release process-local RAII capacity. Durable
  Run ownership and effect custody remain independently fenced; no database
  capacity reservation, cross-server gate or capacity TTL cleanup is required.
- A database or provider outage preserves durable run state and exposes a
  degraded reason. It must not create an unbounded in-memory queue.

## Measurement gates

Every capacity change reports, per workload and per pod count:

- admission attempts, rejection reason, wait p50/p95/p99;
- database pool acquire wait, timeouts, in-use and idle connections;
- process-local weighted permits, retained resources and release latency;
- run RSS and retained live-event bytes;
- provider request rate, token rate, time to first token, and error rate;
- durable event/control-plane QPS and end-to-end turn latency.
- for 1,000 waiting parents: process-local execution permits and weighted resources held,
  retained parent state bytes, observer queries per second, resume queue depth,
  and ordinary-turn admission latency while children complete in a burst.

Measure observer read QPS separately for idle, active, and terminal runs, with
SSE and WebSocket attachments on both owner and other pods. Include event-tail
bytes, poll-to-display delay, reconnect replay completeness, and Explain
publication delay. The read optimization has no capacity claim until those
measurements are taken under the required multi-user scenarios.

### Observation-ingestion capacity

Connected or active sessions must not map one-for-one to database connections
or background tasks. Durable observation ingestion uses logical owner/session
queues and a bounded number of database attempts. One session has at most one
attempt in flight so retries cannot be overtaken; runnable owners rotate before
their runnable sessions. This process-local ordering improves isolation but is
not evidence of cluster-wide fairness.

Admission covers every accepted payload state: deferred send, channel,
scheduled tail, retry head, and in-flight transaction. The admission lease is
bounded by both serialized bytes and event count and includes per-owner and
per-session shares, so one blocked producer cannot consume all global
headroom. Database-attempt permits are shared by every ingestion worker using
the same process pool and remain held until transaction cleanup has either
completed or discarded the physical connection. A retry timer does not own a
database permit.

A finite burst that eventually persists 1,000 single-event sessions is only a
smoke/load baseline. A sustained-capacity claim additionally requires declared
open-loop offered rate and duration, repeated and mixed-size payloads, hot-owner
competition, injected transaction failures, all attempt slots blocked, and a
foreground database workload. Report accepted, committed, rejected, and
unresolved counts; retained event bytes; effective database concurrency;
oldest-backlog age; owner progress; pool-acquire latency; and end-to-end
ingestion p50/p95/p99. Multi-process or cluster claims require the same evidence
at that deployment scope.

## Process capacity

Each server owns a process-local weighted admission controller. A turn holds
one RAII permit for resident bytes, context tokens, provider slots, CPU work
and canonical I/O. Owner ceilings leave room for other tenants. Admission
rejects excess work before provider dispatch; cancellation and execution drain
release the permit. There are no database reservations, gate rows, expiry
repairs, credit transfers or per-turn accounting transactions.

`ASTRA_RUN_CONCURRENCY_LIMIT` controls this process's provider slots.
For a process with `N` slots, each authenticated user ID can hold at most
`min(100, max(1, floor(0.8 × N)))` slots across sessions. The default is
1000 slots per process and 100 per user.
`ASTRA_CAPACITY_POD_COUNT` is a planning input only: adding pods does not enlarge
a single process's capacity. Aggregate cluster capacity depends on placement
and routing; an exact global weighted quota is no longer a product guarantee.
Billing and durable Run/effect ownership remain separate contracts.

## Required scenarios

Exercise idle, short-turn, long-context and slow-tool workloads with competing
owners. Assert local capacity and owner ceilings, cancellation returning
capacity, and one owner unable to monopolize the process. Multi-process tests
must check that each process enforces its own limit and that killing a process
does not duplicate a durable effect or grant a second live Run owner.

### Quiet TUI Run-tree observation

With a complete, fixed set of Server peers, a bound TUI can observe Run-tree
invalidations through its Server. The Server sends owner-and-Session-scoped
notices for Run creation and Session deletion at the existing commit
boundaries. An observer waiting to submit an unadmitted message can also opt in
to release hints. A release hint wakes an admission retry; it never proves the
Session is idle. Other notices are hints to refresh the canonical tree. An
acknowledged admission carries an exact Run ID and never creates a displayed Run
by itself.

Configure `ASTRA_RUN_OBSERVATION_PEERS` on each Server with the comma-separated
direct HTTPS origins of every other writer. All writers must share the
runtime root secret. An explicitly empty value declares a single writer.
A load-balanced Service address does not identify a peer. Leave the variable
unset in autoscaled deployments until they have complete peer discovery.

The client refreshes its snapshot when the subscription becomes ready. While
the stream is ready and the latest complete tree is inactive, it reconciles every
60 seconds instead of every 15 seconds. Notices and explicit refreshes still
trigger earlier reads. The stream does not replay earlier commits, and an
ordinary database read can miss a committed Run. Periodic reconciliation
keeps looking for Runs even when the stream is silent.

When the foreground turn is attached to the sole running root in a confirmed,
complete tree, the TUI uses the stream for progress and reads the tree every
15 seconds for cross-client discovery. An open agent monitor, other active Runs,
uncertain snapshots, and detached turns retain their existing cadence. A live
gap or notice requests coalesced reconciliation without locking Session or
Run rows. When the endpoint returns 404 or 501, the client continues snapshot
polling and checks stream availability again after about five minutes.

## Local conversation history work

Local canonical replay owns one working message vector. It moves appended
messages into that vector, replaces it on a compaction commit, and validates
each commit against its predecessor and its recorded root. Appends count only
the new messages toward the canonical byte length, and replacements count their
new history from scratch. The V1 root still hashes the full prefix at each
commit. Replay keeps one byte count and does not buffer an encoded history.

A CLI attached to a Server conversation refreshes local terminal facts without
reconstructing a second display history. One-shot local settlement can reuse
its validated physical journal read when the file generation and version
still match under the exclusive append lock. The normal post-sync check reads
only the new batch. A changed version requires fresh validation, and an
ambiguous write uses complete readback before settlement. Session authority,
retained records and cloud synchronization use their existing contracts.

One-shot CLI commands select a Session before acquiring its execution lease
and fetch the full Server resume bundle once the lease is held. Local
continuation uses the same journal read to enforce privacy and recover history.
