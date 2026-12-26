# Data and storage

> Status: target design contract.
> Last updated: 2026-10-31.

Data and storage owns platform state layering, MatrixOne usage, retention, archival, versioning, and data correctness boundaries.

## State layers

| Layer | Purpose |
| --- | --- |
| C0 control | sessions, runs, tasks, checkpoints, leases. |
| C1 transcript | user-visible messages and transcript items. |
| C2 audit facts | durable events, permissions, provider decisions. |
| C3 trace facts | execution trace and diagnostic events. |
| C4 debug bundle | short-lived raw diagnostics and manifests. |
| C5 learning artifacts | redacted, consent-gated derived data. |

Delegation topology, status, retry lineage, usage, and terminal evidence are owned
by `agent_runs` and `agent_run_events`. Run admission and owner-fenced transitions
persist these canonical facts; there is no separate delegation table or
delegation-state mirror. Run display is rendered on read from canonical Run, events and checkpoints.
There is no display table, background mirror repair, or display hash in a
terminal receipt. Lost-ACK reconciliation validates the actual canonical facts.

The unused general authority-event query source API is retired; canonical
Session authority still persists owner-scoped audit facts. Handoff fencing
verification reads the exact rejected reservation, including its old lease and
expected root, rather than accepting an unrelated rejection event.

Execution bindings are initialized once as Ready at generation 1. Subsequent
provider switches use the controller-authorized durable begin/complete/retry
receipt contract; the unused general binding CAS source API is retired.
Generation fencing, quiescence checks, and owner-scoped binding reads remain
part of the canonical coordinator. Edge handoff requires verifiable source
and target materializations; it does not convert a Server binding into Edge.

Work graph dependencies are stored only in the immutable graph revision's edge
manifest. Graph validation and revision-pinned readers share that authority;
there is no relational edge projection. An admitted planning-tool call applies
its patch in one transaction. The immutable graph revision carries the request
identity, payload digest and resulting branch revision for exact replay.

## Canonical storage for Work and server coordination

The v140 fresh schema contains 71 table declarations, including 10 Work tables.
Each Runner model binding retains its current definition and latest publication
receipt in `runner_model_binding_publications`. The Runner serializes its
publications and retries the one pending operation after a lost acknowledgement;
superseded receipts are not needed for recovery. Disabled bindings are removed
from the local journal after acknowledgement and from Server storage in bounded
batches as subsequent publications are accepted.
The current inference socket's pool is recorded on its Edge registry entry.
A device attempt records the socket that last confirmed execution so a
replacement connection can reconcile immediately.
The Work root stores the initial goal. A terminal attempt stores the graph
revision and control epoch it finalized, with one winner per branch graph.
The establishment operation retains the exact trigger attempts for its
bounded deferred graph changes.

The Run journal carries terminal status, errors and replay. Work activity
records changes to its plan, branches, evidence and decisions. Run completion
commits directly through the Run state store and its existing event delivery.

The schema component row owns its bootstrap lease and publishes the complete
table manifest with the readiness version in one fenced update. The account
row owns the two built-in role grants, `astra_admin` and `astra_user`. The
runtime sweeper row retains its tool-compaction cursor across lease takeovers.
Work replay reads the high-water mark and retained floor from the Work root
together with the bounded activity page. Each Session handoff transition
commits its exact retry receipt in the existing session operation receipt table
in the same transaction as the current handoff update. Trusted model endpoints
keep their exact host and port rules in a reserved admin configuration namespace.

Work goals can include completion requirements in ordinary language. Execution
results, approvals, tool errors and artifacts keep their canonical Run and
Session channels. Opening the Web Work view reads the branch and task graph
without renewing an attachment. Connecting to continue uses the existing
attachment and control authority.

Fresh schema contract v133 retires Work saved-progress capture and the
workspace snapshot upload protocol. Web Work pages read the current branch and
its committed transcript directly. Artifact retention uses the existing JSON
catalog and durable reference edges. The skill settings and resource-binding
APIs are retired alongside their registration tables. Device lease revocation
and expiry persist the authoritative transition on the lease and publish live
notifications from it.

## Persistence simplification boundary

The v120 production schema inventory contained 112 table declarations. The earlier
retirement of diagnostic projections and separation of immutable Run openings
are already part of the baseline. Earlier waves retired duplicate diagnostics and unused authoring state.

| Journey | Boundary and disposition |
| --- | --- |
| Identity, device trust and policy | Preserve authorization, replay protection and credential/lease authority. |
| Session, Run and conversation | Preserve lifecycle, deletion fencing, canonical transcript and recovery. |
| Canonical Context, fork and handoff | Preserve heads, immutable nodes, pins, receipts and execution switching. |
| Event audit and other diagnostics | Preserve the event DAG, semantic/model evidence and identity-collision diagnostics. Generic Context/Decision captures and Server harness snapshot products are retired. |
| Inference and model routing | Preserve physical provider identity, admission, settlement, usage and route policy; metrics remain a derived projection. |
| Tools and artifacts | Preserve uncertain-effect recovery and owner-scoped JSON artifacts with durable references. |
| Workspace, agents, Edge and messaging | Preserve selected provider ownership, dispatch and message coordination. |
| MCP and skills | Preserve installed capabilities, credentials and version/evaluation journeys. MCP discovery remains a projection. |
| Plan, session state and semantic reads | Preserve actual authoring gates, owner state and read observations; Work is not an automatic replacement for these callers. |
| Quotas, bootstrap and maintenance | Preserve admission limits, schema ownership and bounded maintenance progress. |
| Work roots, revisions, decisions and operations | Preserve branches, ordering, recovery and cross-Session operations. Sequence high-water marks use the Work root. |
| Run terminal delivery | Persist outcomes in the Run journal and use the existing Run replay and status APIs. |

The earlier wave removed prompt hash-diff diagnostics (two tables),
legacy database-versioning HTTP checkpoints (one), Work-specific patch
export/application/commit (three), and persisted Context manifest diagnostics
(two), plus the two duplicate Work representations described above. No new
projection, operation store, background worker or process cache replaces them.

Run projection drops two diagnostic SQL reads; Session state drops those two
plus one or two latest-manifest reads. Trace-enabled writes no longer maintain
those diagnostic histories. Production defaults already disabled these writes,
so this does not imply a write reduction on every default production exchange.
Actual provider usage/cache facts and explicit full captures remain independent.

Fresh schemas carry no diagnostic-only artifact manifest or state-item counter.
Retained durable reference kinds, citation counters, byte-content references and
upload protocols keep their existing transactions and retention deadlines.

This is a fresh empty database and same-version deployment contract. There is
no additional marker mechanism, migration, compatibility API or old-data cleanup.
The combined schema contract version advances to v120 and rejects earlier versions. Strict
request-context JSON decoding is not promised for historical payloads. Existing
engine snapshots and in-flight old Git operations are not reconciled by the new
build; stop old workers before handing their workspaces to a new deployment.

### Mutable Run control and cold payloads

`agent_runs` is the sole Run control owner. Its immutable opening bodies live
in exactly one `agent_run_openings` row per Run, including Runs with no opening.
The existing creation transaction writes both rows, initial events and admitted
Context together. Full readers verify the opening hashes and reject a missing
payload row; control/frames-only readers explicitly carry an unloaded body.
Control-only transactions use the existing admitted and locked control projection:
recovery ownership claims, cancellation, terminal/pause transitions, checkpoint
writes, ordinary generation-fenced event drains and user intent reconciliation.
They validate control references without loading or certifying the cold opening.
A recovery batch retains control records, rather than accumulating every
candidate's immutable opening while its locks are held. A claim establishes
custody and an authoritative frontier; it does not authorize execution.

Fresh execution resume, explicit running/waiting status transitions,
invocation-bound intents, Provider interactions and model-routing admission
retain complete opening validation. Approval and AskUser waits/resolutions use
control facts; resolving an existing live wait can return its executor to running
without granting a fresh executor. Every exact-session
locked read selects its projection explicitly, sharing the same Session admission,
lock order, generation/lease/cancellation fences and transaction owner. No cache,
additional SQL round trip or duplicate lifecycle state is introduced.
Conversation selection, watermark and admitted opening bytes share one statement
snapshot. Session deletion removes opening rows before Run rows.

Checkpoint bodies live only in `run_checkpoints`. The Run stores an all-null or
all-present `(current_checkpoint_id, checkpoint_version, current_checkpoint_hash)`
reference; the digest covers the exact stored bytes. Mutable ordinary identities
retain their original creation time, so saving A, B, then A makes A current while
B may still be newest by history creation order. Immutable handoff retries keep
the original stored bytes and hash. Owner/generation/lease/cancellation admission,
checkpoint persistence and the final Run CAS remain one transaction. Historical
handoff-reference validation retains its separate custody/tail rules.

The unused atomic-terminal write/replay API is removed. Runtime settlement uses
one canonical terminal receipt owner, with Context/transcript orchestration in
the lifecycle transaction. Shared control admission, physical control-event
receipts and hash validation remain because canonical receipt resolution uses
them. Out-of-tree Rust callers must use canonical settlement; no compatibility
adapter or in-flight legacy settlement resolver is retained. Historical events
remain readable through the ordinary event reader.

The bounded terminal receipt and error remain on the Run row to preserve atomic
terminal settlement without another write. Recency updates retain their existing
list/cursor semantics. Guidance reads lease liveness with its locked control
projection; exact commit reconciliation uses positional windows of at most 64
identities and 16 KiB of identity bytes. Ordinary append already batches its
idempotency preflight. These paths add no cache, scheduler or lifecycle owner. The Run binding/Offering indexes and Run-event event-ID index are removed: current queries do not filter by those keys; owner/recency, Work, sequence/idempotency, control, interaction, subject and supersession access paths retain their indexes.

The retired diagnostic products intentionally lose their separately submitted
Context/Decision payloads, Server live/durable harness snapshots, duplicate
activation mutation history and self-reported skill evaluation counts. Real
Context authority, semantic judgments, model receipts, event reflection, harness
verifier enforcement and skill authoring/publication/activation remain with their
existing owners. No migration, backfill, compatibility reader or new schema marker
is provided: this shape requires a fresh database and one matching binary version.

Fresh schema contract `2026-12-01-v135` adds `agent_runs.context_recovery_scope`,
`context_recovery_bytes`, `context_input_bytes` and the
owner/Session/scope/admission-order index. The scope is derived from the
immutable Context opening (turn and authority epochs), in the same Run INSERT;
exact serialized input and stored-opening byte costs are captured there without another write. Recovery planning reads only these
bounded scalar facts before reserving capacity and loading any opening body.
The scope is a selection index, never execution or authorization authority. Complete
opening hashes and Context identity are validated before reuse. Recovery binds
the already captured Context scope to this index after the opening transaction,
without a historical Run join under the Session fence. Healthy roots perform one
body-free metadata lookup. Real execution-plan tests bound its base-table reads
independently of retired history. No new table, recovery cursor,
additional admission write or process cache is introduced. This follows the
existing fresh-schema contract: earlier schemas are rejected, not migrated or
silently backfilled. Existing deployments require an explicit database cutover;
this change must not be represented as a schema-compatible binary update.

## MatrixOne role

MatrixOne is the platform state store and analytic substrate. It should support:

- durable runtime state;
- indexed transcript and event queries;
- audit and replay;
- retention and purge jobs;
- analytic/evaluation workloads;
- optional MatrixOne-native value such as time travel or hybrid search when appropriate.

SQLx TCP connections enable `TCP_NODELAY` before the MySQL handshake and TLS
negotiation. Consecutive small protocol messages, including prepared-statement
close and execute packets, must not incur Nagle/delayed-ACK stalls. This is a
transport setting; persistence and transaction boundaries remain unchanged.

Pool shutdown cancels an unfinished health check on a connection already being
returned to the pool. The connection is discarded and its permit released;
shutdown does not depend on a reply from that health check. A close listener is
registered before checking the closed flag so concurrent close cannot lose its
notification. Healthy returns still check and reuse their connections.

Callers must stop admissions and drain the owning runtime first. Then
`AppState::close_database_pools` closes the shared and auxiliary pools
concurrently. If a pool still has outstanding work after ten seconds, shutdown
returns a timeout with its role, size, idle count and capacity. Admission stays
closed. The caller can retry closure after releasing outstanding checkouts.
Pool limits and process-wide quota accounting remain unchanged.

Settled execution continuation belongs to the Run checkpoint. Provider attempts
retain their exact wire hash, byte count and admission identity; uncertain
admission reconciles those facts before transport. The unused database canonical
transition head/WAL, Session recovery API and through-turn retirement protocol
are retired. In-flight model recovery remains unsupported.

## Schema bootstrap

The unused database CSL backend and its table declaration are retired. Server
continuation uses canonical Context and Run checkpoints; CLI continuation uses
its file CSL. Fresh schemas omit the database CSL table.

When CLI continuation loads its file CSL, it reads the latest complete snapshot
and replays later records. Corruption in that replay range, including a torn
final record, fails the read instead of presenting an older prefix as complete.
Explicit history reads still inspect the older records superseded by the snapshot.

Bootstrap supports a fresh database, the current schema contract, or an earlier
contract on the in-place upgrade chain. Canonical CREATE declarations define the
complete table shape of a fresh database. `crates/services/src/schema_migration.rs`
declares the upgrade baseline (`2026-12-16-v141`) and the ordered, forward-only
migrations after it. The last version must match `CORE_SCHEMA_CONTRACT_VERSION`.

Under the existing database lease, startup reads the completion marker and:

- runs the fresh bootstrap when no contract is published;
- validates the catalog and shape when the contract is current;
- applies the pending migrations in order when the contract is the baseline or
  an earlier migration, then runs the canonical declarations and the same
  shape validation as a fresh bootstrap;
- refuses any other contract, which is older than the baseline or was written by
  a newer binary, without changing the database.

New tables require a `CreateTable` step in the release that introduces them.
Freeze each column and constraint as emitted by MatrixOne `SHOW CREATE TABLE`.
Startup checks that definition even if an earlier attempt already created the
table. Include all initial indexes in the same declaration. Put subsequent
shape changes in a later migration so an interrupted creation can replay. Keep the canonical declaration at
the latest shape for fresh installs. A direct upgrade must create the table
before any later migration indexes, alters or backfills it. Test the direct
upgrade and the upgrade from the intermediate release against a fresh install.

Each migration step runs as its own statement. Before reusing an existing
column, bootstrap checks its catalog type, nullability and absence of a default.
An index added with `AddIndex` must be non-unique and match the declared column
order. A `Backfill` assigns one bound value to a column, skipping rows already
at that value. Its required selection predicate must remain stable on replay.
An interrupted migration replays from its first step, so a removal cannot share
a migration with a step that depends on it: dropping a column rejects an
`AddColumn` or `AddIndex` of that column and any `Backfill` of its table, and
dropping a table rejects every other step on it. Remove in a later migration.
Every migration test must compare the upgraded database's live columns and
indexes with a fresh installation using `schema_shape` in `schema_migration_db_it`.

Before each migration mutation, the owner checks that the heartbeat task is
still running, renews the 30-second lease in `astra_schema_contracts`, and
requires at least 15 seconds of remaining lease term. The heartbeat renews the
30-second lease every 5 seconds and retries a failed renewal within the current
term; it stops only when the database reports another holder or a whole term
passes without a confirmed renewal. A statement already sent can still commit
after lease loss. The next owner probes for committed changes before retrying.
The database accepts a migration ledger row in `astra_schema_migrations` only
from a valid holder.

At startup, including a current-version restart, bootstrap checks recorded
versions and checksums in `astra_schema_migrations` against the binary. The
current published manifest in `astra_schema_contracts` must match every
canonical table name, owner and DDL hash. Physical runtime column and index
checks are separate. A fresh install can have no ledger. Once a published
upgrade is recorded, later published upgrades must form a continuous history.
An empty ledger alone cannot distinguish a fresh install from a database whose
entire migration history was removed.
Before an upgrade, bootstrap checks the published table manifest against the
database. Missing tables block startup unless the upgrade explicitly retires
them. Before executing any step, bootstrap validates the whole ordered plan:
every step must use non-empty lowercase `[a-z0-9_]` catalog identifiers (at
most 64 bytes), must never mutate control-plane tables
(`astra_schema_contracts`, `astra_schema_migrations`), must target a table
owned by the source manifest or introduced by an earlier `CreateTable` (and
not already retired), must not re-create an already owned table, and must not
retire an active canonical table. `DropColumn` and `DropTable` also verify the
object is absent from the catalog before recording success. The target manifest
and executed DDL come from the same ordered declarations.

During an upgrade only a contiguous completed prefix of the pending migrations
can be skipped. Bootstrap publishes the target version, generated manifest and
completion time together after all declarations and shape checks succeed.
Failure before publication leaves the previous version in place. Restart with
the upgrading binary to finish validation and publication.

MatrixOne rewrites the whole table for `ADD COLUMN` and `DROP COLUMN`, and a COPY
ALTER can fail while other sessions write the table. Column changes, table
retirements and backfills require `Quiesce` so older writers cannot race them.
Startup refuses pending `Quiesce` migrations unless
`ASTRA_SCHEMA_QUIESCE_MIGRATIONS=allow` is set (and fails startup if set to any
other value, including empty or `false`); operators stop every other Server
replica and back up the database first. `Online` migrations run during a normal start. Other replicas wait up to 120 seconds for the bootstrap lease and
then fail startup and are restarted, so an `Online` migration that runs longer
than that makes the other replicas restart until it finishes.

Databases published before the baseline are not upgraded. Interrupted fresh
bootstrap can retry under the existing database lease, with readiness published
only after schema validation succeeds.

The standalone Agent configuration catalog and its CRUD service are retired.
Edge registration, heartbeat, AgentBindings and Run execution retain their
canonical owners; no replacement Agent metadata projection is stored.

### Trace 租户归属

从新库契约 `2026-12-16-v141` 开始，`agent_sessions`、`agent_runs` 和
`agent_events` 用可空的 `tenant_id VARCHAR(36)` 标记发起执行的租户。
MOI 将执行工作区 ID 映射为 `tenant_id`。该值与 MatrixOne 内部的数值
`account_id` 含义不同，不能用来推断订阅账号或授予读取权限。

创建会话时，Astra 从已验签的 MOI provider scope 读取规范的小写 UUID，与 scope proof
一同写入。原生会话、Runner 终端、旧用户令牌、服务级 scope 和其他 provider 保留 `NULL`。
请求头、事件内容、Agent 来源和沙箱路径均不能设置或修改归属。会话权限仍由 owner 和签名证据确定。

Fork 先校验父会话与 provider owner，再复制父会话归属。创建 Run 及子 Run、重试时
从锁定的会话继承，租约与状态更新保留原始归属和创建时间。同步与后台事件复用事务内
的会话归属。对于已绑定租户的会话，带 Run ID 的事件必须能核对同一用户、会话和租户。
无 Run 事件仍继承会话归属。原生 CLI 仅在本地存在的 Run 可以记录事件，租户保持为空。

两张事实表按 `(tenant_id, created_at)` 聚簇。事件唯一键为 `(user_id, event_id)`，
Run 唯一键为 `(user_id, run_id)` 和 `(run_id)`。这些键不包含租户，重放不能改变
已存事件的归属。启动时检查聚簇顺序、唯一约束和列定义。

分享查询必须以目标租户过滤事实表，按 `(user_id, session_id, tenant_id)`
关联会话并要求 `delete_requested_at IS NULL`。删除标记提交后，新快照立即隐藏该会话的
Run 和事件。分享查询只投影约定的分析字段，正文、原始 JSON、推理、工具输入输出及
错误详情仍通过原有会话鉴权读取。分享沿用源表保留期限。

## Optional database projections

Fresh schema contract `2026-11-27-v128` removes the model request metric
shards, eight metric-only request-context columns, two unused request-context
indexes, and the semantic read observation and budget tables. Inference
settlement and recovery write canonical evidence without an aggregate upsert.
The dashboard reads existing process-local counters. Exact historical usage
queries retain their Run and inference ledger sources.

The existing executor-local cache owns optional MCP pure-read reuse. A hit
completes the exact invocation through the tool ledger. A fill uses the
confirmed terminal record returned by settlement and the provider's
acknowledgement of the exact read condition. Both cache operations use local
memory. Ending the executor releases its cache. Session deletion has no
cache-table cleanup. A v127 database requires replacement under the existing
fresh-schema contract.

Fresh schema contract v129 stores the immutable admitted route and price
on the invocation row. Admission writes both together and session audit reads
the historical price from that row. Physical attempts retain their own
delivery and usage records. Event identity collisions use the original
event's hash and emit structured diagnostics. Fresh bootstrap declares
106 tables.

Fresh schema contract v130 retires Work read receipts and attachment
quarantines. Event pages read the current head, retention boundary, and
bounded event slice together. Browsing Work uses read-only activity and
event queries. The Work event sequence owns event allocation.
An attachment with a divergent manifest returns
`fork_required` directly from the manifest read. An explicit fork or a
compatible attachment can then proceed through its normal authority checks.
Fresh bootstrap declares 104 tables.

Fresh schema contract v131 allocates graph revisions on the Work root during
the existing plan-acceptance lock. New items establish identity with their
first immutable declaration. Revised items use the accepted graph revision
and retain the exact parent item revision. Each branch stores its selected
result on the branch row and updates its branch revision in the same write.
The existing Work event records the change. Fresh bootstrap declares
101 tables, including 24 Work tables.

## Model-directed memory schema

Fresh schema contract `2026-12-11-v136` removes `agent_session_memory_work`.
Session deletion no longer issues a query for this retired table. The model uses
the ordinary authorized memory tool. This follows the fresh-database contract:
v135 and earlier databases require an explicit cutover and are not migrated.

The CLI's composite checkpoint index is committed atomically with its local
checkpoint. It is not mirrored into `session_artifacts`: Server recovery uses
canonical Run checkpoints and conversation state, and CLI debug reads the local
index. Checkpoint finalization performs no remote index merge or duplicate
projection write.

## Transcript persistence

Fresh schema contract `2026-10-08-v101` stores transcript items and their
committed projection head. Physical page metadata and the unused source event
position column are removed. The run lookup index is `(user_id, run_id)`.
Context snapshot anchor, request, and response IDs share the canonical event ID
capacity, and the schema guard checks all three columns.
Model thinking observations use only the configuration-bound snapshot; obsolete
capability and error mirror columns are absent.
The retired tool-result projection decision/receipt tables and special event
field are absent. Agent provider observations are request-local; they create no
inference invocation/attempt rows, accepted/terminal context pairs or settlement
debts. Standalone completion and background accounting
retain their inference ledger. Durable tool custody remains independent.
The retired session-level physical-workspace claim, unexecuted workflow-trigger
and plan-step attempt tables are not part of this contract. The unused cloud
configuration-body mirror is also absent; configuration version changes retain
their canonical journal audit and local content-addressed bodies. Plans retain their
owner-scoped authoring state and session binding; execution and attempt evidence
remain with Work and Run. Pre-baseline databases (`< 2026-12-16-v141`) have no
migration, replacement table, page cache, or rebuild job and are refused;
contracts from `2026-12-16-v141` onward upgrade in place via the ordered
migration chain.

One append implementation requires canonical session admission in the same
transaction. Canonical/core event writers reuse their admission; standalone
append and evidence materialization acquire `admit_session_event_write(false)`,
including reasoning-only and cursor-only materialization. Empty append executes
no SQL; all-replay append does not allocate a sequence. New identities use one
lazy `MAX(item_seq)` under the owner/session lock. Membership and insert batches
are limited by bind count and payload bytes; an indivisible oversized item is
sent alone. Database column equality determines duplicate identities within
and across batches. First occurrence wins; equal content under distinct IDs
remains distinct. All chunks and enclosing event capture roll back together.

Item content hashes, per-item canonical commitment fields, contiguous committed
projection heads, and authoritative terminal replay verification remain
required. Accepted event replay can repair missing display material and enrich
reasoning; it cannot reconstruct arbitrary original item sequences/timestamps
or synthesize a committed head from the newest item. Server Run prompt history
comes only from the admitted canonical Context, including an empty head. It does
not probe CSL or raw transcript rows to reconstruct missing Context. Imported or
legacy-only transcripts remain readable as history; they do not silently become
model context. Explicit Run resume continues through its checkpoint custody owner.

Server Session resume materializes the owner-scoped canonical Context before
activating the Session. Both full hydration and continuation fail when that
state is missing or invalid; neither consults Server-local recovery files.
Full hydration retains diagnostic token totals, title and branch hints, but
these cannot authorize execution. CLI local journal/workspace and checkpoint
recovery remain explicit local operations. The unused cloud
`session_checkpoints` table and checkpoint-only Server fallback are retired;
Run checkpoint custody remains with `run_checkpoints`.

Fresh schemas also omit `skill_selection_events`, `infra_sandbox_metadata`
and `skill_metrics`. The separate skill-selection writer copied queries and
reported success without deriving it from execution. Actual skill resolution,
activation, tool outcomes, semantic decision evidence and observer dispatch retain their
existing owners. The metadata-only Sandbox CRUD API and its database-snapshot
alias are removed; execution isolation belongs to the selected capacity provider
and workspace. Marketplace report aggregation, global quality statistics and
ranked search are removed; registry visibility, installation, publishing and executable activation remain. No replacement projections or compatibility paths are added.
These cuts apply to fresh databases. They do not delete existing physical tables
or historical rows, and do not define a mixed-version deployment or data-retention
transition.

## Retention

Retention is a product contract:

- C0 follows account/session policy.
- C1 follows user history policy.
- C2 follows audit policy and may archive.
- C3 follows diagnosis window and may compact.
- C4 has short TTL and explicit enablement.
- C5 follows consent, lineage, and deletion propagation.

## Correctness

- Event ids should be stable and collision-resistant.
- Ingestion should be idempotent.
- Diagnostic event counters commit with their inserted diagnostic rows. Exact
  replay contributes no insertion delta. They count captured diagnostics, not
  conversation turns or user-visible messages.
- Fresh root admission commits one immutable Run opening containing the
  original input, admitted execution contract and Context base identity, plus
  its original execution lease. It does not borrow a Controller writer or reservation,
  or materialize a second raw input before execution. Exact opening identity
  resolves a lost acknowledgement. Resume reuses this original admission.
- Raw conversation settlement stores original input, applied user guidance and the
  actual terminal assistant answer with its model-item identity. An accepted Run
  that ends before execution can retain only its immutable opening. User-visible
  history combines that input with materialized raw history at the transcript
  owner through the bounded `scope=conversation` read. This replaces selected
  detail's owner-wide Run enumeration; idle/warm reads also refresh raw history.
  It adds no stored projection or synthetic transcript cursor. Root status and
  raw rows share one SQL statement snapshot; metadata and artifact previews keep
  their separate read boundaries. Historical opening inputs have a 256 KiB
  budget on both stored JSON bodies plus a conservative display envelope, applied
  in the same SQL before transfer/decoding. History retains a newest continuous
  prefix within 200 candidates. A reusable same-root continuation can conditionally
  omit history in that snapshot; a successor returns full bounded history. Explicit
  omission has no raw cursor or truncation assertion. The selected input is retained exactly
  under the existing opening-size limit. Display history is limited to 200 items.
  These bounds do not imply history-independent database scans. It does not
  copy tool starts/results: canonical Context owns model continuation and the
  invocation ledger owns governed outcomes and effect uncertainty. Run tool
  cards are optional live presentation. Paused output does not occupy the
  final-answer identity. Compaction cannot replace the original user input.
- Raw append validates database identity equality in bounded batches. Exact
  owner, nullable Run, role, content and immutable payload must match; the full
  stored content hash must also verify. Assistant reasoning/status are separate
  presentation enrichment. Unknown JSON fields remain immutable identity.
  Conflicts in any chunk roll back the entire transaction, including earlier
  siblings. Exact replay allocates no new sequence and preserves enrichment.
- Root execution commits canonical Context (one manifest/content row and head),
  original raw transcript, one bounded Run completion receipt, semantic usage
  and exact Run owner retirement together. It needs no Controller operation receipt,
  writer release, settlement markers or mirrored terminal event payloads. Context rejection leaves the Run active; Run rejection rolls back
  Context too. Lost acknowledgement resolves the exact generation-scoped Run
  receipt and verifies full raw identities and the exact immutable Context
  manifest metadata, indexed coordinates and its ordered inline contents. A later Session head or
  compaction does not invalidate a retained historical commit. Recovery
  cannot repair absent history or accept conflicting facts.
- Session list/GET/resumable recency is the later of explicit Session metadata
  activity and the established server/default-branch Context head's update time.
  Existing head writes, including Controller leases, renewal, authority cleanup
  and fork activation, may promote a Session; recency is not a commit-only clock.
  The shared list/GET/resumable query does not read immutable conversation nodes
  or aggregate Run history, and adds no activity writes or read repairs. Empty
  or missing heads fall back to Session metadata. Seek cursors and ordering use
  the same full-precision timestamp, with Session ID breaking ties. Static
  directories paginate stably; concurrent activity does not provide a snapshot
  or an exactly-once traversal. Listing may still scan and sort the owner's
  Session directory; it must not scan global conversation history.
- The resumable Session directory is one owner-scoped metadata/head query,
  limited to 20 active or paused Sessions. Its `turn_count` is the current
  canonical head's completed turn, or zero without an established head. Model,
  Git branch and permission mode are metadata hints only. It does not aggregate
  diagnostic events or hydrate workspace artifacts, tools or checkpoints per
  row. Usage/checkpoint counts are zero and detail fields remain empty because
  they are not loaded. The response structure is unchanged; selecting an ID
  still invokes the separate detailed restore and authority checks. Sessions
  with diagnostic or workspace history alone no longer qualify for automatic
  CLI selection based on a positive directory turn count; explicit ID selection
  still reaches detailed restore. Directory hints never authorize execution.
- Optional `agent_events` diagnostics neither authorize nor gate conversation
  admission, settlement or replay. Ordinary root/resumed execution and children
  do not write diagnostic copies during execution or terminal cleanup. Explicit
  root Explain uses the existing bounded ingestion owner; legacy diagnostic
  turn lists can be sparse and are not a conversation authority.
- Context display publication follows canonical terminal settlement in the
  existing tracked cleanup task. Workspace projections no longer block model
  completion; `context_trace_signal` uses the bounded ingestion worker and its
  batching, retry and shutdown drain instead of a synchronous event API
  transaction. Failed canonical settlement does not publish derived context.
- Trace capture and asynchronous ingestion share an all-inserted batch proof:
  exact affected-row count plus distinct, bounded identities avoids rereading
  newly inserted rows. Partial insertion, duplicate identities, replay and
  possible truncation retain owner-scoped hash/write-marker classification.
- The existing asynchronous ingestion worker combines eligible session heads
  into count- and charged-byte-bounded transactions. The aggregate event bound
  or earliest absolute flush deadline triggers dispatch; owner round-robin and
  one in-flight head per session preserve fairness and ordering. One transaction
  uses one shared ingestion permit and connection, retaining foreground pool
  headroom. It inserts event rows together and applies inserted-only counter,
  session-end and causal-edge effects through set-based writes. Session admission
  returns stored row identities; input spelling is not a second equality rule.
  The shared causal-edge writer bounds each statement to 10,922 six-parameter
  rows, preserving parent order across chunks within the caller's transaction.
  All facts and effects commit before durable delivery is acknowledged.
- Cross-session batching couples locks for one bounded database attempt. A
  failed/uncertain batch retains each session's exact retry head; retries use the
  same executor one group at a time. An authoritative session rejection rolls
  back the shared transaction, rejects only that session and retries its peers,
  including during drain. Database failure is not success, and ambiguous commit
  replay still requires canonical payload-hash classification. A batch bound of
  one retains independent-session execution. This writer does not batch the
  synchronous event API or control-plane admission transactions, and fewer SQL
  statements do not imply fewer stored rows or unlimited concurrent executions.
- Poison records should be isolated.
- Invalid records should not block later independent facts.
- Canonical Run lease recovery must preserve execution and effect custody without a derived slot or reclamation clock.
- Run-event append checks persisted idempotency identities in bounded windows
  (64 keys, 16 KiB of key bytes; an indivisible key is queried alone), under
  the existing owner/session/run transaction. Database column equality maps
  matches to input ordinals; Rust does not normalize persisted identities.
  Conflicting immutable payloads abort the entire batch, including across
  windows. Unkeyed events remain distinct. This reduces preflight round trips,
  not retained event rows or payload bytes; exact commit reconciliation retains
  its existing canonical owner.
- Run mutations retain the deletion-fence → Session → Run
  lock order. A caller's exact-owner/session/run locking read also establishes
  existence; it does not need a separate existence query in that transaction.
  Canonical owner-backed appends use their exact-session generation/lease
  UPDATE as the run fence; appends without execution authority still require
  explicit run-existence admission. Generic event appends retain the same
  locked metadata reader but omit the unused checkpoint body. These changes
  reduce SQL exchanges and returned bytes, not retained data or durability.
- Synchronous event creation uses the database's insert receipt for generated
  fields instead of reading the inserted row again. Session admission retains
  the same durable deletion fence.
- Run status snapshots omit checkpoint bodies and read their canonical binding
  and accounting facts in one bounded event query after the metadata lookup.
  A narrow type/index aggregate selects the earliest event of each binding type
  and the latest finalized fact, or latest finished fact only when none exists;
  the selected positions then join back to their owner-scoped payloads.
  At most four payloads are returned. Selection precedes decoding, so corruption
  of a selected fact remains an error rather than authorizing fallback. This is
  a read optimization, not a cache, new authority, retention change, or atomic
  snapshot across the two reads.
- Data deletion must propagate to derived artifacts.
- Decision audits and skill selections acquire canonical non-lazy session
  admission in the same transaction as INSERT. Decision reference checks and
  receipt decoding complete before commit; a receipt failure rolls back the
  insert. Skill catalog resolution precedes BEGIN and the first selected
  skill's resolved version is bound in INSERT, retaining the supplied version
  when unresolved. Neither path allocates sequences or changes event counters;
  an empty skill hook performs no database I/O. Their checked-out connection is
  released only after completed commit or rollback; cancellation closes that
  checkout. A lost commit acknowledgement still has an unknown outcome.

## Versioning

Versioning is used for reproducibility and experimentation, not as a substitute for audit facts.

A reconstructable decision needs:

- prompt/context version;
- memory snapshot or references;
- provider decision facts;
- transcript and trace facts;
- model and parameter metadata.

## Agent event retention

Agent events must have explicit retention class.

Suggested retention classes:

| Class | Examples | Policy |
| --- | --- | --- |
| control_audit | permission, provider decision, run transition | account/audit policy. |
| trace_default | tool lifecycle, retry/cache/sync facts | diagnosis window, then archive/compact. |
| quality_signal | tool quality, eval labels | learning/eval policy after redaction. |
| debug_ref | debug artifact references | follows debug bundle TTL. |
| ephemeral_metric | high-volume counters | aggregate then expire. |

Missing retention class should fail safe by applying a bounded default, not infinite retention.

## Poison and quarantine storage

Invalid or conflicting records should move to quarantine with:

```text
quarantine_id
source
session_id
run_id
event_id
payload_hash
reason
raw_ref_or_summary
repair_options
created_at
expires_at
```

Quarantine must be observable and repairable. It must not block independent valid facts.

## Archival and deletion

Archival should preserve allowed metadata while removing or redacting payloads according to policy. Deletion must propagate to:

- transcript-derived memory;
- learning datasets;
- debug bundles;
- artifact manifests;
- eval cases that include private payloads.

Automatic context compaction can reuse the admitted canonical manifest when
the exact prior context remains readable and all uncommitted messages stay in
the continuation. When compaction removes history without an eligible durable
source, it stores an immutable `context_history_v1` session artifact under the
existing `session_transcript` reference. Server introspect returns bounded
UTF-8 windows from the authorized source.

For an idle Server-backed Session, `/session save` in the TUI or
`astra session save-continuation SESSION_ID`
can publish a compact continuation without creating a Run or copying history
events. The next device uses the same Session ID and the existing resume API.
Saving reads and summarizes up to 4 MiB of the currently committed generation.
The actual serialized public transcript must also fit the 4 MiB read limit.
The new generation must fit in 256 KiB while retaining protected context and
complete tool pairs. If it cannot fit, or the Session starts work before
publication, the save leaves its current continuation unchanged.

The replacement keeps the completed-turn number and references the original
manifest. Exact prior public context remains available through the authorized
`introspect` history handle. Other trace and reflection evidence stays with its
existing owners. Active forks can resolve inherited manifest handles through
their retained fork pins and replacement history. The reader verifies
replacement edges in fixed-size metadata batches before opening the evidence
body. This action saves idle,
committed Context.

The unused `storage::delete_agent_event_edges_for_owned_event_ids` source API
is retired. Event deletion keeps edge removal in the existing owner-scoped
transaction, and session deletion retains bounded owner/session cleanup.

The durable run retry counter is retired from the fresh schema and Rust record.
Verification retries retain their `retry_of` and `retry_scope` lineage; recovery
generations and provider-attempt retry accounting remain separate authorities.

## Agent request observations

Ordinary agent model requests and their auxiliary summaries reuse Run execution
authority. Wire identity, dispatch, terminal and usage observations live in the
request and feed existing trace projections. A model attempt is not a second
persistent task. Root startup and cleanup do not load or retire provider-attempt
WALs. Explicit handoff checkpoints carry the complete verified continuation;
Run/Context commits and tool-side-effect admission retain their durable owners.

Session metadata does not enable full provider request/response persistence.
Ordinary Server chat does not automatically publish `llm_capture` artifacts or
full-exchange local journal records. Explicit artifact publication and optional
trace capture keep their existing owners and do not govern Run completion.

Process failure can discard in-flight model output and diagnostics. An absent
usage observation remains unknown and cannot authorize a side effect or establish
a billing fact. Standalone accounting uses its existing ledger boundary.

### Run and provider usage queries

CLI+Server and Edge+Server keep device diagnostics such as CLI startup timing
and workspace execution evidence at the device. Server-owned turns use the same
Run completion in all three profiles, including Server Only. Hosted trace and
audit use the existing Run, tool and model evidence.

The terminal receipt stores qualified token usage and the logical model-round
count in the same commit as the Run outcome. A finished round can report an
error and may contain multiple physical attempts. For a cohort of completed root
Runs, bind the authorized user and a half-open UTC settlement interval. For
Work-specific cohorts, filter on `work_id` or `work_item_id` in the inner
query. The sample unit remains one Run, including distinct completed retries.
Deploy one Server version per database. The
[Helm upgrade and rollback procedure](../../deployment/kubernetes/README.md#upgrade-and-rollback)
covers changes to the strict receipt format.

```sql
SELECT COUNT(*) AS runs,
       COUNT(tokens) AS runs_with_tokens, SUM(tokens) AS tokens,
       AVG(tokens) AS mean_tokens,
       COUNT(rounds) AS runs_with_rounds, AVG(rounds) AS mean_rounds
FROM (
    SELECT CAST(JSON_UNQUOTE(JSON_EXTRACT(
               terminal_receipt_json, '$.receipt.usage.total_tokens')) AS SIGNED) AS tokens,
           CAST(JSON_UNQUOTE(JSON_EXTRACT(
               terminal_receipt_json, '$.receipt.llm_rounds')) AS SIGNED) AS rounds
    FROM agent_runs
    WHERE user_id = ? AND parent_run_id IS NULL AND status = 'completed'
      AND terminal_at >= ? AND terminal_at < ?
) AS completed_runs;
```

This cohort attributes usage to Run settlement time and reports the coverage
denominator alongside each mean. Provider-attempt time windows have a
different scope. The following query reports the complete reports in the
standalone/background inference ledger, including failed and cancelled attempts,
attributed by attempt start time. Partial and unavailable reports contribute
to the denominator. Ordinary agent-loop calls can lie outside this ledger.

```sql
SELECT COUNT(*) AS attempts,
       COUNT(CASE WHEN usage_status = 'provider_exact' THEN 1 END) AS exact_attempts,
       SUM(CASE WHEN usage_status = 'provider_exact'
                THEN input_tokens + cache_read_tokens
                     + cache_creation_tokens + output_tokens END) AS tokens
FROM inference_provider_attempts
WHERE user_id = ? AND started_at >= ? AND started_at < ?;
```

Query these sources independently. The same invocation can contribute to
multiple evidence surfaces. For TaaS operations, use its committed
[`token_usage_operational_facts`](model-access-and-inference.md) projection.
These queries run on demand outside the conversation hot path.

Schema contract `2026-10-24-v107` retires `run_display_projections`. Fresh schema
creation and Session deletion do not reference it. This retirement predates the v141
upgrade baseline. Startup refuses those older databases without dropping the
table or backfilling a replacement. Runtime display reads
use the captured Run/event watermark and independently read checkpoint metadata;
a newer checkpoint summary during that read is accepted display inconsistency,
never execution or resume authority.

Server opening and terminal commits do not synthesize legacy `agent_events`
`user_query`/`llm_response` roots, including in Explain mode. Explain captures
optional runtime diagnostics; it does not create another conversation ledger.
Conversation history and resume use canonical Context and raw transcript, and
execution/usage use Run. Audit turn views over explicitly ingested client roots
can therefore be empty for Server-only sessions; they do not certify whether a
conversation or execution occurred.

The immutable Run opening uses two canonical `LONGTEXT` columns on its
`agent_run_openings` row: `opening_events_json` holds admission facts and
`opening_context_json` holds the original input and an optional admitted Context
base. Root and delegated Runs use the same input carrier. Generic creation
recaptures admission facts, preserves exact input (including an empty string),
and rejects prebound Context authority; only the Root creation transaction may
bind its captured Context grant. An input alone never authorizes Context access
or skips the existing binding checks. The opening uses one v2 schema and hash
framing, with no historical-data conversion or old-format read path.
Each part is stored once, in the same Run creation transaction. One opening hash covers
the complete logical value, with an aggregate 8 MiB UTF-8 limit including JSON
framing. Status, observation and opening replay read the event column directly;
they do not extract it from a large Context document. Compact metadata reads
explicitly omit both bodies and cannot prove full opening identity. Full reads
reject partial, malformed or hash-mismatched parts. Opening frames retain their
logical cursors without separate event-row writes; late binding and control
facts remain in their existing event owner.

Schema contract `2026-10-24-v108` makes non-null raw transcript source identity
unique within `(user_id, session_id)` using the database column collation. NULL
source identities remain available for imported history. Startup rejects a
non-unique replacement for this constraint. This fresh-schema prerequisite does
not authorize a Run or replace generic immutable-content validation; admitted
Run writes can omit source membership probes only after their complete opening
and terminal authority path is installed.


## Canonical Context content storage

Each immutable `conversation_manifest_nodes` row stores small `manifest_json`
metadata and one non-null `content_json LONGTEXT` containing only that node's
ordered message segments. Existing ordered segment hashes bind the body; no
second hash or mutable projection is stored. Ordinary append writes this turn's
content and advances the existing head in the same transaction. Fork prefixes
and pins continue to share their parent's rows. Repeated content in different
nodes is stored independently, so cross-node content deduplication is retired.

Nodes use the existing scope, compaction generation and conversation sequence
as their physical primary key. Range reads therefore visit only the captured
generation and sequence interval. The existing manifest hash binds the complete
scope and coordinates and has one unique index. Hash-only reads select that
index explicitly while retaining scope predicates; known-coordinate proofs use
the full primary key. These two access paths replace four redundant secondary
indexes without changing any cursor, authority or wire contract.

Common preparation limits a commit to 256 segments, 8 MiB per segment and
32 MiB for the encoded content frame, including JSON framing. Encoding happens
before the transaction. A post-inference resource failure preserves the full
answer, usage and effect disposition in the existing failed Run terminal while
leaving Context unchanged; it never claims success or retries an effect.
Integrity and authority failures retain their distinct rejection paths.

Full reads validate metadata, indexed coordinates and each ordered content
reference. Inherited reads follow the retained fork records, including deleted
ancestors, and enforce captured generation/sequence bounds before reading a body.
Metadata-only attach, fork and delta reads omit the body. Cold ACK
verification reads the exact immutable node, independently of a newer head.
Node deletion removes its body under the existing head/pin/lineage rules.
There are no separate segment or manifest-reference tables, upload staging,
background orphan-body cleanup, historical conversion or old-layout readers.
The non-frozen `segments:batchGet` transport takes a `manifest_root` locator;
standalone `segments:upload` is retired. Frozen MOI wire contracts remain intact.
These per-node bounds do not bound the size of a fully materialized Context.

## Ordinary conversation admission and finish

The model-facing `session` tool exposes configuration and sleep only. Its
optional global history paging, search and around-item actions are retired,
together with their database reader and CLI tool variants. Local CLI journal
commands and authenticated Run reads retain their existing owners.

Existing Server sessions are authenticated and checked for current status in
transactional Run admission. They do not require a preceding display-record
read. New-session quota creation and provider-authorized session resolution keep
their own boundaries. Unbound ordinary requests require binding absence during
canonical Context capture; bound sessions require explicit execution selection.

A new ordinary conversation does not automatically discover personal skills,
the skill catalog, Work bindings, pending Work operations or legacy plans.
Explicit skill selection, authenticated restrictions, explicit Work and recovered
operations still use their canonical owners. The new-Run opening ACK initializes
already-existing guidance and permission observers at its exact empty-control
frontier; a later wake remains pending and recovery hydrates actual history.
Cross-pod quiet startup uses the existing watcher cadence rather than another
synchronous control scan.

Opening and final persistence each use a short transaction. Model requests,
tool execution, history materialization and optional cleanup do not run while
those transactions hold Session locks. Final outcome, canonical Context and raw
conversation commit together so a completed response is available to the next
turn. Optional traces use the bounded asynchronous ingestion owner and its
shutdown drain. Moving work to that owner does not remove it from SQL budgets.

Only observations resolved against the selected canonical builtin implementation
can omit invocation custody. Agent action semantics have one owner in
`astra-turn-types`: `agent list` observes the in-memory child snapshot and does
not consume delivery or require a receive inbox. Argument validation, permission,
capability, cancellation and output governance still apply, including failures.
Other agent actions, provider/Runner calls and actual external effects retain
canonical prepare/dispatch/outcome custody. Public names and provider-authored
readonly metadata cannot grant observation authority.

The receive inbox is opened only for an executable invocation requiring it.
Observation-only turns do not start mailbox polling or cleanup. For a genuinely
used inbox, release transfers ownership immediately into the messaging owner's
existing cancellation-safe exact-token task. Its completion is tracked by the
application drain; final conversation persistence does not await its SQL. Pending
messages and ambiguous delivery custody are retained by that owner.

The public SQL-budget fixture measures the entire request, including BEGIN,
COMMIT and the application's post-stream drain. With an existing authenticated
Session and a scripted provider, a short ordinary turn uses 15 statements with
an empty Context and 17 with retained Context, in two transactions. One or three
readonly discovery/agent-list rounds add no framework statements. Holding the
provider until the real control watcher polls adds one observation statement;
it does not trigger redundant permission or input reads. These are measured
fixture counts, not a zero-SQL guarantee for new Session creation, approval,
remote tools, effects, recovery or opt-in Explain diagnostics.

Remaining historical reads are explicit limitations. Admission checks actual
Run status, live owners and unresolved tool custody under the existing fences;
the raw transcript writer still allocates its Session sequence with MAX. On
MatrixOne 4.2.5, a tenant-prefix predicate can bypass a selective secondary
index, including a forced index (matrixorigin/matrixone#31046). A generated-key
workaround was rejected because interleaved-history testing still scanned base
rows when its index returned nothing. No generated occupancy fields, new owner
state or transcript counters are added to mask that behavior. The current
schema therefore retains the existing admission and raw-history owners; this
PR does not claim all remaining queries have history-independent cost.

## Retired authoring and adaptation state

Fresh schema contract `2026-10-31-v117` removes `agent_agents`,
`user_skill_sources`, `user_skill_versions`, `session_state_items` and
`model_router_deployments`, and removes the state-item artifact pin counter.
Executable AgentBindings, Skills, Work graphs, explicit Memory, canonical Run
and Context records remain with their existing owners. Session state reads no
longer aggregate state-item summaries or user-anchor projections. Platform
snapshot reads no longer query the Agent configuration catalog. Configured Auto
routing no longer queries a deployment registry.

The existing bootstrap contract rejects earlier database versions before Server
state, listeners or sweepers start. This is a fresh-database cutover, with no
migration or compatibility path. It does not transfer existing users, Sessions,
Runs, Work or artifacts. Keep old databases and backups separate; stop old pods
and settle in-flight custody/effects before switching deployments. Never point
the new retention sweeper at an unbootstrapped old pool: direct library helpers
are not Server startup and do not perform contract admission themselves.

Artifact retention keeps citation counters and durable reference edges. The
retired `state_item` reference kind is rejected; retained kinds continue to pin
payloads until their owning lifecycle releases them.


## Tool invocation persistence cost

Fresh schema contract `2026-11-01-v118` removes the unused invocation ledger
`created_at`, `updated_at` and timestamp index. Lease deadlines, custody indexes,
archive retention and the maintenance cursor keep their existing owners. This
uses the existing fresh-database contract check; there is no migration path.

Cache completion returns the stored record directly from its conditional update.
Its predicate guarantees an absent lease and owner, so its returned epoch is
null. Dispatch and completion retain their authoritative post-update reads and
database-side epoch conversion, including non-UTC sessions. Heartbeats renew
only the database-clock lease without reading result JSON; state, owner, lease
and certainty predicates remain enforced. Decision and outcome validation stays
at admission, completion and replay; a heartbeat grants no new dispatch authority.
Failed updates still read the authoritative state for owner/state errors, and
receipts are usable only after commit. The full-identity completion lock and
lost-acknowledgement recovery remain mandatory.

Terminal compaction still commits at most 32 records and 4 MiB per chunk.
Artifact reachability transfers in bounded pages of 128 observed edges; shared
artifacts keep their references and retention deadlines. The selected full
identities are deleted together only if the deleted count matches the archive.
Unknown effects remain hot. Archive key ranges are candidate indexes: a late
settlement can overlap an earlier range. Replay validates candidate artifacts
and full identities, rejecting duplicate exact identities or unavailable
candidate evidence. No user-facing execution or recovery capability is retired.

Fresh schema contract `2026-11-27-v127` keeps a fork's prepare reason and
terminal status in its owner-scoped `session_forks` manifest. Creation and
terminal transition times remain on that row. Forks have at most one terminal
transition, so the separate full-manifest transition copies and their writes
are retired. This retains the fork facts needed for recovery and inspection,
but not an independent historical copy for diagnosing later row corruption.
The previous schema is rejected without rewriting it; deploy against a fresh
schema.

Fresh schema contract `2026-11-20-v126` records the validated Run owner, tool
name and exact request digest in the Edge dispatch row. A new admission
commits with one insert. Only duplicate admission locks and reads the existing
row. The relay stores up to 4 MiB of lossless request text while a request is
pending and clears it atomically on claim or terminal settlement. Direct
dispatch has no stored request body. Exact replay and recovery still return
the complete result. Deploy against a fresh schema.

Relay claims retain up to 50 pending dispatches in FIFO order. Each retained
request owns its share of the process buffer budget through delivery. A
capacity-limited suffix stays pending. Active callbacks retain their results.
HTTP callbacks redact output and structured fields before storage. The
canonical projection remains stable across Server versions so retries of
already stored results still match. Consumed in-memory callbacks retain fixed
key and content digests for idempotent acknowledgement.

Fresh schema contract `2026-11-19-v125` orders physical Run events by
`(user_id, run_id, event_idx)` in the primary key so replay windows seek bounded
ranges in MatrixOne. The existing owner and physical event ID remain unique
for receipt reconciliation and audit reads. Appends retain their current
transactions and index count. Deploy the Server against a fresh schema;
startup rejects the previous layout and does not rewrite an existing database.

Fresh schema contract `2026-11-10-v124` adds a guidance event watermark to the
existing Run row. User-intent commits update it in the same transaction as the
event; existing batched control reads carry it without another query. Deploy
all writers against a fresh schema together; the previous schema and mixed
old/new writers are not supported.

Fresh schema contract `2026-11-09-v123` stores Edge dispatch requests as
lossless text, preserving the serialized payload used for admission and relay
delivery. Existing databases must make an explicit data and deployment decision;
the fresh-schema contract does not migrate them automatically.

Fresh schema contract `2026-11-08-v122` replaces the Edge dispatch index with
a status-leading index that can observe pending work without reading retained
completed history. It follows the fresh-database contract below; it does not
automatically migrate the previous index shape.

Fresh schema contract `2026-11-05-v121` adds the declared Responses reasoning
history policy to the existing personal model row. It rejects earlier databases under the existing
fresh-database contract; no implicit migration runs. Operators must make an
explicit data and deployment decision before moving an existing database.

Personal API-key and connection model fields are declared together in the canonical
`user_llm_models` CREATE. Startup checks their types, nullability and declaration
fingerprint on both completed and interrupted bootstrap paths; it rejects drift
without provider-specific ALTER or legacy-row migration.
