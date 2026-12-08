# Capability provider runtime

> Status: target design contract.
> Last updated: 2026-11-25.

This document defines Astra's protocol-independent provider, tool identity,
discovery snapshot, invocation, and typed outcome contracts. It is a detailed
sub-contract of [capability-system.md](capability-system.md).

The current implementation does not yet satisfy every requirement here. Active
implementation phases and findings are tracked outside canonical design docs.

## Ownership

This document owns:

- provider adapter and discovery snapshot boundaries;
- stable internal capability/tool identity;
- resolved descriptor and model projection separation;
- provider-claim provenance and semantic resolution;
- per-invocation policy inputs and identity;
- provider dispatch certainty and typed call outcomes;
- the boundary between invocation deduplication, semantic result caching, and
  prompt caching;
- cross-provider conformance and unhappy-path invariants.

It does not own:

- detailed permission rules, owned by
  [safety-and-permissions.md](safety-and-permissions.md);
- provider selection and fallback priority, owned by
  [capability-system.md](capability-system.md);
- session/run recovery policy, owned by
  [runtime-lifecycle.md](runtime-lifecycle.md) and
  [durable-agent-runs.md](durable-agent-runs.md);
- prompt construction and cache placement, owned by
  [prompt-lifecycle.md](prompt-lifecycle.md);
- artifact retention and debug bundles, owned by
  [artifacts-and-debug-bundles.md](artifacts-and-debug-bundles.md);
- runtime authority, owned by
  [edge-runtime-tool-boundary.md](edge-runtime-tool-boundary.md).

## Core contract

```text
provider adapter → lossless discovery snapshot
        ↓ validate, normalize, and content-address
resolved provider snapshot + internal identity/descriptor
        ├─ deterministic model/context projection
        └─ per-invocation policy resolution
                         ↓
                durable invocation ledger
                         ↓
                  provider execution
                         ↓
                  typed result envelope
```

Projection, admission, permission, scheduling, execution, retry, caching,
recording, resume, replay, and diagnostics must refer to the same resolved
descriptor and provider decision.

Static and dynamic describe how a declaration enters Astra. They do not create
different execution semantics.

## Model-issued invocation identity

The shared Server host accepts a selected model response once, before tool
admission. After validating every provider call ID, it derives a 64-character
canonical ID from the owner, Session, Run, turn chain, logical loop round and
original ID using a domain-separated SHA-256 tuple. A later round reusing a
provider ID is a new invocation; replay uses the stored canonical identity.
Physical inference retries and optional observation counters do not define it.

Execution, approvals, callbacks, result artifacts, receipts, journal records and
trace/transcript evidence all retain their existing single canonical-ID path.
Native runtime-owned calls retain their own IDs. Accepted assistant calls retain
one bounded original-ID metadata field solely for provider-history projection.
The existing request adapter restores original assistant/tool pairing and removes
that field before serializing any provider protocol. Public tool events omit it.
It grants no execution authority and is not a replay alias or a separate store.

Provider-history ID restoration includes structural tool-result blocks created by
cache annotation. Their output and cache markers survive native wire conversion;
result payload data and unowned IDs are not rewritten.

## First principles

### Astra owns semantics; protocols supply evidence

External protocols, local registries, and Edge runtimes supply declarations,
claims, and call outcomes. Astra owns identity, trust, admission, policy,
durability, projection, and recovery.

A provider field may inform policy. It does not become policy merely because it
arrived on the wire.

### Identity precedes naming and projection

Internal identity is the provider binding plus native capability identity. An
exact descriptor version identifies the declaration Astra resolved.

Public tool names, model schemas, prompt order, and client labels are
deterministic projections. They are not durable execution or replay keys.

Deferred selection records learned contract knowledge, not a permanent lease on
an executor process. Before a new model request, an already resolved selection
may bind to the current admitted provider when its compact selection digest,
native tool identity, and provider descriptor version are unchanged. A missing
descriptor, changed contract, hidden capability, or unavailable provider cannot
be repaired from a name alone. After that request's projection, provider changes
must still fail invocation admission and durable dispatch; post-response policy
refresh must not rebind selected execution identities. Resident schema bytes and
durable invocation/replay keys are unaffected by this request-bound revalidation.

Semantic topology settlement must not rewrite a deferred declaration's action
schema after `tool_search` has issued its selection digest in that request.
Keep discovery contract identity stable and enforce the settled topology at
invocation admission. A discoverable `agent_fanout.start` does not authorize
parallel execution: serial admission permits only an exact one-slot fanout,
and an authoritative parallel admission rejects a direct single-agent substitute.
Capability and provider restrictions continue to apply independently.

Each synchronous tool-admission boundary shares one local catalog/policy/provider
projection across its batch. It is discarded before approval waits. Durable
dispatch re-reads current policy and offer identity under the existing policy
read leases; request visibility or approval never authorizes a stale offer.


### One fact source

Visibility and execution must originate from the same resolved provider
snapshot. Independent name lists, effect maps, routing maps, and cache maps are
semantic shadow systems and are forbidden.

### Effect, idempotency, and invocation identity are orthogonal

- Effect describes which state or authority domain a call may affect.
- Idempotency describes whether replaying an operation is semantically safe.
- Invocation identity describes whether two deliveries are the same logical
  call.

Equal names and arguments do not imply equal invocation identity. A pure read
may become stale, an idempotent write may still require permission, and an
external mutation may be intentionally repeated.

### Failure is typed and scoped

Provider tool failure, rejection, transport failure, protocol failure, and
ambiguous dispatch are different outcomes. They must not be rediscovered from
human-readable strings.

A malformed tool should be isolated at the smallest safe boundary. A local
declaration error must not silently disable unrelated provider capabilities.

A model-selection or reasoning-level refusal rejects that invocation, not a
healthy provider. Withdraw capacity only for provider readiness, transport,
protocol, or authority failures established at their owning boundary.

Built-in and provider tools share argument checks before invocation. Required
string data can be blank if a matching schema branch declares `minLength: 0`.
File content and replacement text use that contract. Required control strings
remain nonblank. A rejected blank is reconsidered only if its field or array
item declares the opt-in. Preflight checks the constraints it encounters while
validating the submitted arguments and their enclosing schema branches. For
numeric bounds, it reuses the range checks when both operands are stored as
JSON integers within ±2⁵³. The usual argument checks still apply to
previously accepted inputs, including optional blank data. Replacement
anchors must include non-whitespace text.

### Optimizations never become authority

Prompt caching, semantic read-result caching, batching, and compaction may
change latency or cost. They must not grant authority, fabricate success,
collapse distinct intent, or determine whether a session can continue.

## Plane ownership

| Plane | Owns | Must not own |
| --- | --- | --- |
| Provider adapter | Protocol/auth transport, lossless discovery decoding, native call encoding/decoding | Astra permission, retry, cache, prompt, or result policy |
| Resolution | Immutable provider snapshot, internal identity, normalized claims, schema/version validation | Per-call mutable state |
| Decision | Admission, permission, concurrency, retry, cache, route, projection policy | Provider-specific parsing |
| Execution/durability | Invocation state machine, dispatch, typed outcome, reconciliation | Model/client presentation conventions |
| Context/projection | Public aliases, model schemas, prompt-cache zones, resource/result projections | Execution truth |
| Observation | Decision/outcome lineage, cost, cache and degraded facts | Alternate control flow or silent recovery |

Dependencies flow downward. Adapters provide declarations and typed outcomes;
they do not call back into core policy. Projection consumes resolved facts and
never becomes the source used for execution.

## Provider adapters and typed facets

General infrastructure does not mean one untyped
`execute(Value) -> Value` interface. Identity, binding, snapshotting,
provenance, health, and diagnostics are shared. Tools, resources, skills,
prompts, and models retain typed facets where lifecycle and safety differ.

Conceptually:

```rust
trait ProviderAdapter {
    async fn discover(&self, binding: &ProviderBinding)
        -> Result<ProviderDiscoverySnapshot, ProviderError>;
}

trait ToolExecutionAdapter: ProviderAdapter {
    async fn execute(&self, invocation: &ProviderInvocation)
        -> Result<ProviderCallOutcome, ProviderError>;
}

trait ResourceAccessAdapter: ProviderAdapter {
    async fn list_resources(&self, query: &ResourceQuery)
        -> Result<ResourcePage, ProviderError>;
    async fn read_resource(&self, request: &ResourceReadRequest)
        -> Result<ProviderResourceOutcome, ProviderError>;
}
```

A provider may implement one or several facets. The resolved provider snapshot
composes them without erasing their types.

Registered callback endpoint URLs must be absolute HTTP(S) URLs with a host
and without userinfo or fragments. Query strings are opaque transport data:
Astra preserves the complete endpoint URL for live discovery, frozen discovery
snapshots, and subsequent invocations without assigning semantics to query
parameter names or values.

Adapters must:

- preserve relevant protocol declarations and typed outcomes;
- redact credentials from errors, traces, and persistent projections;
- attach source/protocol provenance to claims;
- expose capability/version changes deterministically;
- distinguish acknowledged tool failure from protocol/transport failure;
- report execution dispatch certainty when a call fails outside an
  acknowledged tool result.

Adapters must not:

- decide approval, retry, semantic caching, batching, or prompt placement;
- convert missing claims into optimistic semantics;
- turn execution errors into success-shaped output;
- silently route through a different provider;
- use a model-facing alias as native identity.

## Discovery and resolution

### Lossless discovery snapshot

```rust
struct ProviderDiscoverySnapshot {
    provider_identity: ProviderIdentity,
    binding_ref: ProviderBindingRef,
    protocol_capabilities: ProtocolCapabilities,
    tool_declarations: Vec<ProviderToolDeclaration>,
    resource_declarations: Vec<ProviderResourceDeclaration>,
    content_hash: String,
}
```

The snapshot contains decoded declarations and claim provenance, not final
Astra policy. Credentials and transport secrets are references owned by the
binding layer, never snapshot content.

Snapshot construction must:

- reject empty provider, binding, and native identities;
- canonicalize schema/object serialization;
- sort by stable internal identity, never discovery response or hash-map order;
- reject duplicate native identities within one binding;
- preserve optional versus explicitly false claims;
- derive versions/hashes from semantic content, not timestamps or process IDs;
- exclude volatile health samples and call statistics from descriptor hashes.

### Authenticated local-runtime discovery

Runtime advertisements use schema version 2 and carry an explicit
`provider_discovery` array, including an empty array when no dynamic provider is
declared. Missing discovery is not inferred from public tool schemas. Local
snapshots use the `cli-local` discovery protocol, the authenticated executor as
provider identity, and the materialization/root physical identity as binding.

WebSocket and chat admission decode the advertisement through the shared
runtime-env version-first decoder. An unsupported integer `schema_version` is
reported before decoding version-specific required fields. Chat admission
returns HTTP 409 with `edge_capability_schema_unsupported` and a version-aware
message directing users to install a matching CLI/Edge version and upgrade
outdated clients; WebSocket admission reports the same version mismatch.
Current-schema payloads still require all fields, including `provider_discovery`.
This does not admit older schemas, default missing discovery, or add validation
to REST registration. A compatible client release remains necessary to use a
server that requires a newer schema.

Server admission resolves the selected authenticated registration through the
same conservative resolver as other providers and installs one combined policy
index. Authentication proves provenance, not claim trust or permission. Recovery
retains the admitted snapshot through the existing checkpoint; current dispatch
must still reject a changed descriptor, capability or materialization.

The qualified `astra.runtimeRequirements` extension declares an executable and
a bounded set of runtime read dependencies. It does not grant access. A frozen
execution ceiling limits workspace, network and runtime reads; local approval
and sensitive-path denials still apply independently. The current ceiling cannot
represent restricted filesystem allowlists or stronger isolation guarantees and
must reject them rather than project them into unrestricted workspace reads.

CLI runtime dependency admission reads the existing session permission writer
through an immutable subscription. Requests carry the canonical session
attachment epoch; reset, rebind or writer closure invalidates retained policy.
One invocation-scoped approval covers the frozen dependency set, with every
dependency checked again after policy changes and before dispatch. An automatic
policy release is not recorded as a user approval. The existing TUI approval
queue is reused; mode-only queue reevaluation cannot authorize this bundle.
Remembered dependency grants require acknowledgement from that same permission
writer and are not currently supported by this admission path.

These contracts do not imply that a particular external collaborator is ready
for end-user use; its production entrypoint and complete journey need separate
verification.

### Provider claims

Claims retain their origin:

```rust
struct ProviderClaim<T> {
    value: T,
    source: ProviderClaimSource,
}

struct ProviderToolClaims {
    read_only: Option<ProviderClaim<bool>>,
    destructive: Option<ProviderClaim<bool>>,
    idempotent: Option<ProviderClaim<bool>>,
    open_world: Option<ProviderClaim<bool>>,
    parallelizable: Option<ProviderClaim<bool>>,
}
```

Trust is assigned by Astra's resolver from binding authority, protocol,
deployment, policy, and source provenance. An adapter cannot declare its own
claims trusted.

Missing claims remain missing. Unknown extension values are not coerced to a
known class. Contradictory claims produce an explicit malformed or conservative
resolution according to policy, with a diagnostic attached to the affected
descriptor.

### Resolved provider snapshot

One resolver transforms discovery into a content-addressed
`ResolvedProviderSnapshot`. It owns:

- validated internal identities;
- normalized declarations and schema hashes;
- claim trust and resolution reasons;
- semantic baselines;
- deterministic model/client alias projection;
- provider/binding/route references;
- admission and degraded facts.

No provider adapter constructs final permission, retry, or cache policy.

## Tool identity and descriptor references

```rust
struct ToolIdentity {
    provider_binding: ProviderBindingRef,
    native_tool_id: String,
}

struct ResolvedToolDescriptorRef {
    identity: ToolIdentity,
    descriptor_version: String,
}

struct ResolvedToolDescriptor {
    identity: ToolIdentity,
    native_tool_name: String,
    input_schema: Value,
    output_schema: Option<Value>,
    schema_hash: String,
    provider_snapshot: ResolvedProviderSnapshotRef,
    claims: ProviderToolClaims,
    semantic_baseline: ResolvedToolSemantics,
    descriptor_version: String,
}
```

`ToolIdentity` remains stable when a public alias changes. A descriptor version
changes when the declaration or relevant resolved semantics change.

Model-facing projection is separate:

```rust
struct ModelToolProjection {
    public_name: String,
    descriptor: ResolvedToolDescriptorRef,
    model_schema: Value,
}
```

When a model emits a public tool name, Astra resolves it once through the exact
projection snapshot and records the descriptor reference in the invocation.
Permission, execution, retry, recording, resume, and replay never look the tool
up again by a bare name.

Alias collisions must not select an arbitrary route. The affected projection
is deterministically namespaced or rejected before the model can invoke it.

## Semantic baseline and invocation policy

The descriptor stores primitive claims and a resolved semantic baseline with
trust and rationale. Policy is derived again per invocation because arguments,
mode, authority, workspace state, and provider health may matter.

```rust
struct ResolvedInvocationPolicy {
    descriptor: ResolvedToolDescriptorRef,
    provider_decision: ProviderDecisionRef,
    admission: AdmissionStatus,
    route: ToolExecutionRoute,
    classification: ToolClassification,
    approval: ApprovalPolicy,
    concurrency: ConcurrencyPolicy,
    retry: RetryPolicy,
    semantic_cache: SemanticCachePolicy,
    result_projection: ResultProjectionPolicy,
}
```

A trusted optional `parallelizable` claim controls scheduling independently of
effect, approval, idempotency and caching. `true` admits concurrent dispatch;
`false` requires serial dispatch. Absence or insufficient trust preserves the
existing effect-derived baseline (trusted read-only tools parallel, others
serial). Existing `parallel_read_only` snapshots keep their identity and meaning;
explicit opt-in resolves to `parallel` without relabeling a mutating tool.
Enable opt-in declarations only after all resolved-snapshot consumers support
`parallel`; older readers do not recognize that new enum value. Snapshots without
the claim retain their existing wire representation.

Agent Binding MCP carries this capability in the existing tool
`metadata.parallelizable` boolean. Invalid values, including explicit null, are
rejected at discovery. Only the host-authorized binding resolver trusts this
metadata; ordinary MCP hints cannot grant scheduling authority. The same resolver
handles initial inventory and lazy capability descriptions. Older Astra versions
ignore the new metadata and retain their existing serial scheduling for writes.
The runtime's parallel record describes an observed concurrent dispatch batch,
not a guarantee of simultaneous progress inside a provider or across resource
limits. Several calls in one model round do not establish parallel execution and
do not justify coaching the model that parallel execution occurred.

The dispatcher counts permitted, pending Server calls against the remaining
turn budget before executing a batch. Exact matched, already-observed Edge calls
are charged once before any new Server admission, independently of proposal order
or serial/concurrent partitioning; recording them does not charge them again.
Consistent producer evidence that execution never started does not spend a slot;
uncertain outcomes still do. Matching uses the already-validated call identity,
without decoding arguments again or scanning a Server-only round.
Preparation-stage validation and permission rejections do not reserve a slot.
Observed Edge results retain their historical facts even if they exceed the budget.
Execution groups reuse the dispatch action identity: concurrent Server siblings
share a `batch_id`, while serial dispatch boundaries have distinct identities.
The existing transport dispatch facts determine which concurrent candidates
actually entered execution: pre-dispatch schema rejection is not a batch member,
and a lone dispatched sibling is not recorded as parallel. Projections join
members by dispatch identity even when another receipt separates them in record order.
`round` groups model proposals independently of execution ordering. Edge overlap
without execution evidence remains unknown and cannot establish verification
precedence over a same-round workspace mutation. CLI exports and digest JSON
preserve that uncertainty (`parallel: null`) rather than inferring concurrency
from group size. Start offsets and durations are captured around each provider
future, before waiting for siblings or recording results.

Batching, permission, retry, semantic caching, execution, and recording consume
this one object. Derived booleans such as `is_read_only`, `parallelizable`, and
`cacheable` must not be independently recomputed downstream.

Conservative resolution for missing or insufficient metadata is explicit:

```text
effect             = mutating/unknown
idempotency        = non-idempotent
concurrency        = serial
approval           = required according to authority/risk policy
semantic cache     = disabled
diagnostic         = metadata_missing_or_unknown
```

This fallback keeps the capability visible when safe while refusing to invent
stronger guarantees.

## Invocation identity and duplicate control

Three mechanisms are separate:

| Mechanism | Identity | Purpose |
| --- | --- | --- |
| Invocation delivery deduplication | owner/session/run/turn/invocation ID | Prevent duplicate delivery/execution of the same logical call |
| Semantic read-result cache | descriptor + canonical args + freshness context | Optionally reuse a fresh successful pure-read result |
| Repetition/stall policy | sequence of distinct invocation IDs and observations | Detect likely model loops without collapsing user intent |

Semantic near-duplicate detection emits guidance after observing the tool result.
Its former source APIs for pre-execution blocking, context inventories and a
private duplicate-audit buffer are retired. It does not authorize result reuse;
actual invocation replay and journal/trace recording keep their canonical owners.

Prompt caching is a fourth, unrelated optimization owned by prompt lifecycle.
A prompt-cache key is never an invocation or semantic result-cache key.

Equal names and arguments with different invocation IDs are distinct calls.
The same invocation ID across retry/reconnect/resume returns its durable state
or terminal outcome.

In the headless runtime path, the in-process replay cache is restricted to the
same complete owner/session/run/turn-chain/invocation identity. A retry of that
completed invocation reuses its original outcome; a different invocation ID
executes normally even when its tool name and arguments are identical. If the
identity is incomplete, this replay cache is bypassed. The headless path does
not treat a process-local workspace epoch as proof that a prior read result is
fresh: the epoch only scopes within-batch duplicate-call counting, and writes
start a new counting window. A distinct invocation therefore follows the
ordinary execution, audit, and resource-accounting path. This may perform more
normal work than an earlier incorrect cross-invocation short circuit; it is
not a zero-cost optimization claim. Database-cost acceptance must measure the
canonical path and must not be achieved by skipping required accounting.

CLI Edge execution does not keep a second cross-invocation output cache,
argument counter, or provider-round witness. Each new request follows current
permission, workspace, execution, and callback admission. Recursive directory
reads observe the selected workspace afresh; file reads retain the executor's
existing content/freshness and read-before-write tracking. The former sequential
Edge identical-argument cap is retired intentionally; it also did not cover
parallel batches. Native headless batch limits remain local to that dispatcher,
not a guarantee of an equivalent Edge pre-dispatch cap. Existing run deadlines,
round budgets, exact-request callback retry, and unknown-effect custody remain
independent safeguards. Removing this output cache does not change prompt-cache
keys or stable tool schemas.

Semantic read caching requires enough freshness context:

```text
provider decision
tool identity and descriptor/schema version
canonical public arguments hash
workspace/resource/provider revision or ETag
policy/context snapshot version where relevant
```

Only successful typed pure-read outcomes are eligible. Errors, timeouts,
rejections, and unknown outcomes are never cached as success. Reuse is limited
to the current executor, with up to 64 ready entries, 2 MiB of serialized
results and eight in-flight fills. A fill expires after 90 seconds. A slow
read can still return its ordinary tool result after cache admission expires.
A resumed or recreated executor starts with an empty cache and continues to
use the durable ledger for exact invocation replay.

The durable invocation decision freezes cache eligibility and the exact policy
and descriptor versions, but it does not freeze a resource revision as current
truth. Freshness facts are transient evidence and must be resolved again for
every delivery attempt, including resume of an existing `Prepared` invocation.
A restored checkpoint, a serialized cache key, or a process-local mutation
counter is not proof that the current workspace/resource still has the same
revision.

A cache hit may complete a prepared invocation only when the observation's
full key exactly matches the key built from current evidence. Matching only
tool, arguments, and policy is insufficient. A newly executed read may be
published as an observation only when one of these conditions holds:

- the provider executed a conditional read bound to the claimed revision; or
- Astra resolves the same freshness key again after the provider outcome and
  before publication.

If revalidation changes, fails, or becomes unavailable, Astra retains the
durable invocation result but abandons the cache fill. This is an observable
uncached/degraded path, not a tool failure and not a session stop.

Production adapters must negotiate this as one atomic capability, not as
independent cache and transport switches. For the Astra MCP extension:

- a provider-authorized runtime capability descriptor names the exact native
  tools covered by `astra-semantic-read-mcp-v1`; model-facing aliases and
  provider self-declarations cannot grant this authority;
- Astra calls the side-effect-free `astra/semantic-read/prepare` method with
  canonical public arguments and receives raw revision facts plus an opaque
  protocol/token precondition;
- the resulting content-addressed condition is attached to the exact
  `tools/call` request under `_meta.astra.semantic_read_condition`;
- the provider returns `_meta.astra.semantic_read_condition_ack` confirming
  that exact condition. Astra validates and consumes the acknowledgement
  before events or durable result persistence; all other raw provider metadata
  remains non-authoritative and is only represented by a bounded summary.

Malformed evidence, transport failure, missing or mismatched acknowledgement,
and unsupported providers all execute the underlying read uncached. They do
not publish an observation, fabricate freshness, or stop the session. Standard
MCP remains explicitly disabled because its annotations do not define this
conditional revision contract.

Freshness preparation has its own short end-to-end deadline, including response
body consumption, so a cache optimization cannot inherit the provider tool's
execution timeout. Its timeout is side-effect-free and therefore certain. In
contrast, transport failure after a real tool request may have been sent is
`OutcomeUnknown`; an explicit JSON-RPC provider error remains an acknowledged
failure, but does not prove that an effectful tool made no changes. MCP's CLI,
Server, and Agent Binding paths preserve the correlated code and a bounded,
redacted provider message and error data. Oversized JSON fields are clipped or
omitted with an explicit notice; small independent fields are considered before
larger siblings. Structured content is bounded against the existing invocation
metadata contract, leaving room for runtime facts. Array projections keep the
original positions and explicitly mark omitted elements. High-confidence
credential fields are redacted even when their values are numeric. Manageable
JSON text is decoded before projection; if oversized or malformed text cannot be
decoded, a suffix that may conceal a credential is omitted explicitly. JSON
with duplicate object keys is conservatively normalized to its sanitized
last-value view so overwritten values cannot bypass redaction; unrelated
fields remain available. Other text previews retain safe content, including
ordinary log lines.
Model-visible MCP results include both text and structured content when they
differ; truncated structured content is marked. CLI callbacks carry extracted
execution facts rather than unused raw protocol metadata. Partial-effect guidance
is runtime-owned and does not modify the provider result. Invalid parameters are
classified as such; a missing RPC method and unknown provider codes do not imply
a missing tool or resource. An explicitly unknown execution outcome still takes
precedence over retry guidance, regardless of the error code.
Provider text blocks are redacted before they are joined or clipped.

## Durable invocation ledger

```text
Prepared
   │ durable intent recorded
   ▼
Dispatched
   ├──────────────► Succeeded
   ├──────────────► Failed
   ├──────────────► Rejected
   └──────────────► OutcomeUnknown
```

The ledger records:

- owner/session/run/turn/invocation identity;
- exact descriptor and provider decision references;
- canonical arguments hash;
- resolved effect/idempotency policy;
- provider idempotency key, if any;
- state, attempts, timestamps, result/error reference;
- dispatch certainty and reconciliation state.

Execution rules:

- persist `Prepared` before dispatch;
- resolve an existing invocation identity from hot or retained archive
  evidence independently of current run executability, so terminal outcomes
  remain deterministically replayable after closure and resume;
- serialize creation of a new identity with the run closure boundary;
- use a compare-and-set transition so concurrent workers cannot dispatch one
  invocation twice;
- revalidate run executability under the same durable closure lock and
  transaction as `Prepared -> Dispatched`; prior admission is not authority to
  cross the provider boundary after the run closes;
- persist the terminal typed result before exposing durable success;
- retry idempotent work only when the downstream contract makes it safe;
- never retry a non-idempotent call after ambiguous dispatch;
- represent a lost acknowledgement after possible external application as
  `OutcomeUnknown`;
- at an independent execution edge, acquire a separate execution permit and
  persist `Running` in one WAL sync before crossing the local executor
  boundary. The execution generation remains fixed while reconnect may update
  the delivery/ACK generation; restored `Running` becomes `OutcomeUnknown`
  and is never implicitly redispatched;
- keep the independent Edge inbox/outbox crash-safe with a bounded append-only
  WAL and periodic atomic snapshots. Capacity exhaustion is an explicit
  retryable `NotDispatched` admission result, not a fabricated tool outcome;
  the rejection carries bounded journal occupancy/capacity evidence and the
  Edge logs the same structured status;
- every Server-to-Edge path creates or verifies the same durable dispatch row
  before socket delivery. Existing terminal evidence replays without another
  socket send, owner/payload conflicts fail loudly, callers are released only
  after result persistence, and the Edge drops evidence only after the exact
  ACK generation;
- connection and registry cleanup are generation-fenced. Result convergence
  uses one shared bounded batch poller (with same-pod completion wakeup), not
  one independent database polling loop per invocation;
- reconcile terminal runs before archival: zero-attempt `Prepared` becomes a
  typed, non-dispatched run-closure rejection; expired or malformed dispatched
  leases become `OutcomeUnknown`; a valid live dispatch lease remains active
  until completion or expiry;
- scan terminal runs through a durable keyset cursor so a bounded page of
  non-quiescent runs cannot starve later runs after restart or leader change;
- record reconciliation and first-observed active-lease deferral as durable
  owner-scoped events without emitting one warning per maintenance interval;
- reconcile through the provider when supported; otherwise expose uncertainty
  and require an explicit decision.

Without downstream idempotency or reconciliation, Astra cannot guarantee
strict exactly-once external effects across the remote-apply/local-ack crash
window. The product contract must state the achievable guarantee.

## Typed provider and runtime outcomes

An acknowledged provider call has a typed outcome:

```rust
enum ProviderCallOutcome {
    Success(ProviderCallPayload),
    ToolFailure(ProviderCallPayload),
    Rejected(ProviderRejection),
}
```

Provider execution errors outside an acknowledged tool result include dispatch
certainty:

```text
NotDispatched
MayHaveDispatched
```

The runtime maps these facts into its durable outcome state. It does not infer
failure from words such as `error` in output text.
When a tool may have applied an effect but its acknowledgement is lost, the
provider reports `tool_outcome_unknown` with `retryable=false`. Recovery
guidance requires reconciliation of the provider state or invocation receipt
before any new call that could repeat the effect, even if the connection has
already recovered.
An acknowledged JSON-RPC error remains a known failure with its error code and
details; a successful RPC response with `isError=true` remains a tool failure.
CLI result advertisements retain the MCP binding verified at dispatch time.
Connection recovery changes availability for later invocations, not the binding
or uncertainty of the result already being reported.

The runtime result envelope preserves:

```text
invocation and descriptor/provider decision references
typed outcome and error kind
retryability and dispatch certainty
bounded visible summary and structured preview
owner-bound raw artifact reference
content hash and original size
quality and redaction status
duration and cache/replay provenance
```

Large raw results are stored once as owner-bound artifacts when policy permits.
Model, client, trace, and learning surfaces receive bounded projections derived
from the same envelope. A client event limit applies to the entire event, not a
few known fields.

Persisting the required raw result is part of the durable result contract. If
artifact materialization fails after the provider has acknowledged an outcome,
the invocation is recorded as a non-retryable durability failure with
`NotDispatched` false and provider acknowledgement preserved; Astra must not
record a truncated projection as a successful, complete result or retry a
possibly effectful provider call.

Artifact reachability has one durable edge authority. Invocation completion
owns result-artifact edges by invocation identity. Ledger compaction transfers
those edges transactionally to the retained run archive before deleting hot
rows; archive expiry releases every run-owned edge before ordinary artifact GC
may reclaim content. A reference prevents collection while it exists but does
not silently extend or rewrite the artifact's retention policy. Forward and
reverse edge queries must expose exactly which durable owner keeps an artifact
reachable.

Introspect and reflect project, but never control, these durable facts. The
runtime introspect evidence includes hot state counts, non-dispatched closure
rejections, outcome-unknown rows, archive chunks, artifact-reference counts,
reconciliation/deferred events, and compaction cursor progress. Reflect keeps
the lifecycle events in its durable evidence graph even when they are not
children of a context decision.

## MCP gateway transport budget

An authenticated MCP capability descriptor may declare
`metadata.tool_call_timeout_ms`, an integer from 1 through 3,600,000. It bounds
the gateway's tool-invocation response wait (`tools/call` and effectful
capability-source RPCs); the existing default is 120,000 ms.
Malformed explicit declarations fail capability admission before either MCP or
skill discovery starts, with the same error for live and snapshot preparation.

The gateway chooses a budget that covers its admitted operations and terminal
receipts. Astra treats tool arguments as provider-owned data and does not infer
transport deadlines from business-specific arguments. Discovery keeps its
existing budget. Cancellation signals the same protocol exchange and retains a
maximum 120-second settlement wait, even for longer configured calls. Without a
matching terminal response, execution remains outcome-unknown.

## Resource context

A complete provider-resource subsystem must normalize provider resources,
request attachments, catalog files, and authoring resources into a typed,
versioned, owner-scoped resource manifest.

The complete manifest is durable and addressable. Prompt projection is bounded
by aggregate encoded-byte/token budget and includes manifest identity, version,
hash, counts, deterministic entries, `has_more`, and a list/search/read path.

This avoids both failure extremes:

- silent truncation that loses resource identity;
- unbounded request-controlled prompt growth.

Replay records the exact manifest and projected entry set the model saw.

That target contract must not be simulated by an in-memory helper. The current
production boundary is narrower and is named accordingly: each LLM attempt
records content-addressed evidence only for governed tool-result artifacts that
actually occur in that attempt. Collection retains at most 64 valid unique
entries and records observed, omitted, and invalid counts; one malformed or
overflowing reference never discards the other evidence. The evidence is
stored inline with the context manifest and does not publish a fake locator,
page, search, or read API. A general resource manifest becomes real only when
ingestion, durable lookup, authorization, paging, and prompt projection share
one production authority.

## Local session fork boundary

A local fork is not a portable session snapshot. Fork creation freezes
immutable transcript, workspace, and eligible checkpoint bytes, records their
canonical local paths and hashes in a content-addressed fork-basis evidence
file, and verifies both the frozen bytes and active child files before the
child can be activated. Task, artifact, invocation, and memory dimensions stay
explicit gaps until they have real immutable materialization semantics. Task
copying is a post-basis child-state transition, not evidence that task state was
part of the fork cursor.

This local evidence is owned by the session-fork domain, not the edge/cloud
sync wire protocol. Cross-machine synchronization or migration requires a
separate portable manifest, common as-of transaction, transfer/materialization
consumer, and restore verification; local paths and explicit gaps must never be
presented as that capability.

## Prompt-cache interaction

Prompt caching is derived from deterministic context/tool projection and never
controls capability semantics.

- always-load schemas form a canonical stable prefix;
- dynamic/deferred schemas form a deterministic controlled tail;
- current resource projections, health, task state, counters, memory,
  reflection, and tool evidence remain volatile;
- real prompt, policy, authorization, descriptor, schema, or serialization
  changes invalidate the affected cache region;
- cache unsupported, miss, or write failure changes cost/latency only;
- provider fallback rebuilds the provider-native request and never reuses an
  incompatible cache identity.

See [prompt-lifecycle.md](prompt-lifecycle.md) for cache boundary and provider
serialization details.

## Failure containment

| Failure | Required behavior |
| --- | --- |
| One declaration has malformed metadata/schema | Isolate or conservatively resolve that declaration; keep unrelated valid capabilities |
| Discovery transport/auth/protocol fails | Provider degraded/unavailable with reason; never silent permanent absence |
| Claims missing or contradictory | Explicit conservative/malformed resolution with provenance |
| Tool projected but descriptor/route unavailable | Invalid invariant; block execution and emit decision mismatch |
| Provider returns typed tool error | Record failure; never reuse as successful result |
| Dispatch may have occurred | `OutcomeUnknown`; reconcile or request explicit decision |
| Resource projection exceeds budget | Durable full manifest plus bounded projection/reference |
| Artifact persistence fails for large output | Preserve typed outcome, mark raw evidence unavailable/degraded, keep event bounded |
| Client disconnects | Durable execution continues; reconnect replays durable bounded projections |
| Prompt/result cache unavailable | Continue correct uncached execution and expose cache state |

Fallback is never silent. A fallback provider requires a new observable
provider decision and must preserve the requested authority and result
contract.

## Observability

Trace, introspection, and durable audit must expose, with redaction:

```text
provider identity, binding and snapshot version/hash
internal tool identity and descriptor version/hash
public projection alias and projection snapshot
claim sources, trust and semantic resolution reason
provider decision and resolved invocation policy
invocation identity, ledger state and attempt
dispatch certainty and reconciliation state
typed outcome/error and result/artifact references
prompt/result cache state and invalidation reason
degraded, quarantine and fallback facts
```

Observation records decisions and outcomes. It must not implement alternate
fallback, retry, or cache control flow.

Provider-owned child selection uses the authenticated directory already supplied
to the model. Human references are interpreted against its provider/model names;
execution still requires exact selectors. Registration transport is distinct from
the native protocol. Chat `model_catalog` is not a provider-model directory.
An authorized provider's default execution does not require a model catalog;
resolving an explicit model does.
Child preparation checks exact model selectors and declared aliases against the
same complete catalog in the request-scoped provider policy index, before any
child is launched. Missing catalog evidence or an absent selector rejects the
request without substituting a model. The local adapter still checks current
availability at dispatch; discovery is not a guarantee of future availability.
Unavailable or ambiguous requirements need clarification, not workspace discovery
or substitution. A completed child's inline `result` is usable output; only
explicit artifact/window references require retrieval.

Current-run guidance retains the ordinary agent's character contract. The native
route additionally validates its complete serialized input, including correlation,
before durable acceptance, using the same constructor as physical steering. Invalid
native text produces observable non-delivery feedback and retains existing custody
for settlement; it is not applied or automatically retried as a transport failure.

The supported native collaborator protocol is Codex app-server. Discovery selects
the first verified client in PATH order and publishes only that client's binding;
the ordered installation fingerprint still invalidates discovery on replacement
or precedence changes. Later clients are not probed after selection. Both thread
start and resume replace the complete configured MCP table with an empty table
and disable apps/plugins. No user configuration read, per-server copying or
alternate configuration parser is needed. Rejected thread overrides fail closed.
The same start/resume configuration disables command hooks and clears legacy
notification commands: those automatic commands do not inherit thread permissions.
The admitted network ceiling also governs provider-hosted search. Denial disables
both live and cached search at start/resume; an allowed network preserves the
configured search preference without upgrading it. A failed terminal preserves
a bounded machine error class in the existing native observation and visible
result. Provider messages and details are excluded, and retry notifications do
not establish terminal failure or authorize another physical execution.
Native completion proves settled stage execution, not Astra Work delivery.
Native preparation rejects assigned WorkItems and authoritative checks selected
for its completion phase; advisory and unselected declarations do not block it.
The existing child executor checks the same contract before durable activation.

A pending user
question does not suspend its steering dispatcher: one outstanding steer is
correlated and acknowledged while the existing question decision remains live.
The active turn has one protocol dispatcher. A matching, well-formed `-32600`
steer error conclusively rejects that input without aborting the task. Its durable
source is returned through the existing input settlement owner before later
guidance is delivered. Persistence retries settle that source without another
physical steer; only applied sources enter model context. Refusal does not close
the stage's guidance or mailbox lanes. Internal
or unknown error codes and lost ACKs leave delivery unknown, disable
further steering for that stage, and do not interrupt a healthy task. Malformed
frames or conflicting request/turn identities use ordinary protocol cleanup.
After socket delivery, the invocation retains its original input waiter until
the matching ACK, cancellation, or invocation settlement. A slow ACK alone does
not release that waiter or permit another send. Adapter loss of the ACK channel
is reported explicitly through the same connection and delivery generation.

The native JSON-RPC envelope budget is independent of the retained answer:
up to 4 MiB per frame with one queued frame; the presentation remains at most
64 KiB (or the admitted smaller limit). Complete answers and file diffs can be
larger than their presentation without turning a normal task into transport
failure. Frames beyond the wire budget still fail closed. One item-identified
message buffer replaces completed commentary with the next answer's deltas;
failure preserves that latest partial answer rather than an older completed item.

Native execution intersects the admitted write ceiling with local read-only
restrictions before choosing workspace ownership. Enforced read-only stages can
read the live workspace while another owner writes; this does not establish a
stable snapshot. Opaque writable stages retain the exclusive workspace lease
through descendant settlement. Concurrent writable work requires separately
admitted workspace domains, and a continuing native session is never silently
rebound to a different workspace.
Consumed direct-child results use shared immutable custody for staging and reads.
Fingerprinting streams borrowed data into its digest without copying full output;
the serialized identity is unchanged. This reduces temporary allocation and
read-copy cost, but does not bound cumulative parent-held result bytes.

Native session proof is emitted only after the complete thread and permission
acknowledgement has been validated. Binding that proof from a settled, dispatched
receipt precedes the stage's cancellation or supersession outcome. A missing
binding can be recovered on native continuation using the same confirmation
owner and original action-admission generation. Recovery records receipt history;
it does not renew a lease, clear cancellation or grant execution. Ordinary turns
and association snapshot reads do not perform this repair.
The reporting generation fences the current stage; the binding records its
original hashed action-grant generation. Replaying a terminal receipt after
owner recovery does not attribute the old work to the newer generation.
Confirmation has one bounded settlement attempt. Persistence uncertainty retains
the delivered result and its receipt with an unconfirmed-binding advisory;
contradictory proof still fails closed. Cancellation and supersession keep their
existing outcomes. Continuation repair checks the expected predecessor and its
generation together under the same session/run locks.

SQL failures keep their typed cause through the event INSERT owner; opaque
diagnostic strings cannot authorize binding recovery. Mailbox guidance with an
unknown acknowledgement retains that fact in the invocation receipt and terminal
projection, including receipt replay, independently of the task outcome.

Usage snapshots are observations. Resets, inconsistent lanes and ambiguous
resume baselines make complete stage accounting unknown without interrupting
execution or withdrawing capability. Later snapshots cannot manufacture the
missing stage charge. Null accounting is distinct from measured zero.

Capability refresh uses a requested/completed sequence in the existing delivery
supervisor. Each installation acknowledges only requests captured before that
attempt, after discovery and publication settle. A later request cannot reuse
initial readiness. Turns wait within the existing bounded preparation window;
timeout or owner closure does not prove publication. Admitted work retains its
existing drain and settlement owner while refresh is pending.
A processed conclusive rejection produces correlated `not_adopted` feedback, or
an explicit unconfirmed-feedback outcome; it is not parked for a nonexistent
later agent loop. Unknown delivery is never replayed or inferred from successful
Run completion. Transport queueing is not proof of model adoption or observation.
Durable user-intent application/return remains owned by Run settlement.
The public control endpoint writes only that durable source, not a second mailbox
copy. Its consumer can steer only after its own successful physical dispatch
supplies the exact connection and delivery generation. An accepted ACK transfers
the source to the existing pending-application custody before any persistence
await; retries in that custody only persist application. Replayed applied facts
restore context without steering. Input IDs correlate ACKs; they do not establish
provider deduplication or exactly-once delivery across an ACK/persistence crash.

Persistence retries after an accepted ACK retain the original invocation and
dispatch owner. They record the accepted effect under that execution generation,
including after pause or cancellation; they cannot resume work, supersede a newer
objective, or authorize another provider action. Completion retains the existing
dispatch custody for a bounded final application drain. If settlement is still
unconfirmed, existing invocation facts prevent the source from being returned as
safe to resend. The active task itself has no implicit five-minute deadline.
Protocol negotiation and socket queue admission remain bounded;
physical Edge disconnection cancels and settles its owned processes before a new
attachment can admit work. Session context and durable results remain available
for subsequent stages and replay.

Native task lifetime is optional and distinct from per-command and observation
timeouts. Without an explicit work budget, an authenticated selected task keeps
its result subscription until completion, cancellation, disconnect or authority
loss. Explicit absolute/remaining work budgets remain paired and non-renewable.
Bootstrap, protocol handshakes, input ACKs, individual questions and output drain
remain bounded. Result capacity refuses new dispatch rather than evicting an
active waiter; dropping the waiter releases generation-fenced callback custody.
An outstanding question belongs to its live dispatched invocation, not the
mutable applied-input frontier. Its origin retains the original dispatch grant;
guidance acceptance, refusal or uncertain delivery does not invalidate that
question. Positive-ACK application supplies the exact invocation identity for
transactional validation. While waiting, the current unresolved question must
belong to that same invocation; application does not resume the Run. Ordinary
interactions retain their user-turn supersession fence. Generation, owner,
lease, binding, cancellation, deadline and invocation settlement still fence
both application and answers.

The event append owner derives a nullable `invocation_supersession_scope_key`
from the trusted user/session/run tuple. Admitted grant events and invalid or
non-guidance user intents receive the key; valid `guide_current_run` sources
and other events receive NULL. Caller-supplied keys cannot establish the fact.
The grant-authority read verifies its anchor key. A single-column index selects
grants and superseding intents without loading guidance history; event-type and
original-epoch predicates stay residual so the existing grant preserves a
nonempty candidate set. Returned user/session/run and epoch must match exactly;
the hash carries no authorization. This adds no event or write statement, but adds an
index entry per existing event and hashes qualifying grants/intents. Work depends
on grants and superseding intents, not valid-guidance history. Ordinary queries
are unchanged. Fresh readiness verifies the column/index; no backfill or mutable
cursor is used.

Feedback queueing transfers the original envelope to acknowledgement-only
custody before awaiting its transport ACK. Failure to confirm feedback is
retained in the existing tool-terminal presentation, including when invocation
settlement remains unknown; it never converts that invocation to success.
The bounded diagnostic remains separate from the original output and its
integrity evidence, including truncated presentation and snapshot repair.

Mailbox structured-request capability belongs to registration and is immutable
for its lifetime. Remote resolution returns it with the address in the existing
directory query. Unknown or text-only receivers cannot acquire question/reply
obligations. An unexpected structured Request at a native text-only receiver is
answered with a correlated `accepted=false` response for the original question
ID, using the existing feedback/ACK custody rather than a second message path.

Native questionnaires retain stable IDs through the shared question UI and answer
normalization. Distinct IDs may have identical display text. Display text is only
the identity for ordinary questionnaires that do not supply protocol IDs; mixed
identity modes are rejected. Association reads are tenant-scoped nonlocking
snapshots, not execution grants; authoritative writes retain admission fencing.

Native stages carry a bounded `native_stage_observation` through the existing
tool terminal event and its external projection. Its checked stage delta is
separate from the last native request snapshot and model context capacity;
neither is a measurement of current context occupancy. Missing cache lanes or
resume baselines remain unknown. The runtime invocation count and health do
not describe provider-internal tools. Observation does not authorize completion
or retry and requires no additional run, ledger, or artifact lookup.

Native receipts use the existing host terminal custody even when no live
observer is attached. Terminal presentation is bounded after execution metadata
and again after generation/idempotency attachment, within the existing durable
observation-window budget. Arguments are discarded before usable control
results; exact routing is retained or replaced by an explicit repair gap.
Canonical results and answers are not shortened. Native terminals use the
existing exact-generation, idempotent precommit, including pause/cancel
reconciliation. Later atomic settlement does not insert the same terminal
again. Correcting missing native custody adds one semantic row and its existing
precommit transaction; it is not zero additional storage. Observation requires
no additional lookup or separate lifecycle.

Codex permission masks project the shared sensitive-path rules into two
deterministic brace globs per admitted directory, retaining literal credential
file denies and existing logical aliases. Grant selection is unchanged; roots
containing glob syntax fail before dispatch. This reduces prompt overhead, not
the isolation boundary, and does not claim protection for arbitrary future
files beyond the native client's existing mask semantics.
Canonical workspace roots must also pass the shared never-readable predicate
before any grant: descendant masks cannot make a sensitive grant root safe.

## Required invariants and tests

### Unit and property tests

- Equivalent discovery inputs produce byte-identical canonical snapshots and
  hashes independent of response/map order.
- Empty/duplicate native identities and invalid schemas fail deterministically.
- Public alias changes do not redefine internal identity.
- Descriptor/schema/claim changes produce a new descriptor/snapshot version.
- Optional, false, unknown, and contradictory claims remain distinguishable.
- Every claim combination resolves deterministically and conservatively.
- Result failure is determined by typed outcome, never output prose.
- Cache keys include the correct identity and freshness dimensions.
- Whole model/client projections remain within their assigned bounds for
  arbitrary UTF-8 and nested payloads.

### Adapter conformance

Standard MCP, built-in, Edge, and at least one extension-bearing fake adapter
must satisfy one suite:

- lossless relevant declaration conversion;
- deterministic snapshot construction;
- public alias collision handling;
- typed success/tool-failure preservation;
- protocol/transport error classification and dispatch certainty;
- malformed sibling isolation;
- reconnect and declaration-change behavior;
- secret redaction.

### Integration and fault injection

- Projection, admission, permission, route, execution, and recording use one
  provider decision and descriptor reference.
- A public-name call resolves once and remains bound across later discovery
  changes, resume, and replay.
- Equal arguments with distinct invocation IDs execute distinctly.
- Retry/reconnect with the same invocation ID returns one durable outcome.
- Faults before dispatch, after dispatch, after provider application, after
  acknowledgement, and before persistence produce the required ledger state.
- A malformed tool does not remove a valid sibling.
- Resource manifests and raw results remain owner-isolated and recoverable
  while prompt/client projections remain bounded.
- Prompt/result cache failures never consume an agent round or stop a session.

## Non-goals

- No protocol/provider-specific semantic shadow map in generic runtime code.
- No strict exactly-once claim without downstream idempotency/reconciliation.
- No unbounded prompt or client result surface.
- No prose-based error inference where typed facts exist.
- No silent provider fallback, cached success, context truncation, or tool
  disappearance.
- No lowest-common-denominator capability API that erases typed tool/resource
  lifecycle and safety semantics.
- No compatibility constraint from a current provider upgrade path may define
  Astra's canonical internal model.

The first-child fork-cache estimate telemetry prototype is retired: its sink
configuration, event/probe APIs and stderr criterion were never connected to
production execution. The Server child executor starts from its admitted task
and rejects explicit parent-prefix inheritance requests, including optional
requests, before preparing any child. Process-local capture or resolver success
is not proof of authorized, durable child context or actual provider-prefix reuse.
Canonical session forks remain a separate owner/cursor/manifest boundary.
Provider cache facts continue to come from canonical request usage, trace and
Explain; child admission and result adoption do not prove a provider cache hit.
