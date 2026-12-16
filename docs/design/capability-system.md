# Capability system

> Status: target design contract.
> Last updated: 2026-07-07.

The capability system owns tools, skills, MCP, provider decisions, tool schema projection, admission, execution routing, fallback, and diagnostics.

CLI-owned dynamic tools carry their full contracts plus an explicit
`edge_profile.tool_native_ids` map on the authenticated CLI callback channel.
The CLI adapter uses its dispatch name as the native identity and retains the
MCP server/tool mapping locally. The Server accepts this map only for declared
non-builtin contracts; missing, invalid, or conflicting identities remain
unbound. Builtin identities remain registry-owned. One-shot CLI turns retain
the same connected MCP manager as discovery instead of dropping it in the
basic-turn adapter.
CLI result advertisements use the actual per-tool executor binding: a tool
owned by a connected MCP manager advertises that MCP provider, while shell
tools retain the local CLI binding. The Server revalidates the result against
this same executable surface; a disconnected MCP name cannot acquire an MCP
advertisement from its prefix alone.
The CLI invocation guard checks that same MCP manager as discovery and result
advertisement. It must not fall back to the builtin catalog for a connected
MCP name after successfully resolving its provider binding.

This is the target contract for implementation. It is not a snapshot of the current tool code.

The protocol-independent provider snapshot, internal tool identity, invocation,
and typed outcome sub-contract is defined in
[capability-provider-runtime.md](capability-provider-runtime.md).

## Principle

```text
visible(tool) and execute(tool_call) must come from the same provider decision.
```

No host loop, schema builder, or executor should maintain a separate shadow allowlist.

MCP registry registration retains owner-scoped metadata and encrypted binding
credentials. Registration discovers and validates tools live, confirms the
binding and server are still active for that owner, and returns discovered tool
identities. The write-only `mcp_tools` snapshot and registry-to-runtime loader
are retired. Tool schemas, descriptor versions, alias resolution and execution
remain owned by authorized request or Agent Binding discovery. The retired
snapshot's SQL collation and column-width checks are no longer acceptance
rules; provider discovery and exact-name duplicate validation remain.

The unused Marketplace credential bucket and its POST/DELETE
`/marketplace/credentials` API are retired. No runtime consumed those encrypted
values. CLI authentication and MCP binding credentials keep their existing owners. Existing encrypted bucket rows are not
automatically dropped, exported or migrated; the application no longer offers
save or delete access to them. Owners control any existing-secret disposal
separately. Fresh same-version deployments omit both retired tables and their
bootstrap claims, without compatibility or migration paths.

## Concepts

| Concept | Meaning |
| --- | --- |
| Capability | Abstract ability such as file read, shell execute, web fetch, memory query, agent spawn. |
| Provider | Concrete supplier of capability such as Edge, Server, MCP, cloud workspace, request-scoped binding. |
| Tool | Model-facing callable schema backed by one or more capabilities. |
| Skill | Packaged higher-level capability that may expose tools, prompts, resources, and policy. |
| Decision | Deterministic routing/admission result for a tool or capability. |

## Decision shape

A decision should include:

```text
capability
tool_name
provider_type
provider_id
execution_owner
route
admission_status
runtime_binding_status
fallback_policy
fallback_from
degraded_reason
offline_reason
user_visible_message
trace_fields
```

## Provider priority

1. Explicit user/request binding.
2. Edge/CLI local provider.
3. Request-scoped MCP provider.
4. Server cloud provider.
5. Policy-approved fallback provider.

When Edge/CLI and Server both provide `web_fetch`, Edge/CLI wins by default. Server `web_fetch` is fallback or policy-selected cloud route.

## Admission states

| State | Meaning |
| --- | --- |
| Ready | Selected provider can execute now. |
| Hidden | Tool should not appear in the current surface. |
| PolicyBlocked | Current mode, permission, or deployment policy blocks the call. |
| MissingRuntimeBinding | Provider contract exists but no runtime binding is available. |
| ProviderOffline | Provider is known but offline. |
| Unsupported | No provider owns this capability. |
| Malformed | Call shape is invalid before provider routing. |

Unknown executor-gated capability defaults to `Unsupported`.

For workspace-bound shell execution, the workspace root is the capability and
observation boundary. A Bash invocation may select an existing directory
within that root through its call-scoped `workdir`; this changes only the
subprocess starting directory and never persists as session state. Resolution
and symlink confinement happen at the CLI/User Runner executor before spawn,
and, on Unix process paths with pinned-cwd support, a root-relative no-symlink
directory-handle walk pins the identity used by policy, cache,
execution, and evidence. Executors that cannot consume that pinned subdirectory
identity (including the current managed mount boundary and non-Unix process
path) fail closed instead of falling back to path-based execution.

The CLI carries this same prepared directory into foreground, detachable and
explicit environment-background commands, including their readiness probes.
Sandbox environment setup cannot reset it to the workspace root. Path checks
resolve relative operands from that directory while retaining the existing
workspace policy and explicitly allowed paths. An absolute local cwd may use an
existing policy grant; it does not expand the selected workspace or permissions.
Generic Server callers remain explicitly workspace-only.
If a restrictive path-authorization interface cannot represent the actual cwd,
Bash rejects it before launch rather than authorizing a lossy replacement path.
Permissive native-cwd execution can still retain a known result without a text label.
Read-before-edit registration follows the pinned execution directory. Local
shell commands can run concurrently and do not claim automatic source
preimages or rollback authority for their effects. Other execution providers
may advertise source capture when they can own that contract.
Outcomes carry `bash_workdir` evidence for the requested and workspace-relative
directory, including started nonzero outcomes. Local CLI/User Runner outcomes
also include a verified `resolved` label when it is representable as text;
Server evidence does not expose absolute host paths. An omitted
`workdir` on a later call starts at the workspace root again.

## Routes

| Route | Meaning |
| --- | --- |
| ServerControlPlane | Cloud state/control operations. |
| ServerRuntime | Explicitly configured server-safe runtime tools. |
| RequestScopedMcp | MCP tools bound to the request/session. |
| EdgeBound | User-owned local provider. |
| GatewayRelay | External workspace or resident-agent transport. |
| Unsupported | No execution route. |

## Tool surface

Tool schema order must be deterministic:

1. stable catalog tools in catalog order;
2. provider dynamic tools in deterministic provider order;
3. deferred tools through the same decision pool.

Dynamic provider state should change compact availability facts, not invalidate the stable prompt prefix.

The built-in default always-load surface is a bounded first-request primitive
set, not a catalog of every useful workflow. Artifact-result recovery through
`introspect` and the ordinary persisted-causality entrypoint through `reflect`
remain eager as compact read-only observation operations. Their resident
projections expose only the ordinary call shape; advanced reflection fields
remain available through explicit typed `tool_search`/`invoke_tool` selection.
Ordinary child delegation uses automatic result delivery at the runtime completion
barrier. The resident `agent` schema exposes spawn, status, result access, and
messaging; explicit `wait` observation is available through typed
`tool_search`/`invoke_tool` selection of the canonical `agent` contract. It
observes current-run activity and accepts no child ID. This projection adds no
waiting loop, lifecycle state, database read, or execution path.
Fan-out, advanced memory operations, and graph-maintenance schemas remain
discoverable through the deferred surface. The resident compact-JSON schema
projection has a 9 KiB regression budget for the actual serialized schema
array, without reserving space for hypothetical future fields; explicit user-
pinned tools may exceed it. This budget excludes the rest of the provider
request. Ordinary workspace navigation (`read_file`,
`list_dir`, and `grep`) stays resident, while the specialized `glob` query is
deferred and remains fully reachable through explicit selection. Deferred
entries carry only compact discovery metadata and are activated through the
typed protocol, so a selected full schema never silently re-enters the
repeated provider `tools[]` prefix. This bounds the fixed provider prefix
without making cache reuse or capability reachability a correctness
dependency.

Projection must preserve argument meaning as well as structural validation.
The resident `start_work.tasks` field retains its canonical acceptance-unit
definition; procedural steps serving one outcome are not separate outcomes.
Its duplicate discovery-only annotation stays in the catalog, not the resident
wire schema. This does not change the schema byte budget or Work admission
authority, and preserving the definition is not proof of model compliance.

## Skills

Skills are capability packages. A skill may contribute:

- instructions;
- tools;
- MCP bindings;
- resources;
- policy requirements;
- version and compatibility metadata.

A skill does not bypass provider decision. Skill-provided tools still require explicit capability ownership and runtime binding.

## MCP

MCP is a provider type, not a separate tool universe.

- Request-scoped MCP should be represented as provider decisions.
- Canonical namespaced MCP aliases are case-sensitive in selection, allowlist
  intersection, and dispatch. Each delegated run can use only aliases admitted
  by both the parent and the child tool scopes.
- Server spawn and pattern delegation inherit the request MCP binding from the
  admitted parent execution. The binding stays in process while each child
  owns its own discovery selections. The child's Skill resolver uses those
  selections and applies its Skill policy before loading selected content.
  Server pattern delegation requires the live parent's capability admission
  and applies its tool and Skill ceilings even when the parent has no MCP
  binding.
- MCP discovery failures should be observable degraded states.
- Lock contention or transient discovery should not silently look like permanent tool absence.
- MCP write tools obey plan and permission policy.

The standalone CLI's `astra mcp list --effective` and `astra mcp get` consume
`manifest_loader` discovery, the same owner as chat startup. The first enabled
configuration by name wins in project → ordered skill manifests → user order.
Display projects only server name, transport and file provenance; connection
values remain available to the runtime and are omitted from display and parse
diagnostics. Missing optional config files are normal; unreadable or malformed
files produce sanitized diagnostics. This is configuration inspection, not a
connection or tool-admission result. See the [CLI reference](../reference/cli-commands.md#mcp-configuration).

## Diagnostics

Diagnostics must distinguish:

- unknown tool;
- unsupported capability;
- missing runtime binding;
- provider offline;
- policy blocked;
- malformed tool call;
- fallback selected.

## Test obligations

- Projection, admission, and execution route agree.
- Unknown executor-gated capability is denied.
- Edge/CLI capability outranks server fallback when both are present.
- Server default capacity does not expose local executor tools.
- Plan mode blocks mutations without destroying read/introspect visibility.
- Provider fallback is traced and user-visible.

## Migration roadmap

Capability migration should proceed in stages:

1. Define provider decision as the only output of capability resolution.
2. Make schema projection consume provider decisions.
3. Make admission consume the same decision.
4. Make execution route consume the same decision.
5. Remove host-loop provider special cases that duplicate routing logic.
6. Add diagnostics and tests for unsupported, missing binding, offline, policy blocked, malformed, and fallback states.

## Capability unhappy paths

| Path | Required behavior |
| --- | --- |
| Unknown executor-gated capability | Deny as unsupported. |
| MCP discovery contention | Report degraded/transient state, not silent disappearance. |
| Edge offline | ProviderOffline for Edge-bound tools. |
| Server fallback disabled | Block capability with policy reason. |
| Tool schema visible but execution route unavailable | Invalid state; projection/admission/execution decision must be fixed. |
| Plan mode mutation | PolicyBlocked with explanation. |
| Unknown tool name | Unknown/malformed, not missing runtime binding. |

Approval fingerprint decisions and denial-loop limits remain active. The unused
`DenialTracker` auto-rule extraction and denial-reason history APIs are retired;
repeated denial does not synthesize a second permission rule store. Final-text
response guards retain hard redaction and advisory evidence, while tool names
and arguments are validated by tool binding and execution admission. The
source-only tool-quality report fields and warning projection are retired.
Request-failure dumps remain owner-scoped remote artifacts; the unused
`LlmRequestDump::write_local` API is retired.

Tool-health retry guidance is emitted by `TurnGuard` from current health
evidence, with read-only tool exemptions and duplicate-warning suppression.
The unused `ToolHealthTracker::health_avoidance_warning` text projection is
retired; tracking, recovery evidence and cross-session persistence remain.

SQL approval and snapshot policy retain their shared quote- and comment-aware
scanner. The unused `strip_sql_comments` source API is retired. Sandbox retry
continues through its validated path-expansion entrypoint; the unused
`extract_first_absolute_path` API is retired without a compatibility wrapper.
