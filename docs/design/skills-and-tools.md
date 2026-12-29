# Skills and tools

> Status: target design contract.
> Last updated: 2026-07-19.

Skills and tools define model-facing capabilities. The capability system owns routing and admission; this document defines packaging and user/product semantics.

## Skills

Interactive CLI chat leaves skill selection to the primary model. It keeps
TurnIntent admission and sets `execution_policy.skill_auto_route` to
`disabled` to avoid a second, serial routing judgment. Other API callers
retain their existing policy. Explicit skill requests and applicable
instructions take precedence. Otherwise a skill should add guidance the
agent needs. A familiar topic alone does not require activation. Load the
skill separately before dependent actions. The shared loop holds unrelated
calls before dispatch for both client and server activation. Existing
execution receipts retain priority. Each held call gets one suppressed
result. Discovery and resource reads alone do not trigger this boundary.

Known commands, paths and supplied instructions can be used directly.
Investigate missing facts as needed, with normal permissions and verification.

A skill is a packaged capability with:

- instructions;
- examples;
- resources;
- optional tools or MCP bindings;
- input/output contract;
- permission requirements;
- evaluation cases;
- version metadata.

Skill maturity is progressive: prompt-only, structured prompt, tool-backed,
resource-backed, evaluated, then governed. A package must not claim a maturity
level unless its production discovery and activation path demonstrates it.

The unused source-public `SkillLifecycleEvent` enum has been retired. Real
skill invocation hooks and session-event dispatch remain the execution paths;
constructing an event enum never provided telemetry delivery.

### Event-hook configuration diagnostics

The current project event-hook loader checks `.astra/hooks.json`, then
`hooks.yaml`, then `hooks.yml`, at the already-authorized local workspace
boundary. Missing files are optional. Read failures produce diagnostics and
allow the next candidate; the first readable file wins, including an empty
configuration. A syntax/schema error rejects that entire file's tool and
session definitions and returns empty registries, without trying lower-priority
files. This preserves the existing continuation/error policy; it does not make
configuration errors a new admission block. Rejected unsafe shell definitions
remain individually filtered while other valid definitions remain loaded.

Both returned registries share redacted diagnostics, drained once per load via
`take_config_diagnostics`. The shared loop and remote CLI publish them through
the existing warning/message wire contract and visible TUI warning/Web toast
channels, including when hook execution is disabled. Only explicitly marked hook
configuration warnings pass the external Server projection; extra payload fields
are discarded. Source names are project-relative; diagnostics include schema fields,
array indices and parser line/column when available, never raw parser messages,
config values, arbitrary map keys, commands, HTTP headers or environment values.
A new load can report the same unresolved problem again. Diagnostics are not
execution authority or persisted hook-continuation state.

Standard runtime dispatch currently supports tool `pre_tool_use` /
`post_tool_use` and session `session_start` / `session_end`. Accepted session
values `user_prompt_submit`, `pre_compact`, `post_compact`, `file_changed`,
`cwd_changed`, `turn_start` and `turn_end` now produce an unsupported-event
warning. Definitions remain intact for existing programmatic consumers; no
additional event dispatch is enabled. Unknown/invalid event names produce a
field diagnostic and retain the whole-file parse-failure behavior.

Unknown fields are rejected in the event-hook file wrapper (`hooks`,
`session_hooks`, `default_timeout_secs`), each tool/session definition, and each
`HookAction` variant. For example, `matchr` is a schema error; it no longer
silently supplies the empty default matcher and activates on every tool. Like
other schema errors, a typo rejects the entire first readable file, including
otherwise valid definitions, and emits the existing redacted diagnostic without
falling back. Diagnostics identify the nearest safe schema location and do not
echo the unknown key. Correct or remove unrecognized fields when upgrading.
Omitting `matcher` or explicitly using an empty string or `"*"` still intentionally
matches all tools; existing timeout and execution defaults remain unchanged.

`HookAction` is shared with skill lifecycle hooks, so unknown action fields also
reject a skill manifest/frontmatter through its existing parser error path.
Arbitrary keys and nested values inside `Custom.config`, and arbitrary HTTP
`headers` keys, remain supported. This does not close unrelated skill frontmatter
or the `SkillHooks` phase wrapper, change accepted event names or action support,
introduce additional configuration scopes, or change admission,
enforcement/circuit-breaker, or ServerSandbox/ServerLocal selection rules.

The runtime keeps selected-skill names in turn telemetry for CLI self-model
inputs. It does not write a separate skill-selection SQL projection or label
selection as successful execution. Tool execution traces retain their actual
outcomes; they are not a substitute for an audit of selection judgment.

Skill registry listing, owner visibility, installation and personal evaluation
remain supported. The separate Marketplace quality-report, global statistics
and ranked-search facade is retired. Runtime skill-quality feedback does not
depend on that facade.

## Tools

A tool is a callable schema. Tool visibility and execution are decided by the capability system.

`session(action=config)` accepts a JSON numeric `value`. Retrieval counts
require integers; compression thresholds accept fractional numbers. The
shared governor owns supported paths, ranges and drift limits; schemas and executor
admission must agree with that contract. Numeric strings are rejected.

Resident tools expose a small stable `tools[]` contract. Call them directly
for ordinary arguments. For deferred tools or additional arguments, copy one
to eight names from the catalog into
`tool_search`, for example `{"names":["symbols","reflect"]}` when both are
listed. Invalid lists are rejected before dispatch. MCP names are case
sensitive. Only an unambiguous provider-declared alias can expand a name.
A name in `missing` received no activation from this search. Direct calls
still use the current `tools[]` schema. A miss neither revokes a visible
tool nor grants access to an absent one.

The catalog budget includes the instructions and both tags. An oversized
name can be skipped to fit a shorter one. If no names fit, the entire block
is omitted. When a tool is missing, use a visible alternative or explain
the limitation. A larger context window can make more names available.

The result records the selection in `names` and the canonical names in
`resolved`. Use the contracts in `matches`. Entries in `missing`, including
those with several candidates in `ambiguous`, grant no activation.

Deliver a complete selection or leave activation unchanged. The serialized
result fits within 16,000 bytes for a batch or 64 KiB for one requested and
matched tool. Split a batch that exceeds the budget. If a single definition
still cannot fit, use an available alternative or explain the limitation.
Summarization follows JSON Schema subschemas and leaves literal data in
`const`, `enum` and `default` intact, including keys named `description`.

Selection keeps the contracts in conversation history without adding their
schemas to later `tools[]` requests. Invoke selected tools through
the resident `invoke_tool` carrier and reuse the selection across turns while
its contract and capability remain current. Selection is knowledge, not a
permission grant: request projection and execution still enforce current provider
and policy admission. After compaction removes necessary argument knowledge,
rediscovery is legitimate; do not require or prohibit it merely by turn count.
When only a selection survives, the next request can restore a built-in
binding from a currently visible offer with the same native name and matching
selection digest. Dynamic tools need their exact descriptor or a fresh search.
An emitted invocation keeps its original binding through dispatch.
The unused source-public `CanonicalToolInvocationBatch`,
`canonicalize_tool_invocation_batch`, and `recordable_deferred_tool_activations`
wrappers are retired. Runtime admission owns provider-batch partitioning and
ordered result reconciliation; the shared invocation parser and canonical
history evidence remain the carrier and recovery contracts.

Malformed carrier arguments return the canonical parser's specific, static
reason through the existing tool-level rejection. Missing target names are
never inferred from selection history, even when only one tool is selected.
Rejected calls do not dispatch tools or change capability authority; corrected
calls still pass the same current-schema and provider-binding admission.

When background tasks are authorized, `task_output` is visible by default for
snapshots, bounded waits, paging and literal searches. Observation does not
grant permission to send input or stop a task. The compact schema shares the
same execution checks and output limits as the full contract. A successful
live snapshot with a nonterminal status is an observation even if it has no
output yet. It conveys neither task completion nor a reason to stop observing.

For a failed shell command, the diagnostic excerpt uses the last suitable
stderr line in the visible, redacted tail. It can help locate the failure.
The exit status remains authoritative and the excerpt does not establish
which command failed in a compound invocation.

Ordinary `agent` spawn, status (`list`), result collection (`get_result`), wait (`wait`), and
communication (`send_message`) share a compact resident contract when the
delegation capability is admitted. Its fields and per-action requirements and
allowlists come from the canonical schema; a field valid for one action does
not become valid for every action. The resident spawn contract includes
`agent_type` so the parent can select the appropriate persona directly.
Advanced fields use the canonical contract through `invoke_tool`; when that
contract is not already known, discover it with `tool_search`. Both routes share the same executor and
admission checks. If the final authorized surface omits `tool_search`, the
visible `agent` instead carries its full owner-authorized contract directly;
filtering discovery must not strand child messaging or result retrieval.
The resident projection must remain inside the fixed tool
schema budget, so ordinary delegation does not add a large repeated prompt.
It preserves the complete model-policy and reasoning controls for ordinary
delegation. The primary interprets user-named models and proposes an exact
authorized selector from the structured catalog supplied in current runtime
context; runtime validates it with fresh execution authorization. A complete
observation does not require a discovery round. Partial or unavailable choices
use the existing authenticated `model_catalog`, never local configuration or
guessed substitutes.
Same-name discovery does not expand native parameters. Argument
errors explain that boundary; retry advice does not override task constraints.
Child completion notifications contain bounded previews, not execution failures
when output is truncated. The executing parent retains the complete terminal
result until settlement; `agent.get_result` reads that retained result before
durable reconciliation. Larger tool output uses the existing authorized
artifact reader when available. Output recovery must not rerun completed work.
For a direct child whose Edge tool outcome was unavailable, the full `agent`
contract provides `get_result` with `tool_outcomes`: an optional paged list of
that child's retained dispatches, followed by an exact result read. Discover
the full contract when the resident schema is in use. The read is on demand,
bounded to an 8 MiB serialized result, scoped to the parent and does not change
the child outcome. A Server caches only validated immutable terminal display
views, keyed by run owner, session, child run, turn and request. The shared
cache holds at most 1,024 entries and 32 MiB for five minutes, rather than reserving
memory per connected session. A paged view remains cached until expiry. At
capacity, the first page and its execution facts remain available, while later
pages may report temporary unavailability rather than evicting other active
readers and reloading their complete results on every page. A single-page
result does not occupy the cache. Paging a cached view performs no
SQL or repeated full-result sanitization. `observed_at` identifies the
historical result view; it does not assert that the underlying row is still
retained. Expiry, restart or routing to another Server can require a canonical
read, or report temporary capacity exhaustion on that Server; misses and server
receipts are not cached. Normal tool execution and child
collection incur no extra inspection query. A missing,
expired, oversized or unavailable result does not establish that execution
never happened. A relay row expiring before claim is reported as that specific
dispatch fact; it does not by itself rule out an independently replayed
delivery path. Cleanup protects dispatches while their run is active and for
the existing retention interval after the run's last update, so a long-running
request does not lose its callback window immediately when its run ends.
Local-only execution may have no durable dispatch to inspect.
`agent.wait` observes the current run. It takes an optional bounded timeout
and no `agent_id`.
A parent with no independent work can include the wait in the same batch as
a launch or reply. A failed sibling returns control without parking the parent.
The shared loop waits after sibling tools settle, releases execution capacity,
and applies child results, semantic messages, or user guidance through its
existing input boundary. It does not turn `get_result` into a wait or add a
database poller. Observation timeout preserves child execution; actual run
expiry and cancellation retain their original authority. The wait trace binds
the invoking tool call, and Explain distinguishes timeout from interruption.
Resident `introspect` exposes live facets, Explain selectors and artifact
pagination using the canonical summary/current-turn defaults. Select its full
contract for custom topic, depth, horizon, source policy, context inclusion or
format; these advanced options remain supported without repeating their schemas
in every request.

`memory` exposes a compact schema for ordinary reads and saves when admitted.
Select the full contract for corrections, deletion or advanced options.
`reflect` and `notify` remain deferred by default. `introspect` stays resident
for immediate execution and artifact recovery.

Regression tests measure the serialized default tool list after provider
conversion, with limits of 12,544 bytes for native action unions and 10 KiB
for the fallback format. On providers supporting action unions, shared value constraints
live on the parent object. Each branch specifies its action, allowed fields,
and required arguments without repeating nested schemas and instructions.
The runtime validates calls against the admitted contract.

## Relationship

A skill may require tools, but it does not make those tools available by itself. Provider decision still controls whether a required capability can run in the current session.

When skill activation omits sibling tool calls from the same model response,
each omitted attempt settles as `suppressed`, including when the skill fails.
Retry guidance lets the model issue a new call; it does not queue execution or
leave the original call awaiting a callback. Actual in-flight `deferred` calls
still require their own terminal result before run completion.

Capability-source discovery returns an exact `selection_key` and activation
hint for each result. Names have the form
`skill__cap__<native-label>__<16hex>` or `mcp__cap__<native-label>__<16hex>`.
The label encodes the native ID, not the display title: lowercase ASCII letters,
digits, underscores and hyphens are retained, other ASCII becomes `_`, and
non-ASCII codepoints become `u` plus lowercase hex. Whole encoded units are
retained up to 24 bytes. The suffix hashes the source configuration, discovery
tool, kind and complete capability reference, including its snapshot and
descriptor digest. Thus identical source descriptors have stable names across
runs, while same-name capabilities remain distinct. Conflicting full receipts
at a short key are rejected, never overwritten or automatically renamed.
A Tool selection enters through
`tool_search(names=["..."])`; a Skill selection enters through
`skill(skill_name=...)`. The display title is not an invocation name. Both paths
resolve the selection against runtime custody and policy before reading or
executing the capability. A stable name is not a grant: each run still needs its
own discovered receipt, with unchanged identity, generation, snapshot and
current-use checks. Registered Agent Binding MCP aliases such as
`mcp__cap__search` retain their descriptor-owned route. A source configuration
that registers an alias matching a complete reserved selection key is rejected
at binding admission. Unregistered malformed names in the reserved capability
namespace fail at that owner, without local-name lookup or fuzzy matching.

Selected source invocations and scoped Skill/body/resource reads use the
ordinary Agent Binding MCP cancellation owner: each exchange has a unique
request ID, cancellation sends
`notifications/cancelled`, and the original correlated response retains
settlement authority. A cancellation notification alone cannot release an
in-flight invocation or its workspace ownership. Skill resolvers obtain the
run token from their existing generation-bound source runtime; it is not a
model argument or part of the durable capability identity.

For a selected source Skill, `skill(resource_path=...)` reads a package-relative
text resource through the same custody and policy checks, with a 64 KiB content
limit. When a server-resolved resource exceeds the inline Skill budget, the
model receives a JSON handle for the sanitized result. It can read windows
with `introspect`. If retention fails, the result reports a delivery error.
Absolute paths, traversal and URLs are rejected. Resource reads do not
activate the Skill again or register additional execution authority. Source
discovery remains with its admitted discovery tool; `discover_skills` searches
only an admitted, enumerable directory.

When the CLI loads an admitted local filesystem Skill, its inline result names
the selected Skill directory so relative references can be resolved from that
directory through the existing local file tools. The hint grants no filesystem
permission. Server and non-local Skill results do not expose a host directory.

Each Skill activation, including a repeated name or one from a child Run,
passes through the same admission and execution path with its own arguments.
The latest successfully delivered instructions are retained for context
recovery; a non-executed receipt is never recorded as a successful activation.

## Executable descriptor identity and planning

Discovery snapshots include presentation and provenance. An invocation's exact
descriptor version covers its executable input/output contract, owner, trusted
claims and execution semantics. Help-text or model-directory refreshes do not
revoke an unchanged selection. Current admission still rejects schema, owner or
authority changes and reports a bounded structured difference; historical
selection does not grant current execution authority.

Model-authored planning retains the user's execution policy. Finishing a plan
under Auto or Bypass does not add a human approval step unless explicitly
requested. Other policies keep their trusted review gate. The default approval choice
retains current permissions; no countdown changes permission. Finalization
checks the submitted revision and session binding atomically, so approval of an
older draft cannot release a newer draft's authoring guard.

## Skill lifecycle

```text
draft -> validated -> published -> activated -> deprecated -> archived
```

Activation may be scoped by user, workspace, agent, or policy.

CLI skill activation uses the registry-backed `$name` path. The retired console
built-in markdown/concise switch and its client-only selection state are removed;
Server and provider skill facts retain their canonical request and trace owners.
The unused session-local automatic `SKILL.md` rewrite proposal chain is retired.
Evaluated, approved tuning and activation remain owned by [tuning jobs](tuning-jobs.md).

The source-only `arguments::parse_arguments` API is retired. Production skill
instruction substitution continues to consume explicit named arguments and
shell-quoted positional arguments through `substitute_arguments`; it does not
infer a named-argument request protocol from raw text.

The source-only health-ranking injection API is also retired: no production
caller supplied its turn-scoped inputs. Discovery retains stable provider source
priority and its metadata budget. Runtime tool-health feedback and skill-quality
execution-outcome feedback remain separate, active responsibilities. The unused
local quality-score selection boost, satisfaction accumulator, and quality-file
load/save APIs are retired; catalog selection does not consume them.

The unused source-only `check_compatibility` diagnostic is retired. Manifest
compatibility metadata remains serializable descriptive data; it does not grant
execution authority or enforce compatibility admission. Actual execution
capability, permission and provider checks remain at their canonical boundaries.

The operating workflow is:

```text
author -> validate -> evaluate -> publish -> activate -> observe -> tune -> version
```

Governed skills declare their stable identity and version, required
capabilities, allowed providers, instructions/resources, input/output and
permission contracts, evaluation cases, compatibility, and rollback policy.

## Implementation constraints

- One shared owner parses manifests, resolves discovery paths, and validates
  packages. CLI, server, Web, and providers consume that owner instead of
  maintaining local loaders or compatibility-shaped copies.
- Before adding a registry, parser, provider, or lifecycle state, identify the
  current owner and production callers. A second implementation requires a real
  deployment or authority boundary, not convenience for one caller.
- A replacement migrates callers and removes the superseded implementation and
  its self-only tests in the same change. Temporary dual paths require an owner,
  expiry condition, and convergence test.
- Exported types and parser unit tests do not prove a usable skill. Tests must
  cover discovery, capability admission, activation, required tool/resource
  availability, failure diagnostics, and the user-visible outcome.
- Persistence changes require the real schema, query, transaction, migration,
  and rollback/failure path to be exercised against the supported database.

## Compatibility

Skill updates should declare:

- instruction-only change;
- schema-compatible change;
- schema-breaking change;
- provider requirement change;
- permission change.

Provider or permission changes require stronger review.

## Discovery

Skill discovery should be progressive:

- stable small index in prompt;
- deferred loading for full instructions/resources;
- capability-aware filtering;
- deterministic ordering;
- clear diagnostics for unavailable skill dependencies.

`skill` and `discover_skills` share canonical tool schemas and require a ready,
non-empty skill directory. Search reads that directory without changing session
visibility or granting authority; repeating a query may return the same names.
The prompt index may omit names to fit its budget, and a current search result
can supply the exact name or alias for activation.

The registry resolves ordinary names and aliases without regard to ASCII case.
Canonical names take precedence over aliases. Discovery selects the provider
and the first execution loads from that provider, including MCP. A failed
load can be retried. Each discovery pass binds local names to its own file
index. A refresh publishes that index with the catalog, so cold loads during
a slow external refresh still use the files selected by the visible catalog.
Capability Source selection keys retain their own exact matching rules.

The CLI directory can contain both local skills and Server references. Search
uses the whole admitted directory and requires the client's search contract.
Only client-owned entries authorize a client invocation. Each durable request
carries the appropriate canonical names separately from model arguments.
Missing or malformed authority is rejected. An empty scope denies public
activation. The client checks the selector, resolved identity and execution
owner even for an already-loaded receipt. Trusted composable steps retain
their manifest and composition admission checks.

A Server reference in `edge_skills` supplies a bounded canonical name for
routing. It grants no access and supplies no executable content. On first use
the Server uses the same HOME-first precedence and authenticated database
lookup as `GET /skills/{name}`. It checks public visibility again when
loading the definition. This reuses the CLI's
discovery work without another catalog scan. Explicit bindings and scoped
policies keep their own resolvers. A hosted fork runs in its Server child,
and the parent receives only the result. A missing resolver never transfers
execution to a local callback.

Server-installed skills keep their typed definitions and verification
directories through execution. Database skills use one decoder for both
direct selection and CLI discovery. A published HTTP skill requires the
remote type and endpoint set by the publishing service. Its schemas and
header declarations remain subject to runtime validation. Publisher metadata
cannot grant trust, run hooks, invoke hidden steps or access Server files
for verification. Unsupported executable declarations reject the load.

Refresh a local catalog if the loaded skill has changed visibility,
activation paths, execution mode, restrictions, composition or checks
since discovery. Description edits alone keep the entry usable. A trusted
pipeline can still invoke an internal composable step after refresh.

## Skill execution

An omitted or blank `task` uses the current user request on both CLI and
Server. The client receives this fallback separately from the recorded model
arguments. An explicit task takes precedence. Reading a resource neither
receives the fallback nor activates the skill.

For inline instructions, `allowed_tools` describes the intended workflow.
It cannot load a schema or grant permission. A Server fork can further
restrict the tools available to its child. Forks require an isolated executor.
A local callback without one rejects the invocation before running hooks or
exposing instructions. Astra never moves a local skill to a Server implicitly.

When a fork executor returns an error, the shared invocation reports failure
without inline activation or a success hook. A child may already have performed
effects before its result transport or durable settlement fails; the error does
not authorize repeating the work in the parent context.

Only successful invocations that pass the applicable checks may activate a
skill. The same rule governs automatic selection and explicit calls. A
pipeline step consumes one level of depth. The earlier of the inherited
deadline and the step timeout covers resolution and execution. A confirmed
optional failure lets later steps run without certifying the pipeline.
An unconfirmed outcome stops dispatch even for an optional step. Explicit
and automatic invocations share the same result and journal path, including
failed calls. Each fork in a pipeline carries its own step identity.

Automatic routing assigns its invocation ID before dispatch. The receipt
and the isolated child's invocation ledger use that same ID so replay can
recover the original result. A timeout during admission rejects the step.
After dispatch, a lost response body, timeout or cancellation can leave
the outcome unknown. Replay also preserves uncertainty when the original
fork is unresolved, the same invocation ID has conflicting inputs, or the
result envelope is missing. Even an optional step stops the pipeline in
these cases, without activating the skill or attributing Work. A confirmed
failure, such as a response rejected for exceeding the size limit, still
follows the step's normal failure policy.

MCP and read-only invocations skip lifecycle hooks. Each lifecycle phase has
a ten-second budget. A timed-out pre-invocation hook stops the skill. A
timed-out follow-up reports a warning and preserves the execution result.
Shell hooks discard standard output and error. Cancellation terminates the
child and, on Unix, its process group. Server cancellation also interrupts
skill lookup, resource reads, remote calls and fork waits. It stops the
pipeline even at an optional step. The tool journal distinguishes a pending
call rejected before execution from one cancelled after dispatch with no
confirmed outcome. Check for partial effects before retrying the latter.

## Observability

Automatic fork-skill acceptance checks use the shared verification runner and
validate the complete criterion batch before evaluating it. File observers are
confined to the declared verification directory. Command-backed criteria are
not automatically executed: they report a verification failure, including when
nested in a composite. A manifest is not authority to run shell commands on the
Server. Command execution belongs to the ordinary policy-authorized CLI or User
Runner tool provider, with its approval, cancellation and trace boundaries.

Track per skill version: invocation and success/failure counts, tool-call
validity, user correction rate, provider fallback/block rate, token cost, and
regression failures.

## Optional memory candidate judgment pilot

Explicit Memory-judgment comparisons reuse the existing selector boundary.
Ordinary CLI turns do not load or dismiss automatic cross-session lessons.
An optional server admin `judgment_offering_id` binds those judgments to a
registered Offering, including the TypeSafe System One adapter. Offering credentials
remain encrypted and server-owned. This binding never selects a memory extraction
model or changes agent/tool policy. See [the pilot guide](../guides/memory-judgment-pilot.md)
for configuration, fallback and validation limitations.

## Live observations and durable effects

Canonical `ToolSpec` declares whether a built-in operation is a replay-safe Run
observation. The effect and requirement contract must also prove read-only
execution. `ToolEffect::none()` alone grants nothing: spawning, Work transitions,
interactions and other controls still need their existing durable receipts.
Unknown and provider-authored operations, including Runner delivery, retain the
durable preparation, dispatch and outcome/uncertainty boundary.

Server observations traverse current routing, permissions, cancellation and
output governance on every execution. The shared loop retains tool records and
semantic hints. Repeated readonly calls may execute again, including after
recovery; no extra result cache, read-identity reservation, tombstone or
exact-once promise is introduced. Server invocation replay does not short-circuit
through the generic loop cache. Explicit effect replay and uncertain recovery
remain with the durable ledger; observation records cannot prove effect
settlement or recoverable execution completion.

### Child result observations

A normal child exit and successful result retrieval are process and observation
facts. The parent reads the exact result to assess whether the assigned work is
complete; prose is not parsed into lifecycle state. Explicit incomplete/error
signals and interrupted, failed or cancelled runs retain partial evidence.
Fanout provenance reports `normal_results_available`, `slots_without_normal_result`
and `usable_partial_results`; these replace the misleading deliverable-completion
field names without aliases. Aggregate `all_slots_delivered` retains its bounded
slot-coverage meaning, not task completeness or full-byte delivery. Individual
child summaries carry lifecycle and collection counts without claiming that all
group results were delivered. Paging and interrupted-result recovery keep their
existing identities and limits.

### Shell output and tool-result recovery

Adjacent foreground Bash reads can share the existing bounded tool batch when
the command classifier proves the entire invocation read-only. Task controls,
unknown commands, writes and approvals retain serial ordering.

A zero exit reports the status of the shell. When a script can hide an earlier
failure, the journal keeps that exit and records an inconclusive result for the
whole script. The model receives a separate advisory to verify uncertain effects.
Typed domain results keep their own meaning. A confirmed process timeout carries
partial-effect guidance. Unknown delivery and pre-dispatch rejection do not
establish that a command timed out. For long operations, the model can use
`yield_time_ms` when available and observe the retained task via `task_output`.
Yielding does not change the process timeout.

The model receives up to 16 KiB of Bash or PowerShell output, measured in
UTF-8 bytes including truncation and recovery notices. Bash budgets redacted
streams separately from the raw capture limit. Exit status and diagnostics
take priority over optional advice. CLI Bash labels stderr even on success
and samples both ends of long streams whether or not task capture is available.
When retained, larger output can be read with `task_output`. Other tools keep
their own budgets.

For a session tool-result handle, `introspect(artifact=…)` returns up to
32 KiB by default. Use `find` for a focused literal lookup (2 KiB by default)
or set `max_bytes` for a smaller or larger window up to 64 KiB. Follow the
returned byte cursor. Every page verifies the full digest, capturing only
the requested window during that pass. An intact page stays inline without a
second artifact write. A lossy projection or a tighter final round budget
still triggers retention for recovery. Each request verifies its own source.
