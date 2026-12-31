# Context and prompt

> Status: target design contract.
> Last updated: 2026-09-02.

Context and prompt owns context assembly, prompt-cache stability, dynamic state blocks, compaction, and memory injection boundaries. It does not own provider routing or tool execution.

This document defines the target behavior that implementation should converge toward.

The separate persisted per-call Context manifest product and its coarse 8k
budget projection are retired. Canonical Context commits, heads, pins and
receipts retain conversation custody. Live assembly traces, Explain Context,
actual model input budgets, compaction, provider receipts and usage remain
independent owners; they are not per-compaction preservation certificates.
Preservation is verified when accepting a canonical rewrite. The removed
per-attempt artifact-evidence list and zone estimates are not reconstructed from
provider usage. Diagnostic manifests no longer add artifact retention pins.

The database-inspired foundation for this design is described in
[ContextPipe: Database-Inspired Context Assembly for Long-Horizon
Agents](https://arxiv.org/abs/2609.00749), accepted at
[ADS 2026](https://vldb-ads.top/#program), co-located with VLDB 2026.

## Principle

```text
Prompt cache stability comes from stable structure, not from hiding runtime truth.
```

## Context layers

Auxiliary Work admission emits only fields consumed by the runtime. Ordinary
(`not_required`) admission classifies lifecycle, explicit execution topology,
mutation scope, domain, and required capabilities; it does not generate a second
list of user deliverables. The primary conversation retains those requirements.
Missing topology remains invalid and may receive only the existing bounded
repair. Required Work still supplies its initial graph and lifecycle mutations.

The auxiliary judge shares a 4,000-character preview across the previous
exchange. The reply uses at most 2,000 characters so a short reply leaves
room for more of the request. When the previous request is clipped
(`user_truncated`), the same judgment can identify whether the latest
message itself specifies a change or a read-only review. That explicit
instruction survives a continuation. An ordinary continuation that relies
on partial history leaves the mutation obligation and scope unknown.
The primary conversation and tool output budgets are independent of this preview.

| Layer | Purpose |
| --- | --- |
| System contract | Stable rules, tool protocol, provider contract, safety boundaries. |
| Session state | Current session/run/turn/task summary. |
| Provider state | Compact capability/provider decisions and availability. |
| Transcript | User-visible conversation facts. |
| Memory | Retrieved cross-session or long-term facts. |
| Artifacts | Explicitly referenced files, outputs, captures, and manifests. |
| Reflection | Agent self-assessment and strategy when allowed. |

## Stable prefix

The stable prefix should include:

- agent contract;
- tool protocol;
- provider decision schema;
- safety policy summary;
- trace/event schema;
- response formatting rules.

It should not include volatile provider online/offline status, large task lists, or transient sync counters.

Canonical and resident Bash schemas share the same compact, producer-owned
execution hint. Unconditional shell syntax limits come first, followed by a
script route for loops and the existing external-write scope contract. This
guidance changes neither tool admission nor sandbox permission enforcement.

Runtime feedback uses the last physical request for input pressure, including
a reported total with incomplete pricing lanes. An estimate is the fallback
when measured input is unavailable. When that request also reports cache reads,
`partial_cache_read` preserves both measurements without creating a complete
usage record. A retry subtotal is valid for run accounting only. Cache break
attribution that depends on write counts still requires the write evidence.

For routes that support Anthropic cache controls or Bedrock cache points,
`ASTRA_ANTHROPIC_CACHE_TTL=1h` requests extended retention. The default
omits the TTL. If an HTTP 400 indicates rejection of that setting, Astra
retries once without the marker TTL. A successful HTTP response keeps that
route on the default for the life of the process. Tool inputs and schemas
are unchanged.

## Dynamic blocks

OpenAI-compatible and Responses requests share at most one leading system
message. Stable agent/platform rules and typed runtime instructions are
consolidated there. Runtime facts and advisory evidence are
separate user-role messages marked `astra-runtime-context`; this wire role does
not turn them into canonical human requests. Genuine user content and real
assistant/tool groups retain their identity and order.

Turn focus and acknowledgments refer to human-authored requests and facts.
Marked runtime-owned observations are evidence for that active request, not a
new request to answer or acknowledge, even when their provider wire role is user.

Delivery and authority are independent. Required context is not automatically a
system instruction. The producer-owned injection kind selects policy; the
active-turn frame's fixed instruction is separated from its user/goal/round
facts before rendering. User text and wrapper-like strings never grant authority.
Platform integrations must put invariant rules in `stable_runtime_system_prompt`
and per-turn data in `runtime_system_prompt`. Switching a runtime policy can
change the system prefix; changing round facts must not.

Long request previews retain both ends within the same character limit. The
omission marker signals a gap. The full request remains the authority. Handoff
summaries should preserve active exclusions, including paths, and distinguish
completed effects from remaining checks.

Current semantic mailbox input and terminal child outcomes are placed after older
conversation/tool observations, including stale running-status receipts. Ordinary
runtime context keeps its declared cache placement; semantic input follows event
chronology. This uses the existing typed ownership, delivery and history lanes.

Semantic mailbox input and terminal child results survive temporary delivery
retirement for the current human turn. They use the existing typed canonical
runtime history, deduplication, checkpoint and compaction path independently of
provider cache placement. Other layouts re-home those frames into their required
context lane; they do not turn them into human requests. Transport acceptance
and model observation remain distinct. Questions are asynchronous advisory
messages. Bounded exact request/responder correlation survives recovery and is
updated only after a successful provider observation; it never suspends or vetoes
completion. Mismatched, unverified and non-adoption responses remain attributed
context. A failed provider attempt retains staged input. An envelope still in
transport when its recipient finishes follows the existing mailbox retirement
rules; an answer needed for the task calls for explicit bounded observation.

The explicitly selected append-only layout keeps its existing runtime-owned
user frames, lifetimes, and durable history protocol. It is already a single-
system wire shape and is not flattened into ordinary human messages. On other
OpenAI-compatible layouts, typed policies join the leading system, while facts
use the marked user-context projection. The invariant focus policy applies to
all layouts; exact turn text stays outside the system prefix.

Work start/retry/synthesis/mutation controls and deadline context contain both
instructions and facts. Their producer-owned kind declares the structured
instruction field: only that field joins the leading system; objectives,
expected results, retry counts, mutations and deadlines stay in user context.
Output-limit continuation is a producer-owned textual instruction. The same
projection applies to a fresh retry, a volatile replay and re-homed authority;
append-only frames retain their existing lifetime protocol.

This consolidation means `TailSuffix` cannot promise an unchanged provider
prefix when a new runtime instruction appears: entering settlement can change
the leading system message even when the assembly's stable-section hash is
unchanged. Diagnose this boundary using the provider-final request fingerprints.
Deployments that support preserving appended message boundaries can explicitly
select `AppendOnlyUserTail` to retain the stable authority policy and append
runtime instructions with their existing lifetime and supersession semantics.
Do not silently reinterpret an explicitly selected `TailSuffix` capability.

Models registered with provider `openai` and no declared cache capability
default to `TailAfterUser` with `All` delivery and no inferred reuse scope.
Whether selected explicitly or by default, `TailAfterUser` checks the last
non-system message. If it is human input, Astra places ordinary runtime
context immediately after that input and before any trailing system frames.
This lets the next request reuse the human input as part of its prefix.
Other tails keep the existing suffix boundary, including the pairing of
assistant calls and tool results. New semantic input still follows the
observations it supersedes. Explicit `TailSuffix` keeps its previous ordering.

Use the [live placement probe](../../crates/astra-turn-core/tests/fixtures/openai_runtime_system_placement_probe.py)
to check runtime isolation and cache reuse. A unique prefix separates each
three-round trial. Compare the new default with the legacy baseline in rounds
two and three. The explicit suffix layout is a diagnostic control.

This placement affects provider message order only. Canonical history and
runtime authority are unchanged. Model names never determine cache policy.

Custom hosts that send Chat-compatible messages can apply
`astra_runtime::turn::strip_internal_runtime_markers` to a copy of the complete
history. This keeps provider reasoning and restores paired provider tool IDs.
Keep canonical state intact for replay. Protocol conversion and provider-specific
validation still belong to the host's transport adapter.

Repeated states within one typed authority kind must not create a new system
instruction for every changing value. The stable leading turn-focus policy
defines how to interpret `boundary_instruction` in marked runtime-owned context.
The exact boundary-specific instruction stays with its typed runtime facts, so
entering a boundary or changing its stage leaves the cacheable system prefix
unchanged. The runtime still enforces the active tool surface, boundary, and
evidence checks; accepting a proposal is not an execution receipt.

The bounded live-evidence recovery also separates its introspect instruction
from its reason/schema facts. Typed control decoding accepts both direct JSON
and the existing required-context envelope (including JSON-string contexts)
so an unconsumed durable frame retains instruction authority after a provider
switch. Envelope kind must match the runtime-owned kind; user-authored wrappers
do not establish provenance.

Dynamic state belongs in compact blocks with stable keys:

```text
run_state
provider_state
task_projection
sync_state
memory_recall
artifact_manifest
```

Values may change; keys and structure should remain stable to preserve prompt-cache utility.

## Compaction

Compaction should preserve:

- active user intent;
- unresolved constraints;
- provider decisions relevant to pending actions;
- task state;
- recent failures and degraded states;
- audit-critical facts;
- links to recoverable artifacts.

Compaction should not turn transient tool output into permanent truth without attribution.
Generate a compaction summary only after history actually changes. An elevated
pressure tier alone does not authorize an LLM call for intact or protected history.
Pre-turn summarization rejects a zero spill prefix before resolving the model,
revalidating its Offering or assembling a summary request. This optimization
does not widen the prefix or preserve arbitrary single-task intermediate facts.

During request assembly, the summary preflight counts only removable evidence
after protecting user input, authority and tool dependencies. The smallest
summary must leave room to save at least 10% of the current history or enough
to fit the remaining input budget, whichever is smaller. The actual replacement
still has to reduce the estimate. Artifact-backed spills reuse the same
retention calculation and check their own reference cost.

## Memory injection

The [memory index](memory.md#session-index) supplies bounded historical
evidence. Current user instructions and direct observations take precedence.
The binder deduplicates saved IDs, budgets IDs and labels with their text,
and records the actual excerpts selected under budget. Short topic hints
and detailed notes share one 768-token ceiling. Both can be expanded by ID.
The pipeline measures optional notes in its input metrics but
excludes them when choosing the compression tier and planning history
reduction. Final assembly checks their typed section again after any wire
budget reduction. If the complete request exceeds the hard limit, the final
check first tries omitting this section. This also applies to a physical
retry after a partial answer. The retry rechecks the current projection
and reports its own retained excerpts and tool evidence. A saved hint alone
should not cost the caller a history rewrite or a shorter answer.

Memory uses a separate optional request projection. It never enters the
stable instructions, tool schema, canonical conversation or append-only
runtime snapshots. Providers that suppress optional context receive none.
Other providers keep their configured dynamic placement. For append-only
histories the projection sits beside the first retained human message, outside
assistant/tool groups. Unchanged hints preserve the existing prefix across
continuations. A late read, correction, removal, scope change or compaction
can change the prefix from that point. The provider determines cache hits.
No timestamp, grant, cache key or reuse flag enters the prompt.

Restore and model changes assemble the projection from currently authorized
data under the destination model's budget. Previously delivered explicit tool
results remain historical evidence and are counted separately.

## ForkPrefix

ForkPrefix is a prompt-cache and diagnostic optimization. It is not a recovery correctness mechanism.

Restore correctness depends on:

- checkpoint;
- transcript;
- C2 audit facts;
- C3 trace facts;
- artifact manifest.

## Provider state in prompt

OpenAI-compatible streaming and buffered responses separate leading reasoning
envelopes from visible content before recovering tool calls. Only visible
content can supply fallback calls. Native calls take precedence, and tool
admission still applies. Later reasoning tags in visible prose remain literal.

Provider state should be summarized from capability decisions:

- available providers;
- blocked/offline/degraded capabilities;
- fallback selected;
- user action required.

The prompt should not re-describe all tools every time a provider state changes.

## Test obligations

- Equivalent stable inputs produce byte-stable stable prefix.
- Provider offline changes compact provider state, not the whole prompt contract.
- Compaction preserves active tasks and pending blocked reasons.
- Memory conflict is represented explicitly.

History summaries and artifact-backed spills share prefix-boundary selection: the
latest human request, active append-only authority suffix, and paired tool calls
remain live. A replacement must reduce the full estimated context, including its
summary and reference. Artifact storage must succeed before the canonical rewrite;
a failure or cancellation preserves the original history. The selected host must
provide a durable session artifact writer and an admitted introspect reader.

The unused local output-style registry, environment selector and custom style
file loader are retired. Prompt overrides and admitted profile instructions
retain their existing owners; request assembly does not infer a style from
process-local placeholder state.

Serialization consumes `ContextOptimized` and its supplied cache markers.
The source-only `serialize_prompt_sections` path, which inferred section kinds
and chose its own markers, is retired. Marker selection remains with the
optimizer; serialization remaps markers after empty sections are filtered and
preserves the optimized messages and tool schemas. The duplicate, source-only
`detect_project_languages` helper is also retired; Edge workspace context
continues to use `detect_workspace_context`.

The unused `theme::strip_ansi` source API is retired. Terminal rendering tests
use the same ANSI parser as production width calculation; rendering and
terminal-control behavior remain unchanged.

Admitted Skill instructions are recovered from the existing execution facts when
absent from the actual request history, including ordinary requests after a
pre-turn rewrite and continuation restore. A local compaction flag is not a
presence certificate. A unique activation/result pair carrying the delivered
body, or a valid active recovery frame carrying its bounded rendering, avoids
reinjection. Calls, resource reads, short receipts and user-authored quotations
do not prove instruction delivery. Recovery uses the existing attachment budget
and wire placement without resolving or activating the Skill again, performing
auxiliary inference, or accessing the database. Re-entry limits block repeated
activation of that Skill; they do not instruct premature completion of the task.
The activation owner captures the complete safety-governed body before
model-budget truncation. Normal delivery and recovery derive from those same
bytes; continuation preserves emitted redaction markers without regenerating
them or replaying activation. Existing continuation bodies pass through this
same safety projection when accepted. Client-pipeline invocation facts are
recorded from the complete final governed result after PostToolUse hooks and
successful result persistence; ordinary delivery consumes that same governed
callback body.

Ordinary agent waiting is directly exposed through the canonical `agent.wait`
action. Models need not propose a final answer to invoke an internal completion
barrier. The existing completion owner still prevents finalization before owned
children settle. Mailbox questions and answers use their existing correlation IDs;
provider-owned collaborators retain their distinct advertised resume capability.
