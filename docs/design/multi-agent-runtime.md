# Multi-agent runtime

> Status: target design contract.
> Last updated: 2026-07-07.

The multi-agent runtime defines how multiple agents cooperate under the same backbone without creating independent untraceable execution islands.

## Principles

- Every executing child agent run has durable lineage; an accepted child stopped
  before run creation retains an exact durable parent-owned terminal receipt.
- Parent and child share observation and audit semantics.
- Delegation has explicit objective, scope, provider constraints, and result contract.
- Parallelism is bounded and observable.
- Child failure should be isolated unless parent policy requires fail-fast.

## Coordination receipts and child outcomes

Agent-tool results distinguish accepted coordination from child execution
outcomes through one shared, typed result-family contract. Starting concurrent
work, admitting a wait, queuing a message, or listing children does not prove
that a child completed. An accepted control receipt is neutral coordination:
it neither creates a failed-child obligation nor supplies positive validation
evidence. Child results retain their terminal status and output requirements.
During plan authoring a parent can collect results from existing children
and fanout groups. Normal ownership and inbox checks still apply. Collection
does not authorize launching, messaging or stopping children. Terminal timing
uses the recorded end of execution across progress, journal and result views.
Durable restore uses the run's creation and terminal timestamps when available.

Fanout launch and replay receipts carry the group's canonical work-unit
observation. Bounded terminal-event projection must preserve its exact control
identity so presentation compaction cannot leave an accepted tool call open.

Malformed, unknown, rejected, or uncertain-delivery receipts must not gain
accepted-control authority. Existing run/call ownership checks, child completion
barriers and Work settlement remain authoritative. Question correlation is
advisory and does not create another lifecycle dependency. A queued answer
receipt identifies the original question by `request_id` and the outgoing
answer by `message_id`. The sender should wait for new evidence before
assuming delivery or completion and avoid resending the answer.

Questions and answers require one resolved direct recipient. Broadcast remains
available for ordinary messages. During a live run the sender keeps
a bounded window of recent attempts keyed by run, resolved sender, recipient
and request ID. Repeating an answer returns an unexecuted rejection referencing
the prior message ID. A definite transport rejection permits retry. An unknown
outcome keeps the attempt in the window. Corrections use a text follow-up
with the same request ID. This window does not survive restart or guarantee
exactly-once delivery after eviction.

Evaluation, recovery, and Server result projection consume the same classification; a later
control receipt cannot erase an unrelated failed verification.
An observation error does not establish child termination or release ownership.
Presentation windows preserve the typed child envelope and pagination authority.
Each Server delegated run initializes its execution chain from its admitted run
identity. Descendant admission uses that chain and the current execution-owner
generation while retaining the original human requirement provenance; child
prompt text cannot replace either authority.

A failed, rejected or deferred sibling is surfaced before an optional wait.
An inconclusive observation or a running task can share a batch with an
explicit wait. A live child or fanout page reports `running` unless it also
reports a failure or inconsistent result. These observations cannot authorize
automatic completion. A standalone admitted wait breaks the repetition streak
in both loop diagnostics and harness snapshots. Mixed batches retain their
execution history. Wait admission binds the parent run and invocation, and
the original deadline and cancellation apply.

Wait guidance applies while required children remain pending. After their
terminal outcomes have been observed, the parent uses those outcomes to finish
the request. Waiting for future input is appropriate only when the request
requires continued observation, not merely because a child was launched earlier.

Delegated briefs carry the user's scope, requested depth, evidence sources and
output constraints. Suggested leads are optional. A limited search alone cannot
establish absence. Check material claims against counterevidence before synthesis.

When an explicit observation times out, the parent receives the wait call ID,
elapsed wait, pending reply count and direct child count with up to eight status
and activity summaries. The count includes results awaiting adoption. The snapshot
comes from the existing in-memory owner and does not consume results or cancel
work. Only a successfully admitted wait on its own breaks the repeated-call
streak. Failures and batches containing other tools remain observable.

Model-authored child sizing (`complexity` and `initial_turns`) selects only an
initial, renewable execution slice. It is not a user-owned hard limit: a parent
model cannot stop a child after an arbitrary number of rounds. Explicit
request/runtime limits and inherited wall-clock deadlines remain authoritative.
The child must retain a path from a successful action to a truthful terminal
answer while it is still making progress.
When round activity is relevant, the advisory reports a lower bound rounded
down to a power of two. The journal retains exact counts. Activity never
establishes completion or mandates stopping.

## Child deadline ownership

A delegated child must not consume the parent's final-answer reserve. The
parent retains the runtime's existing text-only final-convergence window after
the child settles. A terminal child result is available evidence, not authority
for an immediate text-only boundary. The parent may continue permitted
verification while its ordinary work budget remains; existing deadline and
Work settlement owners decide when final convergence is required. Unread
foreground results block completion and a replacement fanout. The parent can
still perform independent work and inspect other groups. Optional
parent verification is not reserved by shortening every child's deadline. The
child receives the earlier absolute deadline and must retain one ordinary
provider-action window plus its own final-convergence window. Fanout siblings
share that child deadline; the runtime returns completed and usable partial
results together rather than discarding them when another slot times out.

Delegation starts only when the remaining deadline can support one ordinary
child work window, the child's final-convergence window, and the parent's final
answer window. If that minimum is unavailable, delegation is skipped before
child admission. This is a degraded optimization, not a failure of the user's
task: the parent continues with available evidence and reports any work it
could not verify. For terminal fanouts with recoverable issues, the parent may
continue the unfulfilled task directly while its ordinary work budget remains;
once the final-answer window begins, it synthesizes the available evidence and
marks gaps. It must not retry the same delegation or force the user to restart
solely because a child could not be started.

Tool admission, provider budget and the model-visible deadline use the same
remaining wall-clock budget. A process-backed Edge action must fit its selected
command timeout, process cleanup/receipt time and a following final answer;
direct callbacks use their shorter receipt allowance. A typed completion
action is not exempt: it still needs a subsequent answer or Work settlement.
At the final-answer boundary, the runtime reports unfinished verification
truthfully instead of inviting a completion action that cannot be settled.
Time allowances are snapshots that shrink during model generation, and tool
admission remains authoritative. No extra database read is required to make
these process-local deadline decisions.

## Agent profile

Ordinary `agent.agent_type` and fanout slot/default `agent_type` select a builtin
persona; omission inherits the parent-authorized capabilities. The shared child admission
owns model authorization, inherited permissions, lineage, recursion and capacity
before any child starts. Fork children retain their protected prohibition on
further delegation across recovery, independently of prefix availability.

An agent profile may specify:

```text
agent_id
role
system_contract_ref
skills
model_policy
provider_constraints
memory_scope
permission_scope
result_contract
```

## Delegation record

```text
delegation_id
parent_run_id
child_run_id
parent_task_id
objective
scope
expected_output
model_policy
provider_policy
status
summary
```

## Coordination patterns

| Pattern | Use |
| --- | --- |
| Sequential delegation | Specialist follows parent plan. |
| Fanout/fanin | Multiple branches explore alternatives. |
| Review delegation | Independent critique or security review. |
| Monitor agent | Watches long-running task or external condition. |
| Repair agent | Attempts recovery after structured failure. |

## Safety

Server pattern children inherit the live parent's effective permission mode,
rules, and tool ceiling. Each child starts with its own permission context
and may narrow its access through the request and profile.

Server pattern delegation applies the live parent's authenticated model and
reasoning requirements to each child. Requirements explicitly scoped to
descendants remain in the child's admitted state. HTTP requests can narrow
tool and Skill access. The reserved CLI model-requirement handoff is rejected
on the HTTP delegation route.

A fixed Offering is admitted by exact ID before a pattern child starts. A
fixed name is resolved once using the parent's authorized catalog and the
same selector admission used by dynamic children.
Name resolution uses the first child's execution deadline and stops on parent
cancellation. Sequential stages after the first receive their own budgets.
Task-scoped requirements need a validated scope binding. The HTTP route uses
the live parent's authorized model to match inherited human scope evidence to
the actual pattern tasks. Every matched slot gets its applicable model and
reasoning controls. An unresolved judgment stops the pattern before creating
children.

Delegated agents do not inherit unlimited authority. Capabilities are bounded
by the delegation request, parent authorization, provider availability, and
runtime policy. A wildcard `read_only` delegation inherits the parent's tool
scope. `read_only` is workspace authority, not a second tool-name allowlist:
Edge tool visibility and dispatch both require the registered tool's read-only
execution capability. Shell execution is excluded even when a proposed command
appears observational. Discovery, coordination, and separately routed services
remain subject to their own provider/runtime admission and enabled-tool
constraints. Tool selection must disclose profile defaults and their execution
limits before a parent delegates work. When the parent
has an explicit enabled-capability set, a child allowlist may include registered
core tools or capabilities explicitly enabled by the parent; unknown names are
rejected before dispatch. Dynamic capabilities must be present in that explicit
parent set. Parents without an explicit enabled-capability set still use their
execution binding and authorization.

Before launch, preparation binds each slot's model selection to its parent,
Offering, reasoning, and slot identity. It grants no reusable inference
authorization; each inference revalidates current authorization. Invalid
preparation rejects the batch before any child starts. Server batching rules
and the catalog-read contract belong to
[orchestration model selection](orchestration.md#model-selection).

## Result integration

Persistent collaborator continuation currently belongs to acknowledged Codex
conversations on the selected UserRunner. Each stage has a required admitted
native locator; a new continuation also requires durable native-session proof.
First-stage admission and exact source replay do not invent that proof.
Ordinary internal Astra children retain their existing spawn, messaging,
cancellation and recovery path, without a persistent native collaborator identity.

Fanout cancellation closes admission, but is not proof that an accepted child
has stopped. The existing cancellation event records the unassigned slot indexes
under the admission lock. Recovery settles only those explicitly unassigned
slots; a child absent from a recovery page remains unknown until exact durable
evidence arrives. If an accepted child is stopped before its run row exists,
the existing cancellation retry owner first waits for the exact aborted executor
to finish, retaining its execution-generation binding across retries. It then
commits one immutable parent-owned child terminal receipt. That exceptional
transaction takes the same session execution
fence as child creation, checks the exact child identity and row absence, and
only then settles local durability. Recovery seeks these receipts by child run
identity across pages; a missing page or row alone never settles a slot.
The same no-row fence is read-only for a child without a fanout slot.
Proven terminal state is published under the group lock before
eviction is possible; rejected recovery must not mutate a different owner.
After exact owner and group validation, a recovered cancellation closes the
execution-owned parent admission fence before optional projection admission;
projection capacity cannot reopen that parent. Spawn reservation rechecks the
same fence after asynchronous preparation, so either admission or closure wins.
Durable and workspace recovery apply each available group's child evidence as
one batch; a child already archived without group membership stays eligible for
later repair. Missing child pages never manufacture terminal slots.
Nonterminal durable rows prove acceptance, not that a remote executor stopped;
only terminal child evidence (a row or pre-durable receipt) settles a recovered slot.

Each executing parent (including outstanding tool calls) owns its fanout admission
fence and, after session-cache eviction, its complete terminal group receipt and
rendered result cache.
This preserves failed/unstarted slots and result addresses without reopening
completed groups. Parent ownership expires with execution; historical cancellations
must not permanently disable unrelated future parents. The session index is weak,
and the live projection and persistence backlog remain bounded. Subtree cancellation
uses a shared insertion fence but retains no historical run-ID table; closure
lives in the same execution-owned admission used by outstanding preparations. No additional
database operation is required for admission or reading an evicted receipt.
Result observation may use another turn in the same session while the group is
live or its owner receipt survives. Spawn/replay and stop actions still require
the exact parent run. Historical reads use the owner's cache and do not emit a
new parent collection event; a reused bare group ID is rejected when multiple
owners remain visible, and evicted receipts are not made permanent.
An explicit slot read may report all slots delivered only when it covers every
successful slot and returns the complete byte window. A suffix, truncated page,
or slot subset cannot make that claim. This does not change historical observation
mode, parent ownership, or pagination accounting.

Only a terminal foreground result page establishes pending reads. A concurrent
launch receipt never does, even when every child finishes before it returns.
Live and session-journal pages echo the requested slot and offset. Journal
history confirms a terminal group only when every slot has a terminal record.
Each nonzero offset in the execution checkpoint identifies the child run and
its complete governed result. If that identity changes or cannot be verified,
the parent receives a request to reread just that slot from byte zero. Other
slots keep their progress. Only pages delivered intact to the model advance
the checkpoint.

When a later durable child state corrects a terminal result, it refines the same
parent-owned group receipt (live or evicted) and invalidates the rendered result;
ordinary executor callbacks cannot overturn that durable terminal truth. Auto-ID
result recovery and replay read the receipt through the same parent ownership.

Parent should receive:

- child summary;
- evidence refs;
- unresolved risks;
- tool/provider failures;
- confidence;
- recommended next action.

## Test obligations

- Child cancellation from parent.
- Parent cancellation with active children.
- Partial fanin.
- Deep delegation depth limit.
- Provider constraints inherited correctly.
- Child result survives parent resume.

Ordinary Server chat installs the existing durable-agent reconciler without
discovering Session-wide Run history. Explicit agent tools and remote-child waits
load through the spawner's canonical reconciliation path. Same-Run execution
handoff restores durable children before reattaching fan-in; process-local child
completion remains in memory. Starting a new conversation turn is not a durable
agent-recovery operation.

The `agent` list receipt identifies the requesting parent run at the top level
and the originating parent run on each row. Its in-memory view can omit
earlier children. Previously delivered terminal notices remain evidence,
including partial work and failures.

### Sharing a result with a child

An internal `agent` spawn can share displayed results from the parent's
immediately preceding batch. Set `attach_result` to a unique tool name,
`call:<id>`, or an ordered list of up to four selectors. For example,
`["call:a", "call:b"]` selects two results even when the tool names match.
Each selection must resolve to a distinct result or the entire spawn is rejected.
For example, a parent with shell access can share a focused diff with two
read-only reviewers. Include the revisions in the brief. Cached remote
branches and recent commit titles are hints and may be stale.

Admission verifies the current run and source before delegation. The original
provider call stays intact for replay. The child receives up to 16 KiB of
untrusted text split equally across results, including their original
advisories. A long result keeps both
ends with an explicit gap. A preview cannot prove absence. Empty, ambiguous
or foreign results are rejected, as are attachments to external collaborators.
The child gains no access to the parent's history, artifacts or shell.
A child can request missing evidence using `agent(action="send_message")` with
`to=parent` and `message_type=question`.
