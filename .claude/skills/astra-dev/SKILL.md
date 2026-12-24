---
name: astra-dev
description: "Programmatic Astra engineering workflow for non-trivial code changes. Use when touching Rust crates under crates/, runtime/server lifecycle, turn/tool/prompt behavior, skills, delegation, session journal, MatrixOne state, CLI, deployment scripts, or when debugging Astra tests."
user_invocable: true
when_to_use: "When developing, debugging, or refactoring Astra code; especially Rust workspace changes, runtime/server lifecycle work, tool or prompt behavior, skill discovery, session journal/debugging, cloud sync, delegation, CLI behavior, deployment scripts, or test failures."
arguments:
  - name: TASK
    description: "Bug, feature, refactor, or diagnostic task to perform."
    required: false
  - name: FILES
    description: "Optional comma-separated focus files or crates."
    required: false
allowed_tools:
  - bash
  - read_file
  - grep
  - glob
---

# Astra Dev

Use this as an engineering state machine, not as a project encyclopedia.
The loop is:

```text
Explore -> Integrate -> Execute -> Verify
             ^            |
             |            v
        Re-open only on explicit invalidation
```

Start from the user-visible behavior, not a patch size or an existing design.
Identify the canonical owner, preserve unrelated edits, compare simplifying,
replacing, and leaving the implementation unchanged, then verify the chosen
behavior. A small diff is not a systemic fix by itself.

## Product and Engineering Constraints

- Define defaults, explicit user choices, failure/recovery behavior, and acceptance
  criteria before a non-trivial implementation. Put requested product plans in
  `plans/`; label target behavior separately from what current code proves.
- Treat Astra as a fresh system for APIs and runtime behavior: no old-version
  compatibility, dual reads/writes, legacy parsers, or transitional shims unless
  the user explicitly changes that requirement. Preserve the current MOI Gate
  contract and its constraint tests; never weaken them to pass a change. This is
  not permission to delete live data.
- The core database schema is upgraded in place. A change to a canonical
  `CREATE TABLE` declaration that introduces or alters a table, or a new
  `CORE_SCHEMA_CONTRACT_VERSION`, must append a migration to
  `crates/services/src/schema_migration.rs` that brings a database published at
  the previous contract to the new shape. Use `CreateTable` in the introducing
  version so later steps work across skipped releases. Keep shipped migrations
  immutable and preserve the existing database. On MatrixOne,
  adding or dropping a column rewrites the table. Use `Quiesce` for these changes,
  table retirements and guarded backfills. Prefer a companion table or an
  existing JSON column for large tables such as `agent_events`.
- Consolidate or remove redundant implementations, tables, projections, and tests
  within the changed ownership boundary. Search callers and relevant recent main
  commits; do not expand into unrelated cleanup or optimize for lines deleted.
- Optimize for the real user journey: make success and failure clear, keep drafts
  and recoverable work, and avoid exposing internal mechanisms in product copy.
  Transient failures must not strand a session or prevent a reasonable next step.
- Prefer the simplest design that meets correctness, robustness, and scale. Delete
  unreachable code, unused fields and self-only abstractions; do not suppress dead
  code or retain a parallel path merely to avoid cleaning up its owner.
- Use the requested checkout and branch; create or switch worktrees only when the
  task requires it. Prefer existing OS and deployment facilities over new resolver,
  proxy, retry, or configuration machinery unless a concrete need justifies it.
- For agent behavior, distinguish not executed, execution failed, and executed
  with an unavailable result. Deliver typed, actionable errors and enough context
  to the model, preserving tool access and budget for a reasonable recovery. Let
  the model choose the next step; do not add permanent blanket failures, brittle
  per-tool heuristics, or duplicate control loops. Keep explicit security, policy,
  and unknown-side-effect boundaries intact.
- Honor design and independent-review requirements from the user or applicable
  configured workflow, including model and effort. Do not introduce them merely
  by loading this skill. Follow [review-changes](../review_changes/SKILL.md)
  for required review and model provenance.

## Hard Rule: Structured Control Flow

Do not add production control flow based on natural-language text matching.
Safety, admission, routing, blocking, retry, recovery, evaluation, and state
transitions must use typed facts: enums, `ErrorKind`, `result_class`,
`exit_semantics`, structured tool-result JSON, protocol parsers, AST/token
parsers, or exact machine-owned sentinel fields.

Text matching is allowed for UI display/search and tests of rendered text.
Do not preserve a legacy control-flow parser by calling it a fallback. Typed,
policy-authorized recovery from a current provider failure is a different concern.

## Hard Rule: One Owner, One Wired Path

Before adding a type, service, registry, state machine, observer, table, parser,
or compatibility layer:

1. Search for the existing owner of the fact or lifecycle and name it in the
   execution record.
2. Trace the real product entrypoint to that owner. Unit tests and constructors
   called only by tests are not wiring evidence.
3. Extend the owner when possible. A new owner is justified only by a distinct
   authority, deployment, security, or resource-lifecycle boundary.
4. If replacing a path, migrate its callers and delete the old implementation,
   obsolete schema definitions/shims and tests that only exercised the old island in the
   same change. Do not keep code for unspecified "future extensibility".
5. Report the complexity delta: implementations, status vocabularies, writers,
   tables, compatibility paths, and net code. Added tests do not cancel out a
   second source of truth.

Lifecycle status is owned by the producer that performs the transition. Put
the canonical typed projection on that producer and make CLI, server, UI,
persistence, and wake logic consume it. Consumers must not independently
re-count child states or translate transport events into lifecycle truth. A
fixed-size fanout is one work unit: individual child events are progress, and
only the canonical group terminal transition may authorize parent synthesis.

For persistence, a mock-only test is insufficient. Prove schema bootstrap,
query/transaction semantics, failure behavior, and the public caller against
the real configured database whenever the change crosses that boundary.

## I/O, Scale, and Observation

- Require a current correctness or product reason for each database/network
  operation. Reuse authoritative turn/session facts; keep schema/bootstrap checks
  out of the normal turn hot path when the lifecycle already guarantees readiness.
- Prefer bounded batching and caching where semantics permit. Specify tenant/session
  keys, capacity, invalidation, freshness, and failure ownership; a cache must not
  bypass authorization or revocation. Choose transaction boundaries by atomicity
  and contention, not automatically one per user/session or one global batch.
- For session hot paths, account for new and existing sessions, cold/warm caches,
  and expected thousands to tens of thousands of concurrent sessions. Examine
  queries, pool wait, transaction/lock duration, fairness, backpressure, and memory
  bounds. Avoid new per-session polling or hot-path SQL without a demonstrated
  need. Smaller-scale tests do not prove larger-scale capacity.
- Keep Trace, Explain, Introspect, Reflect, and usage accounting as projections
  of canonical facts, including parent/child runs, routing/judgment/reflection
  calls and paid retries. Explain decisions, applied actions, and observed effects;
  do not claim a logged recommendation changed execution.
- Keep estimates and provider usage distinct; missing usage is not zero. Count
  each physical call once, including auxiliary calls; cache reads and reasoning
  subsets must not be double-counted. Show cache percentage with its denominator
  and coverage; preserve drill-down counts. Do not sum overlapping spans as latency.

## Task

$ARGUMENTS

## Phase 1: Explore Task

1. Run `git status --short`.
2. If focus files are known, inspect both staged and unstaged diffs for them, then run `git log --oneline -10 -- <FILES>`.
3. Trace the affected product journey through its owners, callers, state, and
   failure/recovery boundaries. Use the Ownership Map below; read more when a
   cross-component contract or observed failure requires it.
4. State the task location in one line:

```text
Task: <behavior to change>
Owner: <crate/module>
Boundary: <caller -> owner -> persistence/tool/prompt/test surface>
Prior intent: <what the current uncommitted diff appears to be preserving>
```

Rules:

- Treat uncommitted changes as intentional until disproven.
- If you cannot explain the intent of a previous edit, inspect more before replacing it.
- Do not read every design document up front; load context only when it changes a decision.
- Stop exploring when you can name the owner, contract boundary, and intended behavior.
- When responding to PR feedback, read the latest comments against the current
  head, validate their claims, and record adopted or rejected findings with reasons.
  If remote evidence is unavailable, label that limit instead of claiming freshness.
- Gather related, evidence-backed findings across the affected mechanism before
  implementing a coherent fix; do not repeatedly patch one symptom at a time.

## Phase 2: Integrate Findings

Before editing, convert discoveries into a compact execution record. Do this even
when the task is small; keep it brief for one-file fixes.

```text
Facts:
- <session-stable facts: owner, files, functions, invariants, review findings>

Assumptions:
- <claims that tests or compilation must confirm>

Edit checklist:
- [ ] <file>: <region/function>; <change>; <invariant preserved>

Verification:
- <narrowest command(s) proving the behavior>

Re-open conditions:
- <what would justify returning to exploration>
```

Use an explicit plan before editing when the task touches more than 3 files, more
than 1 crate, runtime plus services, persistence schema, prompt/tool visibility,
delegation, or any user-visible workflow. If the host supports plan mode, enter
it for those cases. Otherwise keep the checklist current.

Information durability:

- Session-stable: user goal, prior edit intent, owning file/module, function names,
  contracts, review findings, and invariants until an invalidation occurs.
- Volatile: line numbers after edits, test output, command output, branch status,
  diff context, runtime state, and anything another process may have changed.
- Do not re-grep a session-stable fact just because it came from a previous review
  or checklist.

Re-open exploration only when one of these happens:

- Target text or local context no longer matches.
- A patch/edit fails.
- Compile or test output contradicts the model.
- The user changes the goal or scope.
- The worktree changes outside your edits.
- A contract boundary is unknown and affects the edit.

## Phase 3: Execute Checklist

1. Work checklist items in dependency order.
2. Immediately before each edit, read the smallest complete local context needed
   to patch safely. Usually this is 20-80 lines around the target, not a whole file.
3. Do not use broad `grep`/`glob` during execution unless it tests a specific
   hypothesis from the checklist or a re-open condition fired.
4. Edit the owning module first. Change callers only when the contract changes.
5. For Rust code, after each logical edit batch run a narrow compile gate:

```bash
cargo check -p <crate>
```

6. Add or update tests at the same layer as the behavior:

- Pure helper behavior: unit test in the owning crate.
- Runtime/turn behavior: focused runtime or turn-core test.
- Persistence behavior: service/storage test plus DB state assertion where applicable.
- CLI behavior: CLI parser/rendering test or focused command test.
- Skill/docs change: frontmatter/path/stale-reference validation, not a Rust build.

7. Remove superseded paths and duplicate/weak tests; retain each still-valid
   contract in the owning test rather than adding another suite around old behavior.
   Review implementation, test, and documentation growth separately: every
   new layer or test should establish a concrete benefit or distinct behavior.
   Report net change when useful, but do not pursue a line-count target.

## Phase 4: Failure Triage

Use the first matching row before widening the search.

| Failure | First check |
| --- | --- |
| Compile error | Visibility/import/type contract drift |
| Test assertion | Whether the test still describes the intended model |
| New behavior never runs | Capability, config, feature, or mode gate |
| Flake | Shared env/global state, time, async task leakage, DB IDs |
| Hang/leak | Spawned task ownership, cancellation token, channel capacity, cleanup path |
| Bad persisted state | Journal event, DB projection, status transition, request_id/session_id chain |
| Prompt/tool regression | Tool surface tier, capability source, selected skill list, budget pressure |

A timeout or flake is evidence to investigate, including connection-pool waits,
lock contention, and fixture lifecycle. Do not call a rerun, a raised timeout, a
smaller workload, or weaker assertions a fix. Bound diagnostic runs and explain
why an expensive run is necessary; avoid repeated long full-suite runs.
For CI, inspect all relevant failed jobs and fix their causes. Do not wait for CI
unless the user requests it or the delivery contract requires its result.

## Phase 5: Verification Gates

Run `make` targets and raw cargo commands from the repository root.

| Change | Gate |
| --- | --- |
| Rust formatting only | `cargo fmt --check` |
| Single Rust crate | `cargo check -p <crate>` plus focused tests |
| Shared Rust API | `cargo check --workspace --all-targets` plus affected crate tests |
| Runtime/server lifecycle | Focused runtime tests, then `cargo check -p astra-runtime` |
| Turn behavior | `cargo check -p astra-turn-core` plus focused turn tests |
| Services/storage/MatrixOne | Focused tests plus real DB validation for changed schema/query/transaction/bootstrap behavior; unavailable required DB evidence means incomplete verification |
| Skills/docs only | Validate frontmatter, metadata JSON, path references, and `.claude`/`.agent` sync |
| Shell/deployment | Run the exact make/script/config dry-run that owns the behavior |
| Frontend/SDK | Use the relevant `package.json` script or existing make target |

Useful focused runtime tests:

| Area | Test target |
| --- | --- |
| Run lifecycle | `cargo test -p astra-runtime server::run::lifecycle::tests -- --nocapture` |
| Server loop host | `cargo test -p astra-runtime server::server_loop_host::tests -- --nocapture` |
| Capabilities | `cargo test -p astra-runtime capabilities::tests -- --nocapture` |
| Delegation | `cargo test -p astra-runtime server::delegation -- --nocapture` |
| Skills | `cargo test -p astra-skills` |

## Delivery Report

End with:

- Behavior changed, not just files changed.
- Why the final model is simpler or more correct.
- Verification commands and outcomes.
- Skipped checks and residual risk, if any.
- What was deleted/consolidated, what remains, and measured benefits versus
  unverified expectations; use comparable workloads for performance claims.

Use coherent reviewed milestones for authorized commits/pushes, not a new PR for
each tiny edit. Re-review material changes after review, preserve valid evidence
for unchanged code, and report CI state without waiting unless asked. Pending CI
is not a pass or permission to merge. Follow AGENTS.md delivery safety: before
every push resolve and report remote URL, source branch, destination ref, and
remote default branch; never push a MatrixOrigin default branch. Keep credentials,
private endpoints, and unsanitized session/benchmark evidence out of commits.

Before creating or editing a PR title or body, save the exact proposed body to a
file and run `python3 scripts/ci/check_pr_metadata.py --title "$pr_title" --body-file "$pr_body_file"`.
This executes the repository's actual PR metadata workflow locally. Preserve the
required `Capability assessment: Updated|Unchanged|N/A: explanation` first
line when rewriting the body, and revise the assessment if the capability impact
changed. A valid Conventional Commit title alone is not sufficient.

## Appendix: Ownership Map

| Area | Owner / anchor |
| --- | --- |
| HTTP server, run lifecycle, delegation engine | `astra-runtime` |
| Main server loop and tool host behavior | `crates/runtime/src/server/server_loop_host.rs` |
| Run lifecycle startup/admission/projection | `crates/runtime/src/server/run/lifecycle/` |
| Delegation sub-runs, retries, pause/resume | `crates/runtime/src/server/delegation/` |
| Capability-gated tool visibility | `crates/runtime/src/capabilities.rs`, `astra-turn-core::tool_surface` |
| Built-in tools and schemas | `crates/astra-tools/` |
| Turn execution/finalization | `crates/astra-turn-core/`, `crates/astra-turn-types/` |
| Prompt blocks and context pressure | `crates/astra-prompts/`, `crates/astra-pipeline/`, `crates/runtime/src/prompts/` |
| Journals, durable tasks, sync, coordination types | `crates/services/` |
| Skill parsing/discovery/invocation | `crates/astra-skills/`, `.claude/skills/`, `.agent/skills/` |
| Thin HTTP/SSE client | `crates/astra-thin-client/` |
| Declarative harnesses | `crates/astra-test-harness/`, `crates/astra-harness/` |
| Frontend/admin surfaces | `web/`, `packages/sdk/` |

## Appendix: Astra Invariants

| Domain | Rule |
| --- | --- |
| Cargo | Workspace lives at the repository root; raw cargo commands run from there. |
| Errors | Library code uses `thiserror`; include operation, entity ID, and source context. Log at HTTP/CLI boundaries. |
| Persistent state | State transitions are explicit status fields and traceable through session/run/event IDs. |
| MatrixOne | Use `astra_core::resolve_database_name`; avoid hardcoded DB names and JSON-column WHERE filters. |
| Tools | Visibility is surface plus capability requirements. Do not add parallel allowlists when catalog metadata can express the rule. |
| Delegation | Parent/child runs preserve request constraints, cancellation, pause flags, mailbox routing, and journal/progress evidence. |
| Tests | Tests run in parallel. Own IDs/env, reset global state, and never rely on order. |
| Skills | A skill must add non-obvious workflow. Delete command wrappers and stale README-style docs. |

## Appendix: Sibling Skills

| Need | Skill |
| --- | --- |
| Review an uncommitted/branch/commit diff | `review_changes` |
| Audit failure paths, reachability, resource leaks, hung waits | `unhappy_path_audit` |
| Verify completion evidence after implementation | `verify_task` |
| Diagnose session stalls, tool failures, token usage | `analyze_session` |
| Reduce prompt/tool/skill context bloat | `optimize_prompt` |
| Audit edge/cloud sync integrity | `audit_cloud_sync` |
| Trace delegated agents/sub-runs | `trace_delegation` |
