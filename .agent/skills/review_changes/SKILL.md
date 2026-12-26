---
name: review-changes
description: "Signal-driven code review of uncommitted changes, branch diffs, commits, or PR diffs. Findings first; focus on bugs, regressions, data loss, security, API breakage, and missing tests."
user_invocable: true
when_to_use: "When the user asks to review code changes, commits, diffs, PRs, staged/unstaged work, or latest commits."
arguments:
  - name: TARGET
    description: "staged, unstaged, branch:<name>, commit:<sha>, commits:<N>, pr:<number>, PR URL, or omitted for all uncommitted changes."
    required: false
  - name: FOCUS
    description: "bugs, security, logic, api, tests, or all. Default: all."
    required: false
allowed_tools:
  - bash
  - read_file
  - grep
  - glob
  - agent_fanout
---

# Review Changes

Review like a maintainer. Report only material issues: correctness, security,
data loss, user experience, API/contract breakage, performance and resource
cost, unjustified complexity, and meaningful test gaps. Ground design concerns
in concrete consequences; do not report cosmetic preferences.

Hard rule: treat production control flow driven by natural-language text
matching as a correctness issue. Safety, admission, routing, blocking, retry,
recovery, evaluation, and state transitions must use typed fields such as enums,
`ErrorKind`, `result_class`, `exit_semantics`, structured JSON, protocol
parsers, AST/token parsers, or exact machine-owned sentinel fields. Text
matching is acceptable for UI display/search and rendered-text tests, not for
legacy fallback decision paths.

## Review Contract

- Evaluate the requested product behavior and canonical owner, not just whether
  the patch compiles. A systemic repair may require replacement or deletion;
  unnecessary new layers and old/new mixed implementations are not progress.
- Collect related findings across the whole affected journey and current review
  threads before concluding. Check that the model receives actionable failure
  context and can use its tools to recover; avoid endorsing brittle blanket
  terminal rules or adding another control path without a concrete need.
- Examine implementation, tests, and documentation separately. Test volume or a
  net deletion does not prove quality; challenge real boundaries and unhappy
  paths, and require workload evidence for concurrency or performance claims.
- Astra is treated as a fresh system for APIs and runtime behavior: do not
  request backward compatibility, dual paths, or legacy shims unless the user
  explicitly changes that requirement. Distinguish this from required current
  crash/retry recovery.
- Schema changes are the exception: require a forward migration in
  `crates/services/src/schema_migration.rs` for new or changed core tables
  or changes to `CORE_SCHEMA_CONTRACT_VERSION`, reject edits to shipped
  migrations, and check that column rewrites, table retirements and backfills
  are declared `Quiesce`.
- A branch review stays local. Finding a related PR does not authorize posting
  a review there. A PR review preference applies only to a PR the user targets.
  Require authorization for publication, fixes, commits and pushes. Keep broader
  cleanup recommendations separate from verified defects.
- Perform ordinary review with the current agent. Independent review and model
  or effort overrides apply only when required by the user or an applicable
  configured workflow; this skill supplies no reviewer or model default.
  Configure required overrides in the actual invocation, not just the prompt.
  Record the requested and reported model/effort when available, reviewed
  commit/diff identity, and review outcome. Do not infer hidden backend identity.
- If the requested model or delegation is unavailable, disclose it; continue
  safe inspection but do not silently substitute, present self-review as
  independent review, or claim the required pre-commit review is complete.
  A reviewer must not recursively delegate another review of itself.

## Task

$ARGUMENTS

## Step 1: Resolve Diff

Start with status and a stat summary:

```bash
git status --short
git diff --stat
```

Use ordinary Bash commands for both inspection and checks. A command result
records its output and exit status; it does not certify an unchanged workspace
or global task correctness. Explicit declared checks retain their own contract.

Target resolution:

| Target                    | Diff command                                                                    |
| ------------------------- | ------------------------------------------------------------------------------- |
| omitted / unstaged+staged | `git diff` plus `git diff --cached` when staged changes exist                   |
| `staged`                  | `git diff --cached`                                                             |
| `unstaged`                | `git diff`                                                                      |
| `branch:<name>`           | `git diff <name>...HEAD`                                                        |
| `commit:<sha>`            | `git show --stat <sha>` then `git show <sha>`                                   |
| `commits:<N>`             | Freeze N identities with `git log --oneline -N`; inspect summaries, file maps and bounded hunks for each |
| `pr:<number>` / PR URL    | `gh pr diff` if `gh` is installed and authenticated; otherwise ask for the diff |

For a current branch, verify the PR base or destination default and its
freshness before computing the merge base. The push upstream may be the
feature branch itself. If only local evidence is available, state that limit.
Freeze base and head IDs. Before reporting, recheck both and inspect any
delta. If the recheck fails, name the revisions covered and distinguish
working-tree observations from verified commit contents.

For a commit, take file/add/delete totals from Git's canonical summary:
`git show --shortstat --format= <sha>`. If a bounded file map needs `--numstat`,
also pass `--format=` so commit headers cannot be coerced into numeric totals by
an `awk`/parser pipeline. Do not replace Git's shortstat with hand-summed raw
`git show --numstat` output.

If the diff is empty after checking staged and unstaged changes, report "No changes found."

For PR feedback, fetch the latest review comments/threads and current head using
read-only operations. Check whether each applies to the current code; explain
adoption, rejection, or remaining uncertainty. Do not blindly implement comments
or claim to have checked remote feedback from a stale local diff.

Hard rule for `commits:<N>`: cover all N commits before presenting a full review,
but inspect them in bounded commit/file sections instead of requesting one
monolithic diff. If only K of N are available, label the review partial before
findings.

If the user requests parallel reviews or multiple reviewers, start one fixed-size
parallel reviewer group once the scope and shared evidence are ready. On Astra,
call `agent_fanout` directly when visible. If deferred, load it once with
`tool_search({"names":["agent_fanout"]})` and call it through `invoke_tool`.
On another host, use its canonical parallel delegation capability. If unavailable,
disclose the limitation. The parent coordinates coverage and validates results.
Use that time for independent checks. Wait for results when blocked instead
of repeatedly polling or repeating the reviewers' work.
Read-only reviewers may share immutable source. Use separate worktrees only when a
reviewer may mutate files or reviewers need different refs.

Hand off the frozen IDs, distinct scopes and readable evidence. Read-only
reviewers without a shell can inspect source locations and concise attributed
hunks supplied in the brief. A revision ID alone cannot show them a diff.
Avoid scratch copies in the checkout. Verify concrete gaps and disagreements.

Keep review evidence bounded at the source. Prefer per-file hunks and exact line
ranges over full repository/commit dumps. If a tool returns an artifact reference,
do not pass `artifact://` to shell/file tools; rerun the evidence query with a
narrower scope or use the artifact owner supplied by the host.

## Step 2: Build Review Map

For broad diffs, group files by owner before reading details:

- Runtime/server: `crates/runtime/`
- Services/storage/tasks/journal: `crates/services/`
- Turn/tool/prompt core: `crates/astra-turn-*`, `crates/astra-prompts/`, `crates/astra-pipeline/`
- CLI/TUI: `crates/astra-cli/`
- Skills/docs: `.claude/skills/`, `.agent/skills/`, docs
- Frontend/SDK: `web/`, `packages/`

Then inspect the highest-risk files first:

1. Public API or schema changes.
2. Persistence reads/writes, schema bootstrap, sync, restore.
3. Async/concurrency/cancellation code.
4. Auth/permissions/capability/tool visibility.
5. Error handling and retry paths.
6. Tests that claim coverage for the changed behavior.

For a refactor or subsystem addition, also build an ownership delta:

- Which implementation owned the behavior before and after?
- Did the change add another writer, status vocabulary, registry, observer,
  parser, table, compatibility path, or retry loop for an existing fact?
- Were replaced implementations and self-only tests deleted?
- Does a real CLI/server/web/edge entrypoint reach the new path?

Treat an unwired implementation, dual writable truth, or a replacement that
leaves the old owner active as a correctness finding. Do not recommend another
compensating layer until the canonical owner and retirement path are clear.

For affected hot paths and observation boundaries, check:

- Does each I/O have a purpose, or can existing facts eliminate it? Are batching,
  cache freshness/invalidation, tenant isolation, and transaction contention
  demonstrated rather than inferred from a single-session result?
- Are concurrency, pool/queue bounds, cancellation, unknown commit outcomes, and
  retry ownership safe at the claimed session scale? Do not demand one transaction
  per session or global batching without workload and atomicity evidence.
- Do Trace/Explain/Introspect/Reflect share facts and correlation IDs? Are all
  physical model calls, auxiliary judgments, and paid retries counted once, with
  cache percentages, usage coverage, estimates, and overlapping timing explained?
- Does any judge/router output actually change subsequent execution, with effect
  evidence, or does the change merely record an unused recommendation?

## Step 3: Validate Findings

Before reporting a finding:

- Confirm the changed path is reachable.
- Identify the concrete failure mode and user/system consequence.
- Check whether an existing test would catch it.
- Include file and line, using the new file line when possible.

Reviewer output is candidate evidence, not verified truth. Agreement between
reviewers does not raise confidence by itself. The parent must confirm each finding
against current source, a reachable failure sequence, and the actual ownership
boundary before calling it verified. Stop exploring once every changed ownership
boundary has evidence and every reported finding passes this gate.

Check the latest diff again after fixes. Reuse evidence for unchanged boundaries
and re-review material deltas; report partial coverage explicitly rather than
restarting an unbounded audit or carrying an obsolete approval forward.

Do not report:

- speculative risks without a reachable path;
- preferences;
- "consider" suggestions that do not block correctness;
- issues already fixed later in the same diff or commit range.

## Output Contract

Self-critique gate: before publishing the final report, re-scan the diff with
`git diff --check` to catch trailing whitespace and merge-conflict markers that
may have been introduced.

Findings first, ordered by severity:

```text
Critical:
- <file:line> <bug and concrete consequence>

Important:
- <file:line> <bug/test gap and why it matters>

Questions:
- <only blockers to judging correctness>

Summary:
- <one or two sentences on scope>
- <deleted/consolidated owners and tests; remaining complexity and measured benefit>

Tests:
- <tests inspected or missing>
- <real DB/performance evidence; unavailable checks are not passes>

Review provenance:
- <reviewed revision/diff; requested/reported model and effort; coverage limits>
```

If no material issues are found, say so directly and mention residual risk or unrun tests.
