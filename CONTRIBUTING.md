# Contributing to Astra

Thank you for helping improve Astra. This guide defines the shortest path from
an idea to a reviewable pull request. Detailed setup, testing, and architecture
documentation remains in [`docs/`](docs/README.md).

Participation in this project is governed by our
[Code of Conduct](CODE_OF_CONDUCT.md).

## Before you start

- Search existing issues before opening a new one.
- Use the repository issue templates for bugs, features, documentation, and
  questions.
- Open an issue before substantial behavior or architecture changes so the
  runtime contract and implementation can evolve together.
- Read the relevant contract in [`docs/design/`](docs/design/README.md) before
  changing lifecycle, execution, policy, context, trace, Runner, or storage
  behavior.

## Set up a development environment

The repository pins Rust in [`rust-toolchain.toml`](rust-toolchain.toml) and
Node.js in [`.nvmrc`](.nvmrc).

```bash
cp .models.yaml.example .models.yaml
make dev-init
# Configure embeddings in .env and a model in .models.yaml.
make build-cli-debug
make dev-start
make dev-status
```

The default is deliberately Server-only. Bootstrap/login with
`./target/debug/astra` before the first Edge start, then use
`make dev-start-server-edge` when Web or Server tests need local files, shell,
Git, or private-network access through the User Runner.

See the [developer setup](docs/quickstart/development.md) and
[development workflow](docs/guides/development-workflow.md) for prerequisites,
runtime profiles, and troubleshooting.

## Make a focused change

- Keep one canonical implementation for each behavior; remove superseded
  paths rather than adding a second source of truth.
- Preserve explicit boundaries between the agent kernel, Server, CLI, and
  User Runner.
- Add or update tests at the narrowest layer that owns the behavior.
- Update design or reference documentation when a public contract changes.
- Never commit credentials, local `.env` files, generated build output, or
  benchmark data containing private inputs.

## Validate the change

Run the smallest relevant check while iterating, then the appropriate broader
gate before opening a pull request. `make test` includes online lanes and is not
the default inner-loop command:

```bash
make format-check       # Rust formatting
make lint               # clippy with warnings denied
make check              # repository static checks
make test-offline       # offline Rust, SDK, Web, and profile tests
make test-contract      # HTTP, admin, and configuration contracts
```

Database, live-provider, and system tests are opt-in. Run them only when the
change touches their boundary; see the [testing guide](docs/guides/testing.md)
for the correct lane. Pull requests from forks must remain testable without
repository secrets, so live-provider coverage must have a deterministic
offline path or stay in an explicitly optional lane.

Use a draft pull request to share work in progress. Drafts check the PR title,
capability assessment, repository metadata, documentation, Actions workflows
and Rust formatting. Builds, tests and live regression wait until you
select **Ready for review**. No extra commit or maintainer comment is needed.
Converting back to draft requests cancellation of active work. Required checks
can show as expected while the PR is a draft. See [draft CI](docs/guides/repository-automation.md#draft-pull-requests).

For ready pull requests, CI routes required checks by the files changed:

| Change area | Heavy checks selected |
| --- | --- |
| Documentation and repository governance | Lightweight repository contracts only |
| Rust crates | Workspace static checks plus affected offline shards; shared runtime paths also select online tests |
| `packages/sdk/` | SDK and Web (the local SDK consumer) |
| `web/` | Web |
| Terminal-Bench harness scripts | Harness contracts |
| CI routing, workflows, or an unavailable diff | All checks (fail-safe) |

Required check names remain present when their heavy work is skipped, so this
routing is compatible with branch protection and the merge queue. The routing
contract and its tests live in [`scripts/ci/`](scripts/ci/).

The required online core aggregate requires the frozen MOI consumer journey
unless scope classification explicitly excludes it. See the testing guide for
the exact scope.

CLI tests build and run all library/binary unit tests plus the offline
`cli_pipe`, `process_supervisor`, `shell_execution_boundaries`,
`cli_mcp_setup`, `worktree_lifecycle`, and `stdio_approval` integration
targets once, after building the standalone mock MCP server. Five protected
check labels require that same completed job; they do not repeat setup, builds,
archive downloads, or tests.
Failed, cancelled, or unexpectedly skipped required execution fails closed.
Caches retain existing trust boundaries, and ordinary fork PR tests run without
privileged access. The separate optional live-model regression grants provider
credentials only to explicitly trusted fork name/ID pairs from its base-owned
workflow. Trusting a fork also trusts its code writers; see the
[harness guide](crates/astra-test-harness/README.md#small-automatic-live-regression).
JUnit timings are retained on success and failure to assess total CI
cost. Rerunning a failed CLI execution repeats the combined build/test job;
there is no archived-test fallback or artifact-expiry dependency.
The three ignored production-supervisor smokes use one additional nextest
invocation, with exact names and separate serial test processes. They use the
strict profile without retries, preserving the complete inventory's CI JUnit
file and avoiding three separate Cargo test builds.
On macOS, the default terminal-reader lane runs the CLI Bash regression using
its existing test executable. PR authors in a static contributor ID allowlist
can attempt one self-hosted ARM bundle for default PTY/Bash, workspace coordination and
the native Mio readiness regression.
Main pushes default to hosted; operators may enable a separate isolated main
runner with `ASTRA_MACOS_MAIN_ENABLED=1`. Develop pushes and release builds
remain hosted. The PR mini shares a persistent account and toolchain and must
never serve as the main runner.
An IDC route gets a 60-minute queue/discovery budget and never switches to
paid hosted Macs automatically. Queue, setup and control failures fail the
required checks; fix the cause and **Re-run all jobs** to create a fresh attempt.
If only Linux work failed, **Re-run failed jobs** reuses the successful Mac
producer for the same run and tested SHA.
Other known authors and default-hosted pushes use one Mac bundle that shares
checkout, toolchain setup and Cargo artifacts across the native checks. Full
production reflow, dev-tty and portable vendored units stay on Linux. Linux
execution starts independently. The ordinary workflow retains required checks
and fork approval; no App or custom check source is needed.
See [runner operations](docs/guides/repository-automation.md#self-hosted-macos-tests)
for dispatch bootstrap, budgets, queueing and rollback.
The lint gate retains restored artifacts; age-based cleanup is not a lint prerequisite.

For fork pull requests, an update may require maintainer approval before the
replacement test run can enter the normal concurrency group. A separate
trusted-workflow-revision controller cancels active runs for earlier heads
without waiting for replacement-run approval. The controller never checks out
or executes pull request code; the
required test workflows remain low-privilege `pull_request` workflows. Normal concurrency
groups use the pull request number, so identically named branches in different
forks remain isolated. Each synchronize event cancels only its exact `before`
head and is intentionally not coalesced, so rapid pushes cannot make an older
controller cancel a newer generation or skip an intermediate cleanup. Jobs that
must run after scope-classification failure use `!cancelled()` rather than
`always()`, preserving fail-safe coverage without making superseded work resist
cancellation.

## Open a pull request

1. Rebase the feature branch on the current `main` branch.
2. Use a Conventional Commit-style PR title, for example
   `fix(runtime): preserve trace ordering after reconnect`.
3. Complete the pull request template, including architecture delta, public
   entrypoint, unhappy paths, and database verification where relevant.
4. Link the issue and describe user-visible behavior and compatibility impact.
5. Wait for required CI and code-owner review before merging.

By contributing, you agree that your contribution is licensed under the
[Apache License 2.0](LICENSE).
