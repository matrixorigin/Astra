# Safety and permissions

> Status: target design contract.
> Last updated: 2026-07-07.

Safety owns permission policy, sandbox boundaries, side-effect classification, trust posture, and fail-closed behavior.

## Principles

- Local executor capability is never implied by server execution.
- Side effects are classified before execution.
- Permission denial is explicit and recoverable when possible.
- Unknown executor-gated capability is denied.
- Raw debug data is opt-in and short-lived.
- Safety failures should isolate the affected action before stopping the whole run.

## Side-effect classes

| Class | Examples | Default handling |
| --- | --- | --- |
| Read-only | read file, status query, introspect | allow if provider and policy allow. |
| Local mutation | write file, shell command, git change | require local provider and permission policy. |
| External read | web fetch, MCP read, API query | provider and data policy. |
| External mutation | deploy, ticket update, DB write | explicit approval/policy. |
| Dangerous action | destructive shell, credential exfiltration, unsafe network | deny or require high-trust approval. |

## Sandbox boundary

Server sandbox and Edge local workspace are different providers. A server sandbox does not inherit user-local authority unless explicitly bound.

An approval-driven sandbox retry requires a producer-reported sandbox denial
and a confirmed non-execution fact. Tool output text, a completed command, or
an uncertain outcome cannot authorize another execution.

Shell preflight reports a concrete operand when its file access is established.
When a protected-path rule blocks a command with unresolved file access,
preflight reports the uncertainty and the fact that execution did not start.
When available, it includes bounded, credential-redacted matched command text.

A read-only child has an inherited execution ceiling, not a shell-text promise. Bash, PowerShell, detachable shell, and environment-lifetime background execution are unavailable in that child. This is deliberate: a general shell cannot be made safely read-only merely by mounting the workspace read-only because sockets, special files, helper binaries, and races can still cross the boundary. Typed read tools remain available, and command-backed skill verification is reported as unavailable rather than executed. Provider tools, project hooks, and skills must still respect the read-only ceiling. A parent approval cannot turn the ceiling into write authority.

## Plan mode

Plan mode blocks mutating and externally dangerous actions by default while preserving read/introspect ability.

## Permission sync

Permission decisions should be durable enough to explain later behavior and scoped enough to avoid accidental broad grants.

Record:

- user;
- session/run;
- tool/capability;
- provider;
- decision;
- scope;
- expiration;
- reason.

## Workspace removal

CLI and Server Bash preflight use the same parsed removal targets. Recursive
removal of the active checkout or an ancestor is refused for resolvable literal
paths, including in Bypass. Git resolves successive `-C` directories in order.
The check follows them, resolves symlinks for Git targets, and accounts for
Git accepting a unique trailing part of a checkout path. Use an absolute path
to distinguish another checkout with the same name. Removing a symlink with
`rm` removes the link itself.

A forced Git worktree removal needs a known destination before launch.
An expansion that could supply both force and a target is also refused.
Inspect the checkout and its changes first. Prefer ordinary Git removal so
Git can protect uncommitted work. An authorized cleanup of a different,
explicitly named checkout still follows the existing Git policy.

This is an accidental deletion guard. It cannot infer arbitrary script effects
or turn natural-language exclusions into filesystem policy. Checks follow
command order. Comments and unrelated expansions do not disable them. If an
earlier directory change or a launcher makes a literal removal target
ambiguous, use a separate command with an explicit `workdir` or an absolute
target. A later directory change cannot affect a preceding removal.

## Trust and audit

For CLI tool callbacks, join the evaluation and any interactive decision by
session and `correlation_id` to the local tool record's `tool_call_id`. A consumed
parent approval is recorded as `cloud_pre_approved` without another prompt.
The read-only ceiling still applies. The runner also uses the execution call ID.
Standalone permission checks get separate IDs. An allow decision alone cannot establish
execution. Use the result's disposition and outcome, and leave a missing result
unconfirmed.


Safety-relevant decisions must emit C2/C3 facts:

- permission requested;
- permission granted/denied;
- policy blocked;
- sandbox boundary rejected;
- provider fallback selected;
- dangerous action refused.
