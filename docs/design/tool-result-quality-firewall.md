# Tool result quality firewall

> Status: target design contract.
> Last updated: 2026-07-07.

The tool result quality firewall evaluates tool outputs before they become model context or durable learning signals. It is a quality and safety layer, not a replacement for tool execution correctness.

## Goals

- Detect malformed, incomplete, unsafe, or misleading tool results.
- Annotate uncertainty before results enter the next model round.
- Prevent low-quality results from silently becoming facts.
- Provide structured retry, fallback, or user-facing diagnostics.
- Feed evaluation and tuning with high-quality labels.

## Non-goals

- Do not hide tool failures as normal results.
- Do not rewrite tool output without preserving provenance.
- Do not turn heuristic quality scores into hard truth.
- Do not use raw sensitive tool output for learning without consent and redaction.

## Quality dimensions

| Dimension | Examples |
| --- | --- |
| Completeness | expected fields missing, truncated output, partial timeout. |
| Validity | invalid JSON, schema mismatch, binary/control bytes in text channel. |
| Relevance | result does not answer requested query or path. |
| Safety | secrets, unsafe terminal control, suspicious binary data. |
| Freshness | stale cache, old sync watermark, outdated provider state. |
| Confidence | tool succeeded but semantic confidence is low. |

## Command outcome and completion

A nonzero shell exit is an observed result with an exit code and output.
Reflection shows the settled Run status and unresolved or blocked tool
outcomes. The tool result carries the exit evidence the model can use to
continue. Explicit verification requires affirmative evidence for the check.
Recovery guidance preserves uncertainty when the executor cannot confirm
an exit status.

A missing file is a valid observation of absence. Read hints stay in the
requested directory when it exists. A missing parent can trigger a bounded
search for a moved file. Hints never redirect the read or replace the
original failure. Mutations retain their separate path checks.

Successful execution can deliver partial evidence. Source reads identify the
last complete line, requested end and file length when a range exceeds the
budget. Search retained shell output with one literal pattern or page it by
offset. Keep source-specific continuation instructions in preference to
generic truncation hints. For failed commands, report partial effects once
and preserve the original result. Check shared prerequisites before
continuing independently authorized work. Recover the evidence needed for
a claim or describe the gap.
Ordinary escaped JSON keys and complete redaction markers preserve surrounding
source. Ambiguous sensitive fragments still withhold the unsafe suffix.

Large source previews use declaration names and source positions. An explicit
`outline=true` request returns signatures in the requested source range.
Neither form of outline proves that a file was fully read. A prefix sample
does not establish the number of lines or symbols in the unread suffix.

Literal shell searches include neighboring lines by default. With
`context_lines=0` each stream labels its matches once and omits surrounding
lines. Match counts cover the retained capture even when the result budget
cannot fit every matching line.

For long `task_output` receipts, the task ID, terminal status, wait result
and execution facts take precedence over log text in the first model view.
The full sanitized receipt remains recoverable through its artifact.
Last-resort request projection admits up to four blocking jobs. Saturation
uses the existing wire-budget fallback immediately. Cancellation never
releases a slot while its blocking worker is still publishing.

## Result envelope

Tool results should be normalized into an envelope:

```text
tool_call_id
tool_name
provider_id
status
raw_result_ref
visible_summary
quality_status
quality_reasons
redaction_status
retry_hint
fallback_hint
trace_event_id
```

The model should see the visible summary and quality annotation, not arbitrary unclassified bytes.

HTTP status alone must not classify an ambiguous forbidden response as invalid
credentials. Preserve its status and bounded origin response, and leave the
cause unknown unless the protocol supplies stronger evidence. Text extraction
retains image descriptions and web links without embedding inline data URLs.

## Actions

| Quality status | Action |
| --- | --- |
| good | Pass to model and trace. |
| degraded | Pass with warning and retry/fallback hint. |
| incomplete | Ask model to retry or continue with caveat. |
| unsafe | Block visible content and report policy reason. |
| malformed | Isolate, trace, and avoid poisoning context. |
| too_large | Summarize, chunk, or store as artifact with manifest. |

## Integration points

- Capability system: provider/result status and fallback decisions.
- Context and prompt: quality annotations in dynamic context.
- Observation plane: C3 trace facts for quality decisions.
- Safety: redaction and unsafe output handling.
- Evaluation and tuning: labels for tool reliability and prompt/tool improvements.

## Test obligations

- Malformed output does not crash stream handling.
- Unsafe terminal control bytes are stripped or blocked before UI rendering.
- Partial timeout output is surfaced as degraded, not success.
- Large output becomes artifact/summary with manifest.
- Quality annotations survive compaction and replay.

## Source failures and observation evidence

The Bash executor reports the observed shell status and captured output.
Risk warnings describe possible effects. Only a pre-execution rejection can
say the command did not run. With a warning or mixed stdout and stderr, show
the observed exit code even on success. A zero aggregate status does not
prove every operation succeeded. Keep stderr visible alongside stdout. A
nonzero aggregate status cannot prove which command in a script ran, whether a
search had no matches, or why a pipeline stopped. In particular, status 141 can
be associated with an early pipe close, but a later command may not have run.
A shell can also use status 127 for an unavailable command. These hints use
spare inline space, including alongside large previews. For confirmed Bash
failures the journal summary prefers the process owner's nonzero exit over
text in a wrapper or command output. An unknown outcome stays unknown.
Dedicated search tools may report an empty result using their own backend's
documented status contract. Timeouts and cancellations come from the process
owner rather than guesses based on command text or output. An observed nonzero
exit stays visible as a command failure without adding executor health or
session error pressure. Model context uses current tool results and typed
diagnostics instead of ranking tools by a score derived from past calls.
An observed exit outside a recognized validation remains an observation in
turn evaluation. It does not certify a check or clear an earlier failure.
For explicit checks, a successful tail cannot prove the preceding steps
succeeded if a builtin could have changed `errexit` or `pipefail`. This
also applies to commands with assignments or redirections. A child shell
must have a resolvable script for its exit to verify the checks inside it.
Dynamic arguments after a literal script do not make the script ambiguous.
Scripts can inspect `ToolCallError.exit_code` for a known command exit. The field
is absent (`None` in Python) for timeouts and unknown outcomes.

Filesystem I/O failures retain the existing `ToolFailureEvidence` at the
operation that receives the OS error. Missing resources, OS access failures,
and directory targets remain distinct from pre-execution sandbox refusal.
Rendered text is diagnostic context; it does not determine failure type.
The canonical tool record retains that evidence for journal replay and
compacted model-facing outcome advice. A successful file containing error-like
text remains a successful observation.
Explicit outcome uncertainty uses the same evidence object's `cause`, retaining
the source timeout or cancellation `kind`. Recovery advice permits fresh
observations and scopes reconciliation to potentially state-changing effects.

Failed observations remain visible in error history and error-rate evidence.
The existing effect classifier distinguishes these observations from pending
validation, mutations, unknown effects, and incomplete delegated execution.
A corrected read does not erase an older failed attempt or prove that every
previously requested range arrived. Outcome pressure describes actual execution
obligations; quality scores alone do not declare a user request incomplete.
Only full authoritative arguments establish matching operations. Restored
redacted arguments or display previews cannot merge failures or prove recovery.
Recovery evidence advises the model without authorizing hidden retries,
automatic path substitution, tool suppression, or a separate recovery lifecycle.

An incomplete provider tool group is reported as an unknown tool outcome, not
an invalid user request. Its bounded diagnostic may identify tools in the
group, without claiming which call failed or exposing arguments. Reconcile
potential effects before retrying an uncertain operation.

Historical failure counts and exact-command matching do not determine whether
a user's objective is complete. Failed attempts remain diagnostic evidence for
the model. Run lifecycle, explicit caller verification, canonical Work
settlement and genuinely unknown effects retain their own authority; the
evaluator emits no blanket incomplete-answer notice from error history.


## Shell evidence

A successful shell exit can hide an earlier failure in a sequence, fallback,
or background job, including in a literal nested shell script. For example,
`false & wait` exits successfully without reporting the failed child's status.
In `echo "$(false)"`, the status belongs to `echo`. A standalone assignment
such as `result=$(false)` propagates the substitution's status. A straight-line
sequence with a recognized leading `set -e` can supply positive evidence if it
does not override that setting or mask a failure through control flow.
The check follows the command past environment assignments. For example,
`CI=1 set +e` disables exit-on-error just as `set +e` does.
Keep the process receipt intact and annotate the model view when the status
is ambiguous. An inconclusive result cannot settle an earlier failed operation.
A completed search with zero matches resolves an earlier unknown outcome for
the same tool and arguments. It cannot establish that a verification check passed.
A known nonzero exit for a read-only probe can be useful evidence. A failed
mutation still needs attention. No automatic replay or extra model call is
required by this distinction.
