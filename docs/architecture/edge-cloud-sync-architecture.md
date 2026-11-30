# Cloud-edge sync architecture

> Status: target architecture.
> Last updated: 2026-07-07.

This document defines the durable data sync target for Astra's cloud-edge model. It is not an implementation audit.

## Goal

A user should be able to run an agent across Web, CLI, and Edge without losing backbone semantics or local work continuity.

Cloud is the durable source of truth for shared facts. Edge preserves local continuity and supplies user-local capacity. Sync makes the two converge through explicit facts, not hidden UI state.

## Data layers

| Layer | Stored facts | Default location |
| --- | --- | --- |
| C0 control | session, run, task, checkpoint, lease, execution slot | cloud |
| C1 transcript | user/assistant visible conversation | cloud, edge cache |
| C2 audit facts | run events, agent events, permission decisions | cloud |
| C3 trace facts | model rounds, tool lifecycle, provider/retry/cache/sync decisions | cloud |
| C4 debug bundle | explicit raw diagnostics and manifests | cloud artifact store with short TTL |
| C5 learning artifacts | redacted consent-gated examples and labels | learning store |

Edge may keep local copies, but cloud facts must be reconstructable from durable sync records.

## Durable outbox contract

Every edge-originated fact that must reach cloud goes through an outbox record:

```text
outbox_id
session_id
run_id
local_sequence
event_id
payload_hash
event_kind
payload
created_at
attempt_count
next_retry_at
last_error
state
ack_watermark
```

State transitions:

```text
pending -> sending -> acked
pending -> sending -> retryable_failed -> pending
pending -> sending -> poisoned
acked -> compacted
```

Poisoned records must not block later independent records forever. They must be visible through sync status and repair tooling.

CLI journal projection uses the captured journal owner and source session. Both
the normal asynchronous path and the no-runtime path read complete records
behind the journal's file sync barrier; they do not enqueue a separate in-memory
copy of an event. A post-login sync waits briefly for projection and one drain.
If that wait expires, it reports an unconfirmed result while the owned task
continues; cancellation of the wait does not cancel that work.

Projection copies the complete, durable source prefix under the journal lock,
then parses and projects its records without holding the appender lock. A torn
tail stays behind the cursor, and an invalid source leaves it unchanged. The
source snapshot, prepared compact events, and retained outbox still consume
memory in proportion to their size; there is no fixed per-client memory bound.

Cloud audit omits CLI transcript sidecars and local conversation commits.
Embedded tool records omit exact arguments and results, typed local artifact
descriptors, and runtime advisories. The projection keeps tool previews,
invocation identity, execution outcomes, and user-visible turn text. Local
resume and inspection use the journal and its artifacts. Hosted continuation reads canonical
context, and cross-machine continuation reads the saved checkpoint. Each new
outbox record derives its hash and ID from the audit payload it sends. Queued
records use the payload and ID already on disk for retries. A local-only
transcript advances the same durable source cursor without occupying the
outbox or counting as a sync failure. The cloud event count reflects projected
observations. Reprojecting
historical events after losing the outbox and its source offsets can resend
events whose payload and ID changed.

The existing recovery scan currently enumerates uncompressed journals, while
session maintenance may compress or delete old files concurrently. Recovery of
an unprojected old tail is therefore not guaranteed until those lifecycles are
coordinated. The outbox also still reads and rewrites its complete retained file
on mutation; neither behavior establishes a distributed-client capacity limit.
A source that disappears after discovery with a nonzero cursor reports a
projection error and leaves the cursor unchanged.

## Cloud ingestion contract

Cloud ingestion must be idempotent:

- stable event id prevents duplicate facts;
- payload hash detects id collision with different content;
- invalid records are quarantined;
- redaction failure fails closed;
- accepted events advance ack watermark;
- ingestion emits trace facts for degraded sync and repair.

The sync batch endpoint validates each journal event before admitting its
session. Valid records share the existing session write fence and transaction;
an invalid record receives its own rejection and does not create a session.
Fresh records in a bounded sync batch share one insert and normally skip the
replay lookup. If the batch includes the session's last event ID, read the
existing receipts first. If an optimistic insert conflicts, roll back and
look up existing records in a fresh transaction. Fresh siblings still share
one insert. The database returns
only the event IDs and assigned timestamps. Timestamps retain request order so
session pagination is stable. A duplicate-key race rolls back before a fresh
transaction resolves each record using the same replay checks.
The stored event hash for a sync record is the verified canonical journal
payload hash. Other event producers use their own domain-tagged full-event hash,
so reconciliation can identify both committed sync records and ID collisions
without trusting request metadata or reading full event content. Sync projection
metadata comes from the journal event; outer request lineage is rejected.
Event reads and keyset cursors use `(created_at, event_id)` order and writes
preserve the database's microsecond timestamp precision. The session summary is
updated for newly inserted events in the same transaction. An identical replay
returns the existing receipt without changing the count, pointer, or activity; it does not reconcile pre-existing summary drift.
`last_event_id` is a write-time hint, not an authoritative latest-event cursor:
other event producers or individual deletions may leave it stale.

The batch protocol and hash ownership require a fresh sync-data cutover from
the former single-record protocol; pre-cutover event rows are not silently
reinterpreted as verified sync receipts. A lost response remains retryable until
an owner-scoped reconciliation proves the result. Only authoritative permanent
record-level rejections are quarantined; request-level failures leave records
pending. An HTTP 413 splits a batch in order until the records fit, or leaves an
oversized singleton pending for the deployment to be corrected. The active TUI
reports newly persisted permanent rejections and skipped journal records to
their owner. Its bounded in-process notice snapshot coalesces unread warnings
and retains permanent loss counts while the TUI is busy. Retryable delivery
and local I/O warnings are shown only if the same incident is still active
when displayed. A confirmed recovery re-arms the next incident. If another process
settles the last outstanding record, the next successful outbox status read
retires the stale settlement warning, including one already queued for display.
This includes the scheduling read that decides no further drain is due. Its
result can clear only an incident already present when that read began. The
final read also cancels a failed local settlement and its retry delay if a
peer has already confirmed the entire batch. Missing-token and rejected-access
notices expire when their authentication binding or access incident is replaced. A
successful local read retires its read warning even if the drain then needs sign-in.
A new observer starts at the current count. Subsequent startup checks and
drains leave those historical records in `astra doctor`. Retryable delivery
failures warn once while pending, including after login. A successful delivery
of unrelated records does not clear that warning while failed items remain.
A post-login journal projection that fails after the login prompt returns still
notifies the current owner. A durable marker is confirmed once its source
cursor reaches the end of the append, including when another process advanced
it. An uncertain append has no such boundary. Its warning remains until a
replacement login marker in that journal is successfully appended and projected,
including by a background worker. A coalesced journal warning remains visible
while any incident first reported in that update is still active. Browser and password login
share a background sync operation. If projection and delivery take longer than
the login notice window, or the drain finds unconfirmed work, that operation
reports the outcome once while synchronization continues. At display time the
TUI discards a queued pending notice if the login has settled, and a queued
projection warning if its failed journals have reconciled. Only a status read that starts
after the login projected its records can confirm their delivery.
Local outbox I/O failures remain eligible for bounded background retry.

A projected event must fit the 4 MiB encoded singleton request, including the
envelope, JSON escaping and reserved space for the final sequence number.
Journal projection records a small
diagnostic and advances the journal cursor in the same outbox transaction.
The diagnostic records the source session, the batch's starting byte offset,
and the one-based record number among nonblank JSONL records at that offset.
`astra doctor` displays these historical locations and any remaining candidate
source files. For a compressed journal, the offset refers to the
decompressed byte stream. The original event follows normal session
retention. When the journal expires, the compact diagnostic may remain
visible, but the payload can no longer be recovered from local sync storage.
Archive staging lives in the session directory and follows the same deletion
policy. Maintenance defers compression if the journal changes during the
copy, so a new append stays available at its recorded location.
Delivery uses the same envelope and packs multiple records within the encoded
batch limit.
HTTP 401/403 pause background delivery for the current login;
the TUI reports the access problem, and records remain pending and immediately
claimable after a new login. A delayed token lookup cannot undo a confirmed
access rejection for the same login. Pausing delivery also retires any queued
automatic-retry warning. A new retryable failure after sign-in can warn again.
A missing token also retires the automatic-retry warning. A later wake can
probe for credentials again. Observing zero pending and zero in-flight
records clears the missing-token warning even if a peer delivered them. A token
lookup based on an earlier backlog cannot reopen it. Restoring credentials for
the same profile and account clears this warning when a lookup obtains a usable
credential, even with outstanding peer leases. Overlapping lookups publish
their results as they resolve. A later miss on outstanding work can warn again.
Healthy reads and lookups without a warning transition do not wake the UI.
These presentation checks never grant access to deliver under a different binding.
The HTTP access pause is process-local: restart probes once
again, while changes made by another process or silent permission changes do
not wake an already-running client. A token rotation within the same login also
needs an explicit sign-in to resume a blocked sync. Payment, request-timeout, locking, and
rate-limit responses remain pending for automatic retry; `Retry-After` on a
rate-limit or server error becomes an owner-scoped durable delivery deadline, also respected by newly
queued records and other processes. Gateway and transport outages use the same
bounded delivery pause while dispatched requests still reconcile their unknown
outcomes. Without explicit server advice, one unresolved session does not stall
healthy sessions; repeated independent failures pause delivery, and failed records
retry later than unattempted sessions. A healthy service drains existing backlogs without a fixed high-water
cooldown. The explicit session-unavailable conflict is
terminal; other 409 responses, HTTP 5xx, and transport failures use owner-scoped
reconciliation because the commit outcome may be unknown. On ACK, the local
outbox releases the payload already owned by the canonical journal and retains
only the identity, hash, and receipt metadata needed for deduplication. Pending
records retain their payload for delivery. Batched enqueue and settlement index
the submitted IDs once per durable transaction instead of rescanning the retained
outbox for every record. The outbox stores one error reason
and no retry-attempt counter. Older clients cannot read the
rewritten outbox format; previously quarantined records remain quarantined for
diagnosis rather than being retried automatically. Independent sessions may make
progress concurrently, while a session's later batches wait for the earlier batch
to reach a known outcome.

## Retention

Retention policy is per layer:

- C0 retained for product/account policy.
- C1 retained as user-visible session history.
- C2 retained for audit policy, then archived or summarized.
- C3 retained for diagnosis and quality windows, then compressed or deleted.
- C4 short TTL by default and explicit opt-in.
- C5 governed by consent, lineage, and deletion propagation.

Session-owned `agent_events` must not be silently deleted by a background TTL.
They may be compacted or archived while the session remains user-visible, and
are physically removed only with the user's explicit session deletion.

## User-visible sync state

The UI and CLI should expose:

- `synced` when cloud ack is current;
- `syncing` when outbox has pending records;
- `offline` when transport is unavailable;
- `degraded` when retries or dropped/poisoned records exist;
- `action_needed` when user repair or reconnect is required.

The TUI startup check reports an unreadable outbox. Retained failures are
available on demand in `astra doctor`, which shows the local delivery queue
and the last confirmed delivery separately from historical failures. The last
confirmation describes an observed delivery, while a device with no recorded
confirmation reports cloud delivery as unverified. Queue compaction preserves the
latest observed confirmation time. Claiming a record for another attempt
preserves its last failure time until the attempt has a new outcome.

## Required operations

- sync status;
- sync retry;
- sync repair;
- export diagnostic bundle;
- delete debug bundle;
- list poisoned records;
- explain last fallback/degraded provider decision.

## Sync operations contract

Sync operations should be available through CLI and Web/API equivalents.

### `sync status`

Returns:

```text
session_id
provider_id
state
last_ack_watermark
outbox_depth
oldest_pending_age_seconds
retryable_failed_count
poisoned_count
last_error
next_retry_at
action_required
```

States:

```text
synced
syncing
offline
degraded
action_needed
blocked
```

### `sync retry`

Retries retryable records without changing poisoned records.

Required behavior:

- idempotent;
- bounded batch size;
- reports accepted, retried, still_failed;
- preserves original event ids;
- emits `sync_status` trace event.

### `sync repair`

Repairs poisoned or conflicting records through explicit policy.

Repair actions:

```text
skip_poisoned
redact_and_retry
export_for_support
rebuild_from_journal
mark_unrecoverable
```

Repair must be auditable and should never silently drop data.

## Sync trace payloads

### `sync_status`

```text
event_type = sync_status
session_id
run_id
provider_id
state
outbox_depth
last_ack_watermark
oldest_pending_age_ms
poisoned_count
retryable_failed_count
action_required
reason
```

### `sync_record_failed`

```text
event_type = sync_record_failed
session_id
run_id
provider_id
outbox_id
event_id
failure_kind
retryable
attempt_count
next_retry_at
error_summary
```

### `sync_record_poisoned`

```text
event_type = sync_record_poisoned
session_id
run_id
provider_id
outbox_id
event_id
poison_kind
repair_options
error_summary
```

## Unhappy paths

| Path | Required behavior |
| --- | --- |
| Edge offline before dispatch | Mark provider offline; do not issue local tool call; expose reconnect/fallback. |
| Edge disconnects during dispatch | Set in-flight dispatch to failed/degraded unless result is durably acked; avoid double success. |
| Outbox disk full | Stop accepting unsafe local facts; report action needed. |
| Outbox channel full | Backpressure or degrade before dropping critical records. |
| Cloud DB unavailable | Keep local outbox pending; retry with backoff; mark syncing/degraded. |
| Duplicate event id same hash | Treat as idempotent success. |
| Duplicate event id different hash | Mark collision/poison; require repair. |
| Redaction failure | Fail closed; do not ingest raw sensitive data. |
| Poison record | Quarantine and allow later independent records when safe. |
| Ack watermark regression | Reject and audit. |
| Clock skew | Preserve local monotonic sequence and use server ingest ordering for cloud facts. |
| Retention expiry | Delete or archive according to layer policy; preserve allowed audit metadata. |
| Owner mismatch | Reject and emit audit event. |
| Corrupt checkpoint | Fall back to earlier checkpoint or transcript/event restore; report degraded. |

## Sync metrics

Required metrics:

```text
sync_outbox_depth
sync_lag_seconds
sync_oldest_pending_age_seconds
sync_retry_attempts_total
sync_poison_records_total
sync_records_acked_total
sync_records_failed_total
sync_records_dropped_total
sync_repair_actions_total
event_ingestion_dropped_total
event_ingestion_poisoned_total
event_ingestion_redaction_failed_total
sync_provider_offline_seconds
```

Metrics must be attributable by provider type, provider id, user/session class when safe, and event kind.

## Test obligations

- Offline Edge preserves cloud backbone and blocks only Edge-bound tools.
- Local outbox survives process crash before cloud ack.
- Retry after cloud DB outage eventually acks without duplicate facts.
- Poison record does not block later independent records forever.
- Event id collision with different hash is detected.
- Redaction failure prevents ingestion of raw sensitive payload.
- Ack watermark cannot move backward.
- Sync status returns action-needed state for poisoned records.
- Browser/Web reconnect can display sync degraded state.
