use super::events::{NewWorkEvent, WorkEventSeq, retained_from};
use super::repository::{WorkConflictResource, WorkRepositoryError};
use astra_core::matrixone_statement_with_null_shape;
use sqlx::{MySql, Row, Transaction, query};

pub(super) async fn insert_genesis_event(
    transaction: &mut Transaction<'_, MySql>,
    event: &NewWorkEvent,
) -> Result<WorkEventSeq, WorkRepositoryError> {
    let event_seq = WorkEventSeq::INITIAL;
    insert_event(transaction, event, event_seq, None).await?;
    Ok(event_seq)
}

pub(super) async fn append_event(
    transaction: &mut Transaction<'_, MySql>,
    event: &NewWorkEvent,
) -> Result<WorkEventSeq, WorkRepositoryError> {
    append_event_with_payload_hash(transaction, event, None).await
}

pub(super) async fn append_event_with_payload_hash(
    transaction: &mut Transaction<'_, MySql>,
    event: &NewWorkEvent,
    payload_hash: Option<&super::WorkContentHash>,
) -> Result<WorkEventSeq, WorkRepositoryError> {
    let updated = query(
        "UPDATE works
         SET retained_from_event_seq = CASE
                 WHEN last_event_seq >= ? THEN last_event_seq - ? ELSE 1
             END,
             last_event_seq = last_event_seq + 1,
             last_event_at = NOW(6)
         WHERE owner_id = ? AND work_id = ? AND last_event_seq < ?",
    )
    .bind(super::events::WORK_EVENT_RETENTION_PER_WORK - 1)
    .bind(super::events::WORK_EVENT_RETENTION_PER_WORK - 2)
    .bind(event.owner_id.as_str())
    .bind(event.work_id.as_str())
    .bind(i64::MAX)
    .execute(&mut **transaction)
    .await
    .map_err(|source| WorkRepositoryError::persistence("allocate Work event sequence", source))?;
    if updated.rows_affected() != 1 {
        return Err(WorkRepositoryError::corrupt(
            "Work event sequence",
            std::io::Error::other("sequence is missing or exhausted"),
        ));
    }
    let sequence = query(
        "SELECT last_event_seq, retained_from_event_seq FROM works
         WHERE owner_id = ? AND work_id = ? LIMIT 1",
    )
    .bind(event.owner_id.as_str())
    .bind(event.work_id.as_str())
    .fetch_one(&mut **transaction)
    .await
    .map_err(|source| WorkRepositoryError::persistence("read Work event sequence", source))?;
    let head = sequence
        .try_get::<i64, _>("last_event_seq")
        .map_err(|source| WorkRepositoryError::corrupt("Work event sequence", source))?;
    let event_seq = WorkEventSeq::new(head)
        .map_err(|source| WorkRepositoryError::corrupt("Work event sequence", source))?;
    let retained_floor = sequence
        .try_get::<i64, _>("retained_from_event_seq")
        .map_err(|source| WorkRepositoryError::corrupt("Work event retention", source))?;
    if retained_floor != retained_from(event_seq) {
        return Err(WorkRepositoryError::corrupt(
            "Work event retention",
            std::io::Error::other("retained floor does not match the fixed retention window"),
        ));
    }
    insert_event(transaction, event, event_seq, payload_hash).await?;
    if retained_floor > 1 {
        let deleted = query(
            "DELETE FROM work_events
             WHERE owner_id = ? AND work_id = ? AND event_seq = ?",
        )
        .bind(event.owner_id.as_str())
        .bind(event.work_id.as_str())
        .bind(retained_floor - 1)
        .execute(&mut **transaction)
        .await
        .map_err(|source| WorkRepositoryError::persistence("prune retained Work event", source))?;
        if deleted.rows_affected() != 1 {
            return Err(WorkRepositoryError::corrupt(
                "Work event retention",
                std::io::Error::other("event leaving the retention window is missing"),
            ));
        }
    }
    Ok(event_seq)
}

async fn insert_event(
    transaction: &mut Transaction<'_, MySql>,
    event: &NewWorkEvent,
    event_seq: WorkEventSeq,
    payload_hash: Option<&super::WorkContentHash>,
) -> Result<(), WorkRepositoryError> {
    let insert_sql = matrixone_statement_with_null_shape(
        "INSERT INTO work_events
         (owner_id, work_id, event_seq, branch_id, event_kind, work_revision,
          goal_revision, branch_revision, graph_revision, source_ref,
          payload_hash)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            event.branch_id.is_some(),
            event.work_revision.is_some(),
            event.goal_revision.is_some(),
            event.branch_revision.is_some(),
            event.graph_revision.is_some(),
            payload_hash.is_some(),
        ],
    );
    query(insert_sql)
        .bind(event.owner_id.as_str())
        .bind(event.work_id.as_str())
        .bind(event_seq.get())
        .bind(event.branch_id.as_ref().map(super::WorkBranchId::as_str))
        .bind(event.kind.as_str())
        .bind(event.work_revision.map(|revision| revision.get()))
        .bind(event.goal_revision.map(|revision| revision.get()))
        .bind(event.branch_revision.map(|revision| revision.get()))
        .bind(event.graph_revision.map(|revision| revision.get()))
        .bind(event.source_ref.as_str())
        .bind(payload_hash.map(super::WorkContentHash::as_str))
        .execute(&mut **transaction)
        .await
        .map_err(|source| {
            WorkRepositoryError::insert(
                "insert Work event",
                WorkConflictResource::WorkEventIdentity,
                source,
            )
        })?;
    Ok(())
}
