use std::{collections::HashSet, time::Duration};

use sqlx::{MySql, MySqlPool, QueryBuilder};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};

use super::EdgeAgentRecord;
use crate::cancellation_safe_db::CancellationSafePoolConnection;

const BATCH_SIZE: usize = 64;
// A bulk UPDATE also reads, sets and restores the checkout's lock timeout.
const MIN_BATCH_SIZE: usize = 5;
const BATCH_WINDOW: Duration = Duration::from_millis(500);
const QUEUE_LIMIT: usize = 4_096;
const BATCH_CONCURRENCY: usize = 2;
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);

pub(super) struct HeartbeatBatcher {
    sender: mpsc::Sender<Renewal>,
}

struct Renewal {
    user_id: String,
    registry_id: String,
    agent_id: String,
    edge_id: String,
    result: oneshot::Sender<bool>,
}

impl HeartbeatBatcher {
    pub(super) fn start(pool: MySqlPool) -> Self {
        let (sender, receiver) = mpsc::channel(QUEUE_LIMIT);
        tokio::spawn(collect(pool, receiver));
        Self { sender }
    }

    /// A false receipt leaves renewal to the socket's generation-aware path.
    pub(super) async fn renew(&self, edge: &EdgeAgentRecord) -> bool {
        let (result, receiver) = oneshot::channel();
        let request = Renewal {
            user_id: edge.user_id.clone(),
            registry_id: edge.registry_id.clone(),
            agent_id: edge.edge_agent_id.clone(),
            edge_id: edge.edge_id.clone(),
            result,
        };
        if self.sender.try_send(request).is_err() {
            return false;
        }
        receiver.await.unwrap_or(false)
    }
}

async fn collect(pool: MySqlPool, mut receiver: mpsc::Receiver<Renewal>) {
    let mut writes = JoinSet::new();
    let concurrency = BATCH_CONCURRENCY.min(pool.options().get_max_connections() as usize);
    while let Some(first) = receiver.recv().await {
        while writes.try_join_next().is_some() {}
        if writes.len() >= concurrency {
            let _ = writes.join_next().await;
        }
        let mut batch = Vec::with_capacity(BATCH_SIZE);
        batch.push(first);
        let deadline = Instant::now() + BATCH_WINDOW;
        while batch.len() < BATCH_SIZE {
            match timeout_at(deadline, receiver.recv()).await {
                Ok(Some(request)) => batch.push(request),
                _ => break,
            }
        }
        batch.retain(|request| !request.result.is_closed());
        if !batch.is_empty() {
            let pool = pool.clone();
            writes.spawn(async move { renew_batch(&pool, batch).await });
        }
    }
    while writes.join_next().await.is_some() {}
}

async fn renew_batch(pool: &MySqlPool, batch: Vec<Renewal>) {
    let mut keys = HashSet::with_capacity(batch.len());
    let distinct = batch
        .iter()
        .all(|r| keys.insert((r.user_id.as_str(), r.registry_id.as_str())));
    let receipt = if batch.len() >= MIN_BATCH_SIZE && distinct {
        match timeout(WRITE_TIMEOUT, renew_published(pool, &batch)).await {
            // A partial receipt does not identify the unmatched generations.
            Ok(Ok(updated)) => updated == batch.len() as u64,
            Ok(Err(error)) => {
                tracing::warn!(%error, batch = batch.len(), "batched edge heartbeat failed");
                false
            }
            Err(_) => {
                tracing::warn!(batch = batch.len(), "batched edge heartbeat timed out");
                false
            }
        }
    } else {
        false
    };
    for request in batch {
        let _ = request.result.send(receipt);
    }
}

async fn renew_published(pool: &MySqlPool, batch: &[Renewal]) -> Result<u64, sqlx::Error> {
    let mut query = QueryBuilder::<MySql>::new(
        "UPDATE edge_agent_registry SET last_heartbeat_at = NOW(6)
         WHERE registration_state = 1 AND (",
    );
    let mut candidates = query.separated(" OR ");
    // Cache only the 8-, 16-, 32- and 64-row prepared shapes. Repeating an
    // existing OR term preserves the matched rows and the aggregate receipt.
    let padding = batch.len().next_power_of_two() - batch.len();
    for request in batch.iter().chain(std::iter::repeat_n(&batch[0], padding)) {
        candidates
            .push("(user_id = ")
            .push_bind_unseparated(&request.user_id)
            .push_unseparated(" AND registry_id = ")
            .push_bind_unseparated(&request.registry_id)
            .push_unseparated(" AND edge_agent_id = ")
            .push_bind_unseparated(&request.agent_id)
            .push_unseparated(" AND edge_id = ")
            .push_bind_unseparated(&request.edge_id)
            .push_unseparated(")");
    }
    candidates.push_unseparated(")");
    let mut connection = CancellationSafePoolConnection::acquire(pool).await?;
    let original_timeout = sqlx::query_scalar::<_, String>("SELECT @@session.lock_wait_timeout")
        .fetch_one(connection.connection_mut())
        .await?
        .parse::<u64>()
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    // Closing the client after a timeout need not cancel a MatrixOne lock wait.
    // Bound it in the server so one contended row releases its healthy peers.
    sqlx::raw_sql("SET SESSION lock_wait_timeout = 1")
        .execute(connection.connection_mut())
        .await?;
    let updated = match query.build().execute(connection.connection_mut()).await {
        result @ (Ok(_) | Err(sqlx::Error::Database(_))) => result,
        Err(error) => return Err(error),
    };
    let reset = format!("SET SESSION lock_wait_timeout = {original_timeout}");
    match sqlx::raw_sql(sqlx::AssertSqlSafe(reset))
        .execute(connection.connection_mut())
        .await
    {
        Ok(_) => connection.release(),
        Err(error) => tracing::warn!(%error, "could not restore Edge heartbeat checkout settings"),
    }
    let affected = updated?.rows_affected();
    tracing::debug!(
        batch = batch.len(),
        affected,
        "renewed published Edge heartbeats"
    );
    Ok(affected)
}
