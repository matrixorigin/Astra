use std::{collections::HashSet, sync::Arc, time::Duration};

use sqlx::{MySql, MySqlPool, QueryBuilder};
use tokio::{
    sync::{Semaphore, SemaphorePermit, mpsc, oneshot},
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};

use super::{EDGE_HEARTBEAT_ATTEMPT_TIMEOUT, EdgeAgentRecord, HeartbeatError};
use crate::cancellation_safe_db::CancellationSafePoolConnection;

const BATCH_SIZE: usize = 64;
// A bulk UPDATE also reads, sets and restores the checkout's lock timeout.
const MIN_BATCH_SIZE: usize = 5;
const BATCH_WINDOW: Duration = Duration::from_millis(500);
const QUEUE_LIMIT: usize = 4_096;
const BATCH_CONCURRENCY: usize = 2;
const MAX_DB_CONCURRENCY: usize = 4;
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const CHECKOUT_TIMEOUT: Duration = EDGE_HEARTBEAT_ATTEMPT_TIMEOUT
    .saturating_sub(BATCH_WINDOW)
    .saturating_sub(WRITE_TIMEOUT);

pub(super) struct HeartbeatBatcher {
    sender: mpsc::Sender<Renewal>,
    db_budget: Arc<Semaphore>,
}

struct Renewal {
    generation: PublishedGeneration,
    result: oneshot::Sender<Result<bool, HeartbeatError>>,
}

#[derive(PartialEq, Eq, Hash, sqlx::FromRow)]
struct PublishedGeneration {
    user_id: String,
    registry_id: String,
    edge_agent_id: String,
    edge_id: String,
}

enum BatchReceipt {
    Complete,
    Partial(HashSet<PublishedGeneration>),
    Unconfirmed,
}

impl HeartbeatBatcher {
    pub(super) fn start(pool: MySqlPool) -> Self {
        let (sender, receiver) = mpsc::channel(QUEUE_LIMIT);
        let pool_size = pool.options().get_max_connections() as usize;
        // Keep a lane for healthy renewals alongside one blocked row, and a
        // checkout for other traffic whenever the shared pool can fit both.
        let available = pool_size.saturating_sub(1).max(1);
        let concurrency = (pool_size / 4).clamp(2, MAX_DB_CONCURRENCY).min(available);
        let db_budget = Arc::new(Semaphore::new(concurrency));
        tokio::spawn(collect(pool, receiver, Arc::clone(&db_budget)));
        Self { sender, db_budget }
    }

    /// A false receipt leaves renewal to the socket's generation-aware path.
    pub(super) async fn renew(&self, edge: &EdgeAgentRecord) -> Result<bool, HeartbeatError> {
        let (result, receiver) = oneshot::channel();
        let request = Renewal {
            generation: PublishedGeneration {
                user_id: edge.user_id.clone(),
                registry_id: edge.registry_id.clone(),
                edge_agent_id: edge.edge_agent_id.clone(),
                edge_id: edge.edge_id.clone(),
            },
            result,
        };
        if self.sender.try_send(request).is_err() {
            return Ok(false);
        }
        receiver.await.unwrap_or(Ok(false))
    }

    pub(super) async fn recovery_permit(&self) -> SemaphorePermit<'_> {
        self.db_budget
            .acquire()
            .await
            .expect("heartbeat DB budget is never closed")
    }
}

async fn collect(
    pool: MySqlPool,
    mut receiver: mpsc::Receiver<Renewal>,
    db_budget: Arc<Semaphore>,
) {
    let mut writes = JoinSet::new();
    while let Some(first) = receiver.recv().await {
        while writes.try_join_next().is_some() {}
        if writes.len() >= BATCH_CONCURRENCY {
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
            let db_budget = Arc::clone(&db_budget);
            writes.spawn(async move { renew_batch(&pool, &db_budget, batch).await });
        }
    }
    while writes.join_next().await.is_some() {}
}

async fn renew_batch(pool: &MySqlPool, db_budget: &Semaphore, mut batch: Vec<Renewal>) {
    let permit = db_budget
        .acquire()
        .await
        .expect("heartbeat DB budget is never closed");
    batch.retain(|request| !request.result.is_closed());
    let renewed = if batch.len() >= MIN_BATCH_SIZE {
        execute_batch(pool, &batch).await
    } else {
        Ok(BatchReceipt::Unconfirmed)
    };
    drop(permit);
    for request in batch {
        let result = match &renewed {
            Ok(BatchReceipt::Complete) => Ok(true),
            Ok(BatchReceipt::Partial(generations)) => Ok(generations.contains(&request.generation)),
            Ok(BatchReceipt::Unconfirmed) => Ok(false),
            Err(error) => Err(HeartbeatError::StorageFailure(error.clone())),
        };
        let _ = request.result.send(result);
    }
}

async fn execute_batch(pool: &MySqlPool, batch: &[Renewal]) -> Result<BatchReceipt, String> {
    // A checkout failure leaves no database work to reconcile or retry per socket.
    let connection = timeout(
        CHECKOUT_TIMEOUT,
        CancellationSafePoolConnection::acquire(pool),
    )
    .await
    .map_err(|_| "edge heartbeat checkout timed out".to_string())?
    .map_err(|error| format!("edge heartbeat acquire: {error}"))?;
    if batch.iter().all(|request| request.result.is_closed()) {
        connection.release();
        return Ok(BatchReceipt::Unconfirmed);
    }
    match timeout(WRITE_TIMEOUT, renew_published(connection, batch)).await {
        Ok(Ok(receipt)) => Ok(receipt),
        Ok(Err(error)) => {
            tracing::warn!(%error, batch = batch.len(), "batched edge heartbeat failed");
            Ok(BatchReceipt::Unconfirmed)
        }
        Err(_) => {
            tracing::warn!(batch = batch.len(), "batched edge heartbeat timed out");
            Ok(BatchReceipt::Unconfirmed)
        }
    }
}

fn push_generations(query: &mut QueryBuilder<MySql>, batch: &[Renewal]) {
    query.push(" AND (");
    let mut candidates = query.separated(" OR ");
    // Cache only the 8-, 16-, 32- and 64-row prepared shapes. Repeating an
    // existing OR term preserves the matched generations.
    let padding = batch.len().next_power_of_two() - batch.len();
    for request in batch.iter().chain(std::iter::repeat_n(&batch[0], padding)) {
        let generation = &request.generation;
        candidates
            .push("(user_id = ")
            .push_bind_unseparated(&generation.user_id)
            .push_unseparated(" AND registry_id = ")
            .push_bind_unseparated(&generation.registry_id)
            .push_unseparated(" AND edge_agent_id = ")
            .push_bind_unseparated(&generation.edge_agent_id)
            .push_unseparated(" AND edge_id = ")
            .push_bind_unseparated(&generation.edge_id)
            .push_unseparated(")");
    }
    candidates.push_unseparated(")");
}

async fn renew_published(
    mut connection: CancellationSafePoolConnection,
    batch: &[Renewal],
) -> Result<BatchReceipt, sqlx::Error> {
    let (original_timeout, started_at) = sqlx::query_as::<_, (String, String)>(
        "SELECT @@session.lock_wait_timeout, CAST(NOW(6) AS CHAR)",
    )
    .fetch_one(connection.connection_mut())
    .await?;
    let original_timeout = original_timeout
        .parse::<u64>()
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    // Closing the client after a timeout need not cancel a MatrixOne lock wait.
    // Bound it in the server so one contended row releases its healthy peers.
    sqlx::raw_sql("SET SESSION lock_wait_timeout = 1")
        .execute(connection.connection_mut())
        .await?;
    let receipt = match write_and_confirm(connection.connection_mut(), batch, &started_at).await {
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
    receipt
}

async fn write_and_confirm(
    connection: &mut sqlx::MySqlConnection,
    batch: &[Renewal],
    started_at: &str,
) -> Result<BatchReceipt, sqlx::Error> {
    let mut query = QueryBuilder::<MySql>::new(
        "UPDATE edge_agent_registry SET last_heartbeat_at = NOW(6) WHERE registration_state = 1",
    );
    push_generations(&mut query, batch);
    let affected = query
        .build()
        .execute(&mut *connection)
        .await?
        .rows_affected();
    tracing::debug!(
        batch = batch.len(),
        affected,
        "renewed published Edge heartbeats"
    );
    // Each predicate can match at most one primary key. Overlapping requests
    // or stale generations produce a count below the number of requests.
    if affected == batch.len() as u64 {
        return Ok(BatchReceipt::Complete);
    }
    if affected == 0 {
        return Ok(BatchReceipt::Unconfirmed);
    }
    // An owned generation with a heartbeat from this batch's window is live.
    // Read that evidence from the same checkout before retrying any writes.
    let mut query = QueryBuilder::<MySql>::new(
        "SELECT user_id, registry_id, edge_agent_id, edge_id FROM edge_agent_registry
         WHERE registration_state = 1 AND last_heartbeat_at >= ",
    );
    query.push_bind(started_at);
    push_generations(&mut query, batch);
    let confirmed = query
        .build_query_as::<PublishedGeneration>()
        .fetch_all(connection)
        .await?;
    Ok(BatchReceipt::Partial(confirmed.into_iter().collect()))
}
