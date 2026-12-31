//! One set of delivery counters per producing execution. Only the owner of
//! a durable Run terminal can seal the counters for persistence.
use super::TurnEventBuffer;
use crate::event_ingestion::measurement::IngestionDeliveryTerminal;
use crate::event_ingestion::{IngestionEvent, IngestionSender};
use astra_core::sync_poison::recover_mutex_lock;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::{Instant, timeout};

const CHECKOUT_LIMIT: Duration = Duration::from_secs(3);
const RECEIPT_BUDGET: Duration = Duration::from_secs(6);

fn timed_out(_: tokio::time::error::Elapsed) -> sqlx::Error {
    std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        "trace coverage was not confirmed before the deadline",
    )
    .into()
}

#[derive(Default)]
pub(crate) struct RunCoverage {
    counts: Mutex<Counts>,
    drained: Notify,
}

#[derive(Default, Clone)]
struct Counts {
    run: Option<String>,
    models: i64,
    tools: i64,
    rejected: i64,
    pending: i64,
    unknown: i64,
    invalid: bool,
    terminal_generation: Option<u64>,
    committed: bool,
}

impl Counts {
    fn bind_run(&mut self, run: Option<&str>) {
        match (self.run.as_deref(), run) {
            (None, Some(run)) => self.run = Some(run.to_owned()),
            (Some(bound), Some(run)) if bound == run => {}
            _ => self.invalid = true,
        }
    }

    fn status(&self, generation: u64) -> &'static str {
        if self.rejected != 0 {
            "incomplete"
        } else if self.invalid || self.pending + self.unknown != 0 || generation > 1 {
            "unknown"
        } else {
            "complete"
        }
    }

    // Both writers already hold the session lock. A transaction that began
    // before Run settlement may not yet see the terminal.
    async fn insert(
        &self,
        tx: &mut sqlx::MySqlConnection,
        user: &str,
        session: &str,
        generation: u64,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            "INSERT INTO agent_run_trace_coverage
             (user_id,run_id,session_id,expected_models,expected_tools,rejected,unresolved,delivery_status)
             SELECT user_id,run_id,session_id,?,?,?,?,? FROM agent_runs
             WHERE user_id=? AND session_id=? AND run_id=? AND run_generation=? AND terminal_at IS NOT NULL",
        )
        .bind(self.models)
        .bind(self.tools)
        .bind(self.rejected)
        .bind(self.pending + self.unknown)
        .bind(self.status(generation))
        .bind(user)
        .bind(session)
        .bind(self.run.as_deref())
        .bind(generation as i64)
        .execute(tx)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn write_separately(
        &self,
        sender: &IngestionSender,
        pool: &sqlx::MySqlPool,
        user: &str,
        session: &str,
        generation: u64,
    ) -> Result<(), sqlx::Error> {
        let (_permit, mut conn) = timeout(CHECKOUT_LIMIT, async {
            let permit = sender
                .db_limiter
                .acquire()
                .await
                .map_err(std::io::Error::other)?;
            let conn =
                crate::cancellation_safe_db::CancellationSafePoolConnection::acquire(pool).await?;
            Ok::<_, sqlx::Error>((permit, conn))
        })
        .await
        .map_err(timed_out)??;
        let mut tx = conn.begin().await?;
        let live: Option<String> = sqlx::query_scalar(
            "SELECT session_id FROM agent_sessions WHERE user_id=? AND session_id=?
             AND delete_requested_at IS NULL FOR UPDATE",
        )
        .bind(user)
        .bind(session)
        .fetch_optional(&mut *tx)
        .await?;
        if live.is_some() {
            self.insert(&mut tx, user, session, generation).await?;
        }
        tx.commit().await?;
        conn.release();
        Ok(())
    }
}

impl RunCoverage {
    pub(super) fn reject_tools(&self, run: Option<&str>, count: usize) {
        let mut c = recover_mutex_lock(&self.counts);
        c.bind_run(run);
        c.tools += count as i64;
        c.rejected += count as i64;
    }

    pub(super) fn invalidate(&self) {
        recover_mutex_lock(&self.counts).invalid = true;
    }

    pub(crate) fn account(&self, outcome: IngestionDeliveryTerminal) {
        let mut c = recover_mutex_lock(&self.counts);
        match outcome {
            IngestionDeliveryTerminal::CommittedInserted => {}
            // A replay cannot prove a second distinct call.
            IngestionDeliveryTerminal::CommittedReplayed => c.invalid = true,
            IngestionDeliveryTerminal::Rejected(_) => c.rejected += 1,
            IngestionDeliveryTerminal::Unknown(_) => c.unknown += 1,
        }
        c.pending -= 1;
        if c.pending == 0 {
            self.drained.notify_one();
        }
    }

    pub(crate) async fn insert_with_calls(
        &self,
        tx: &mut sqlx::MySqlConnection,
        user: &str,
        session: &str,
        inserted: usize,
    ) -> Result<bool, sqlx::Error> {
        let (mut snapshot, generation) = {
            let mut c = recover_mutex_lock(&self.counts);
            if c.pending != inserted as i64 {
                return Ok(false);
            }
            // Try once. A failed receipt statement must never trap the call
            // batch in a retry loop. The owner still has the fallback below.
            let Some(generation) = c.terminal_generation.take() else {
                return Ok(false);
            };
            (c.clone(), generation)
        };
        // Only a private SQL snapshot can count these inserts before commit.
        snapshot.pending = 0;
        snapshot.insert(tx, user, session, generation).await
    }

    pub(crate) fn committed(&self) {
        recover_mutex_lock(&self.counts).committed = true;
    }

    async fn wait_for_calls(&self) {
        while recover_mutex_lock(&self.counts).pending != 0 {
            self.drained.notified().await;
        }
    }
}

impl TurnEventBuffer {
    pub(super) fn coverage(&self) -> &Arc<RunCoverage> {
        self.trace_coverage.get_or_init(Arc::default)
    }

    pub(super) fn enqueue_call(&self, sender: &IngestionSender, event: IngestionEvent) -> bool {
        let coverage = self.coverage();
        let mut c = recover_mutex_lock(&coverage.counts);
        c.bind_run(event.run_id.as_deref());
        if event.model_call_detail.is_some() {
            c.models += 1;
        } else {
            c.tools += 1;
        }
        c.pending += 1;
        drop(c);
        sender.enqueue_call(event, Arc::clone(coverage))
    }

    /// Detach only the counters after durable Run settlement. The caller can
    /// release its loop state and stream senders before waiting for delivery.
    pub fn persist_trace_coverage(
        &mut self,
        pool: &sqlx::MySqlPool,
        user: &str,
        session: &str,
        run: &str,
        generation: u64,
    ) -> impl std::future::Future<Output = Result<(), sqlx::Error>> + Send + 'static + use<> {
        let receipt = self
            .trace_ingestion
            .as_ref()
            .filter(|(owner, bound_session, bound_generation, _)| {
                !self.scope_rejected
                    && owner == user
                    && bound_session == session
                    && *bound_generation == generation
            })
            .and_then(|(_, _, _, sender)| {
                let coverage = self.trace_coverage.get()?;
                let mut c = recover_mutex_lock(&coverage.counts);
                if c.run.as_deref() != Some(run) {
                    return None;
                }
                c.terminal_generation = Some(generation);
                drop(c);
                Some((
                    sender.coverage_tasks.token(),
                    sender.clone(),
                    self.trace_coverage.take()?,
                    pool.clone(),
                    user.to_owned(),
                    session.to_owned(),
                ))
            });
        async move {
            let Some((_task, sender, coverage, pool, user, session)) = receipt else {
                return Ok(());
            };
            let start = Instant::now();
            let mut writing = None;
            let result = timeout(RECEIPT_BUDGET, async {
                if recover_mutex_lock(&coverage.counts).pending != 0 {
                    sender.request_session_flush(&user, &session);
                    coverage.wait_for_calls().await;
                }
                // Delivery settles after COMMIT acknowledgement. Only then can
                // a standalone writer take over. A timeout leaves the final
                // batch free to append its receipt without racing a second writer.
                let snapshot = {
                    let c = recover_mutex_lock(&coverage.counts);
                    if c.committed {
                        return Ok(());
                    }
                    c.clone()
                };
                writing = Some(Instant::now());
                snapshot
                    .write_separately(&sender, &pool, &user, &session, generation)
                    .await
            })
            .await
            .map_err(timed_out)
            .flatten();
            let settled = writing.unwrap_or_else(Instant::now).duration_since(start);
            sender.record_coverage_timing(settled, writing.map(|t| t.elapsed()), &result);
            result
        }
    }
}
