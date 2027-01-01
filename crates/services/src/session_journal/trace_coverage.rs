//! One set of delivery counters per producing execution. Only the owner of
//! a durable Run terminal can seal the counters for persistence.
use super::TurnEventBuffer;
use crate::event_ingestion::measurement::{DeliveryGuard, IngestionDeliveryTerminal};
use crate::event_ingestion::{IngestionEvent, IngestionSender, ModelInvocationRecord};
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
    combined_attempted: bool,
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

    // Both writers hold the session lock. The Run can finish after the batch
    // reads its owner, so test terminal eligibility in the insert itself.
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
    fn reserve(self: &Arc<Self>, run: Option<&str>, model: bool) -> Option<DeliveryGuard> {
        let mut c = recover_mutex_lock(&self.counts);
        if c.terminal_generation.is_some() {
            return None;
        }
        c.bind_run(run);
        if model {
            c.models += 1;
        } else {
            c.tools += 1;
        }
        c.pending += 1;
        Some(DeliveryGuard::for_run(self.clone()))
    }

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

    pub(crate) async fn insert_with_calls<'a>(
        tx: &mut sqlx::MySqlConnection,
        producers: impl Iterator<Item = (&'a IngestionEvent, &'a Self, usize)>,
    ) -> Result<Vec<(&'a Self, &'a IngestionEvent)>, sqlx::Error> {
        // Claim all eligible producers before the first statement. If any
        // insert fails, retry the calls alone and let each owner fall back.
        let candidates = producers
            .filter_map(|(event, owner, count)| {
                let (receipt, generation) = owner.receipt_for_calls(count)?;
                Some((event, owner, receipt, generation))
            })
            .collect::<Vec<_>>();
        let mut receipts = Vec::new();
        for (event, owner, receipt, generation) in candidates {
            if receipt
                .insert(tx, &event.user_id, &event.session_id, generation)
                .await?
            {
                receipts.push((owner, event));
            }
        }
        Ok(receipts)
    }

    fn receipt_for_calls(&self, inserted: usize) -> Option<(Counts, u64)> {
        let mut c = recover_mutex_lock(&self.counts);
        if c.combined_attempted || c.pending != inserted as i64 {
            return None;
        }
        let generation = c.terminal_generation?;
        c.combined_attempted = true;
        // Only the transaction's private copy may count uncommitted inserts.
        let mut snapshot = c.clone();
        snapshot.pending = 0;
        Some((snapshot, generation))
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

/// A child producer has a Run but no user-visible session turn.
#[derive(Clone)]
pub struct ModelCallSite {
    pub run_id: String,
    pub generation: u64,
    pub turn: Option<u32>,
    pub round: u32,
}

/// The only mutable state shared with private model requests is the Run receipt.
pub struct AuxiliaryTrace {
    user: String,
    session: String,
    site: ModelCallSite,
    sender: IngestionSender,
    coverage: Arc<RunCoverage>,
}

pub struct AuxiliaryInvocation<'a> {
    trace: &'a AuxiliaryTrace,
    delivery: DeliveryGuard,
}

impl AuxiliaryTrace {
    /// Reserve before awaiting I/O. Dropping an unfinished delivery leaves
    /// the same unknown outcome as any other interrupted producer.
    pub fn begin(&self) -> Option<AuxiliaryInvocation<'_>> {
        Some(AuxiliaryInvocation {
            trace: self,
            delivery: self.coverage.reserve(Some(&self.site.run_id), true)?,
        })
    }
}

impl AuxiliaryInvocation<'_> {
    pub fn record(self, build: impl FnOnce(ModelCallSite) -> ModelInvocationRecord) {
        let trace = self.trace;
        let record = build(trace.site.clone());
        // No auxiliary tool request can be dispatched.
        if !record.tool_calls.is_empty() {
            trace
                .coverage
                .reject_tools(Some(&trace.site.run_id), record.tool_calls.len());
        }
        let event = IngestionEvent::model_invocation(record, &trace.user, &trace.session, false);
        trace.sender.enqueue_call(event, self.delivery);
    }
}

impl TurnEventBuffer {
    pub(super) fn coverage(&self) -> &Arc<RunCoverage> {
        self.trace_coverage.get_or_init(Arc::default)
    }

    pub(super) fn enqueue_call(&self, sender: &IngestionSender, event: IngestionEvent) -> bool {
        let Some(delivery) = self
            .coverage()
            .reserve(event.run_id.as_deref(), event.model_call_detail.is_some())
        else {
            return false;
        };
        sender.enqueue_call(event, delivery)
    }

    pub fn model_call_site(&self, run: &str, generation: u64, round: u32) -> ModelCallSite {
        ModelCallSite {
            run_id: run.to_owned(),
            generation,
            turn: self.session_turn,
            round,
        }
    }

    /// Share the bound delivery budget without borrowing the current tool
    /// batch or the primary model's input prefix.
    pub fn auxiliary_trace(&self, run: &str, round: u32) -> Option<AuxiliaryTrace> {
        let (user, session, generation, sender) = self.trace_ingestion.as_ref()?;
        if self.scope_rejected {
            return None;
        }
        Some(AuxiliaryTrace {
            user: user.clone(),
            session: session.clone(),
            site: self.model_call_site(run, *generation, round),
            sender: sender.clone(),
            coverage: self.coverage().clone(),
        })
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
        self.settle_tool_requests(None, &mut []);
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
                if c.terminal_generation.is_some() || c.run.as_deref().is_some_and(|id| id != run) {
                    return None;
                }
                c.terminal_generation = Some(generation);
                // A client can be constructed but never used. Seal its handle
                // without writing a receipt for a Run that produced no calls.
                c.run.as_ref()?;
                drop(c);
                Some((
                    sender.coverage_tasks.token(),
                    sender.clone(),
                    coverage.clone(),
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
