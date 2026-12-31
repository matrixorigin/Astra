//! Count call deliveries on the producing execution, before admission. The
//! worker already reports final outcomes after commit, including retry and
//! shutdown uncertainty. Never infer delivery from the Run outcome.
use super::TurnEventBuffer;
use crate::event_ingestion::measurement::{
    IngestionDeliveryKey, IngestionDeliveryTerminal, IngestionMeasurementReceiver,
    IngestionMeasurementSink,
};
use crate::event_ingestion::{IngestionEvent, IngestionSender};
use astra_core::sync_poison::recover_mutex_lock;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct Coverage {
    reports: Option<(IngestionMeasurementSink, IngestionMeasurementReceiver)>,
    run: Option<String>,
    models: i64,
    tools: i64,
    rejected: i64,
    unresolved: i64,
    pub(super) invalid: bool,
}

impl Coverage {
    fn bind_run(&mut self, run: Option<&str>) {
        match (self.run.as_deref(), run) {
            (None, Some(run)) => self.run = Some(run.to_owned()),
            (Some(bound), Some(run)) if bound == run => {}
            _ => self.invalid = true,
        }
    }

    pub(super) fn reject_tools(&mut self, run: Option<&str>, count: usize) {
        self.bind_run(run);
        self.tools += count as i64;
        self.rejected += count as i64;
    }

    fn account(&mut self, outcome: IngestionDeliveryTerminal) {
        // Reservations and unobservable calls start unresolved. A timeout
        // leaves all outstanding permits counted, even after we drop the receiver.
        match outcome {
            IngestionDeliveryTerminal::CommittedInserted => {}
            // A replay confirms delivery but cannot prove a second distinct call.
            IngestionDeliveryTerminal::CommittedReplayed => self.invalid = true,
            IngestionDeliveryTerminal::Rejected(_) => self.rejected += 1,
            IngestionDeliveryTerminal::Unknown(_) => return,
        }
        self.unresolved -= 1;
    }

    fn drain_ready(&mut self, reports: &mut IngestionMeasurementReceiver) {
        while let Ok(report) = reports.try_recv() {
            self.account(report.terminal);
        }
    }

    async fn settle(
        &mut self,
        sender: &IngestionSender,
        user: &str,
        session: &str,
    ) -> Option<IngestionMeasurementReceiver> {
        let (sink, mut reports) = self.reports.take()?;
        drop(sink);
        self.drain_ready(&mut reports);
        if self.unresolved == 0 {
            return None;
        }
        sender.request_session_flush(user, session);
        // Outstanding permits keep the channel open. On timeout the remaining
        // calls stay unresolved unless the writer sees an actual report.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            match tokio::time::timeout_at(deadline, reports.recv()).await {
                Ok(Some(report)) => self.account(report.terminal),
                Ok(None) => return None,
                Err(_) => return Some(reports),
            }
        }
    }

    fn status(&self, generation: u64) -> &'static str {
        if self.rejected != 0 {
            "incomplete"
        } else if self.invalid || self.unresolved != 0 || generation > 1 {
            "unknown"
        } else {
            "complete"
        }
    }

    async fn write(
        mut self,
        pool: &sqlx::MySqlPool,
        user: &str,
        session: &str,
        run: &str,
        generation: u64,
        pending: Option<IngestionMeasurementReceiver>,
    ) -> Result<(), sqlx::Error> {
        let mut conn =
            crate::cancellation_safe_db::CancellationSafePoolConnection::acquire(pool).await?;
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
            // The writer may have committed while we waited for the same
            // session lock. Never wait for another task while holding it.
            if let Some(mut reports) = pending {
                self.drain_ready(&mut reports);
            }
            sqlx::query("INSERT INTO agent_run_trace_coverage
                (user_id,run_id,session_id,expected_models,expected_tools,rejected,unresolved,delivery_status)
                SELECT user_id,run_id,session_id,?,?,?,?,? FROM agent_runs
                WHERE user_id=? AND session_id=? AND run_id=? AND run_generation=? AND terminal_at IS NOT NULL")
                .bind(self.models).bind(self.tools).bind(self.rejected).bind(self.unresolved).bind(self.status(generation))
                .bind(user).bind(session).bind(run).bind(generation as i64).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        conn.release();
        Ok(())
    }
}

impl TurnEventBuffer {
    pub(super) fn enqueue_call(&self, sender: &IngestionSender, event: IngestionEvent) -> bool {
        let mut c = recover_mutex_lock(&self.trace_coverage);
        c.bind_run(event.run_id.as_deref());
        if event.model_call_detail.is_some() {
            c.models += 1;
        } else {
            c.tools += 1;
        }
        let key = IngestionDeliveryKey((c.models + c.tools) as u64);
        // Limit outstanding receipts, not the number of calls in a long Run.
        let (sink, mut reports) = c
            .reports
            .take()
            .unwrap_or_else(|| IngestionMeasurementSink::bounded(256));
        c.drain_ready(&mut reports);
        let token = sink.try_start(key);
        c.reports = Some((sink, reports));
        c.unresolved += 1;
        drop(c);
        sender.enqueue_call(event, token.ok().map(|(token, _)| token))
    }

    /// Called only by the owner after durable Run settlement. A missing
    /// receipt (including a process crash) is never proof of completeness.
    /// Detach the small delivery counters so the caller can drop the resident
    /// loop state and its stream senders before waiting for persistence.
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
                let mut coverage = recover_mutex_lock(&self.trace_coverage);
                (coverage.run.as_deref() == Some(run)).then(|| {
                    (
                        sender.coverage_tasks.token(),
                        sender.clone(),
                        std::mem::take(&mut *coverage),
                        pool.clone(),
                        user.to_owned(),
                        session.to_owned(),
                        run.to_owned(),
                    )
                })
            });
        async move {
            let Some((_task, sender, mut c, pool, user, session, run)) = receipt else {
                return Ok(());
            };
            let start = Instant::now();
            let pending = c.settle(&sender, &user, &session).await;
            let writing = Instant::now();
            // Settlement depends on event writers. Only compete for their
            // shared DB budget once they have finished or timed out.
            let result = tokio::time::timeout(Duration::from_secs(3), async {
                let _permit = sender
                    .db_limiter
                    .acquire()
                    .await
                    .map_err(std::io::Error::other)?;
                c.write(&pool, &user, &session, &run, generation, pending)
                    .await
            })
            .await;
            sender.record_coverage_timing(writing.duration_since(start), writing.elapsed());
            result.map_err(|_| {
                sqlx::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "trace coverage write timed out",
                ))
            })?
        }
    }
}
