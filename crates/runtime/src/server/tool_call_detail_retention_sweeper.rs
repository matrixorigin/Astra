//! Retention window for trace bodies: tool call arguments and results, and
//! model invocation output and error text.
//!
//! Bodies are cleared after the window; the execution facts and the terminal
//! `agent_events` row stay until their session is deleted.

use std::sync::Arc;

use astra_core::SharedPool;

const SWEEP_INTERVAL_SECS: u64 = 3_600;
const SWEEP_BATCH_ROWS: u32 = 1_000;
/// Rows cleared per sweep are bounded so one leader cannot hold the database
/// for long; a remaining backlog is reported and resumes on the next tick.
const SWEEP_MAX_BATCHES: usize = 100;

/// Days a stored tool call body is kept.
pub const TRACE_BODY_RETENTION_DAYS_ENV: &str = "ASTRA_TRACE_BODY_RETENTION_DAYS";
pub const DEFAULT_TRACE_BODY_RETENTION_DAYS: u32 = 15;

/// Read [`TRACE_BODY_RETENTION_DAYS_ENV`].
pub(crate) fn trace_body_retention_days_from_env() -> u32 {
    trace_body_retention_days(std::env::var(TRACE_BODY_RETENTION_DAYS_ENV).ok().as_deref())
}

/// Unset uses the default; a value that is not a positive integer is reported
/// and uses the default.
fn trace_body_retention_days(value: Option<&str>) -> u32 {
    let Some(value) = value else {
        return DEFAULT_TRACE_BODY_RETENTION_DAYS;
    };
    match value.trim().parse::<u32>() {
        Ok(days) if days > 0 => days,
        _ => {
            tracing::error!(
                target: "astra_runtime::tool_call_detail_retention_sweeper",
                env = TRACE_BODY_RETENTION_DAYS_ENV,
                value,
                default_days = DEFAULT_TRACE_BODY_RETENTION_DAYS,
                "invalid tool call body retention; using the default"
            );
            DEFAULT_TRACE_BODY_RETENTION_DAYS
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ToolCallBodyRetentionOutcome {
    pub rows_cleared: u64,
    /// The sweep stopped at its batch bound with rows still due.
    pub backlog_remaining: bool,
}

impl ToolCallBodyRetentionOutcome {
    /// Only a full table-specific batch can indicate another page.
    fn record_batch(&mut self, counts: [u64; 3], limit: u32) -> bool {
        for count in counts {
            self.rows_cleared = self.rows_cleared.saturating_add(count);
        }
        counts
            .into_iter()
            .any(|count| count >= u64::from(limit.max(1)))
    }
}

/// Clear bodies captured more than `retention_days` ago.
pub async fn run_tool_call_body_retention_once(
    pool: &SharedPool,
    retention_days: u32,
    batch_rows: u32,
    max_batches: usize,
) -> Result<ToolCallBodyRetentionOutcome, sqlx::Error> {
    let mut outcome = ToolCallBodyRetentionOutcome::default();
    for _ in 0..max_batches {
        // Each statement clears at most `batch_rows` rows of one table.
        let tools = astra_services::storage::expire_agent_tool_call_detail_bodies(
            pool.get(),
            retention_days,
            batch_rows,
        )
        .await?;
        let (models, attempts) = astra_services::storage::expire_agent_model_call_bodies(
            pool.get(),
            retention_days,
            batch_rows,
        )
        .await?;
        if !outcome.record_batch([tools, models, attempts], batch_rows) {
            return Ok(outcome);
        }
    }
    outcome.backlog_remaining = true;
    Ok(outcome)
}

pub(crate) fn spawn_tool_call_detail_retention_sweeper(
    pool: SharedPool,
    lease: Arc<crate::server::sweeper_lease::SweeperLease>,
    cancel: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let retention_days = trace_body_retention_days_from_env();
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(std::time::Duration::from_secs(SWEEP_INTERVAL_SECS));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {
                    match lease.check_leader().await {
                        crate::server::sweeper_lease::LeaderStatus::Leader => {}
                        crate::server::sweeper_lease::LeaderStatus::NotLeader => continue,
                        crate::server::sweeper_lease::LeaderStatus::Unavailable(error) => {
                            tracing::warn!(
                                target: "astra_runtime::tool_call_detail_retention_sweeper",
                                %error,
                                "sweeper lease check unavailable, skipping sweep"
                            );
                            continue;
                        }
                    }
                    match run_tool_call_body_retention_once(
                        &pool,
                        retention_days,
                        SWEEP_BATCH_ROWS,
                        SWEEP_MAX_BATCHES,
                    )
                    .await
                    {
                        Ok(outcome) if outcome.backlog_remaining => tracing::warn!(
                            target: "astra_runtime::tool_call_detail_retention_sweeper",
                            rows_cleared = outcome.rows_cleared,
                            retention_days,
                            "tool call body retention is behind; the next sweep continues"
                        ),
                        Ok(outcome) => tracing::debug!(
                            target: "astra_runtime::tool_call_detail_retention_sweeper",
                            rows_cleared = outcome.rows_cleared,
                            retention_days,
                            "tool call body retention sweep finished"
                        ),
                        Err(error) => tracing::warn!(
                            target: "astra_runtime::tool_call_detail_retention_sweeper",
                            %error,
                            "tool call body retention sweep failed"
                        ),
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_tables_do_not_report_a_backlog_when_their_sum_exceeds_one_page() {
        let mut outcome = ToolCallBodyRetentionOutcome::default();
        assert!(!outcome.record_batch([1, 3, 4], 5));
        assert_eq!(outcome.rows_cleared, 8);
        for counts in [[5, 0, 0], [0, 5, 0], [0, 0, 5]] {
            assert!(outcome.record_batch(counts, 5));
        }
    }

    #[test]
    fn retention_days_default_to_fifteen_and_reject_non_positive_values() {
        assert_eq!(trace_body_retention_days(None), 15);
        assert_eq!(trace_body_retention_days(Some(" 30 ")), 30);
        for invalid in ["0", "-1", "two", ""] {
            assert_eq!(trace_body_retention_days(Some(invalid)), 15, "{invalid}");
        }
    }
}
