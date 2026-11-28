use super::*;

const SWEEP_INTERVAL_SECS: u64 = 300;
const SWEEP_BATCH_LIMIT: u32 = 500;

pub async fn expire_due_device_leases_once(
    pool: &SharedPool,
    limit: u32,
) -> Result<u64, sqlx::Error> {
    let due = sqlx::query(
        "SELECT 1 FROM session_device_leases
         WHERE status = 'active' AND expires_at <= NOW(6)
         LIMIT 1",
    )
    .fetch_optional(pool.get())
    .await?;
    if due.is_none() {
        return Ok(0);
    }

    let result = sqlx::query(
        "UPDATE session_device_leases
         SET status = 'expired', revoked_at = NOW(6), updated_at = NOW(6)
         WHERE status = 'active' AND expires_at <= NOW(6)
         ORDER BY expires_at ASC
         LIMIT ?",
    )
    .bind(i64::from(limit.clamp(1, SWEEP_BATCH_LIMIT)))
    .execute(pool.get())
    .await?;
    Ok(result.rows_affected())
}

pub(crate) fn spawn_device_lease_expiry_sweeper(
    pool: SharedPool,
    lease: Arc<crate::server::sweeper_lease::SweeperLease>,
    cancel: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(std::time::Duration::from_secs(SWEEP_INTERVAL_SECS));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {
                    'tick: {
                        match lease.check_leader().await {
                            crate::server::sweeper_lease::LeaderStatus::Leader => {}
                            crate::server::sweeper_lease::LeaderStatus::NotLeader => break 'tick,
                            crate::server::sweeper_lease::LeaderStatus::Unavailable(e) => {
                                tracing::warn!(
                                    target: "astra_runtime::device_lease_sweeper",
                                    error = %e,
                                    "sweeper lease check unavailable, skipping sweep"
                                );
                                break 'tick;
                            }
                        }
                        if let Err(error) = expire_due_device_leases_once(&pool, SWEEP_BATCH_LIMIT).await {
                            tracing::warn!(
                                target: "astra_runtime::device_lease_sweeper",
                                error = %error,
                                "device lease expiry sweeper failed"
                            );
                        }
                    }
                }
            }
        }
    })
}
