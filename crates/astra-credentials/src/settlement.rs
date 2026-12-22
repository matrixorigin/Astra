//! Process lifetime for credential rotations that can outlive their callers.
use std::{sync::LazyLock, time::Duration};
use tokio::{sync::watch, task::JoinHandle};

static SETTLING: LazyLock<watch::Sender<usize>> = LazyLock::new(|| watch::channel(0).0);

struct Settlement;

impl Drop for Settlement {
    fn drop(&mut self) {
        SETTLING.send_modify(|count| *count -= 1);
    }
}

/// Register before spawning so shutdown also sees a refresh awaiting its first poll.
/// Dropping the returned handle detaches the caller without abandoning persistence.
pub fn spawn_refresh<F>(refresh: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    SETTLING.send_modify(|count| *count += 1);
    let guard = Settlement;
    tokio::spawn(async move {
        let _guard = guard;
        refresh.await
    })
}

/// Wait for native and legacy rotations under one shutdown deadline.
pub async fn drain_refreshes(timeout: Duration) {
    let mut count = SETTLING.subscribe();
    if tokio::time::timeout(timeout, count.wait_for(|n| *n == 0))
        .await
        .is_err()
    {
        tracing::warn!("credential refresh did not settle before shutdown");
    }
}
