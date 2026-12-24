//! Process lifetime for credential rotations that can outlive their callers.
use std::{sync::LazyLock, time::Duration};
use tokio::{sync::watch, task::JoinHandle};

// The value closes admission. Each receiver keeps shutdown waiting until its
// refresh has finished, including when the caller drops the join handle.
static CLOSING: LazyLock<watch::Sender<bool>> = LazyLock::new(|| watch::channel(false).0);

/// Register before scheduling so shutdown covers the first poll through persistence.
pub fn spawn_refresh<F>(refresh: F) -> Result<JoinHandle<F::Output>, String>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    // Subscribe first. Either shutdown sees this receiver, or the flag is
    // already set and the caller cannot start an exchange.
    let ticket = CLOSING.subscribe();
    if *ticket.borrow() {
        return Err("credential refresh unavailable during shutdown".into());
    }
    Ok(tokio::spawn(async move {
        let _ticket = ticket;
        refresh.await
    }))
}

/// Close admission permanently before waiting for native and legacy refreshes.
pub async fn shutdown_refreshes(timeout: Duration) {
    CLOSING.send_replace(true);
    drain_refreshes(timeout).await;
}

/// Wait for current rotations without closing admission.
pub async fn drain_refreshes(timeout: Duration) {
    if tokio::time::timeout(timeout, CLOSING.closed())
        .await
        .is_err()
    {
        tracing::warn!("credential refresh did not settle before shutdown");
    }
}
