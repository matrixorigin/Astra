// Shutdown permanently closes process-wide admission. Run in a separate binary.
use astra_credentials::{shutdown_refreshes, spawn_refresh};
use std::time::Duration;
use tokio::sync::oneshot;

#[tokio::test]
async fn shutdown_waits_for_detached_refreshes_and_fences_late_producers() {
    let (finish, pending) = oneshot::channel();
    drop(spawn_refresh(async move { pending.await.unwrap() }).unwrap());

    let shutdown = shutdown_refreshes(Duration::from_secs(5));
    tokio::pin!(shutdown);
    tokio::select! {
        biased;
        _ = &mut shutdown => panic!("shutdown missed a detached refresh"),
        _ = std::future::ready(()) => {}
    }
    assert!(spawn_refresh(async {}).is_err());
    finish.send(()).unwrap();
    shutdown.await;

    // A turn that finishes preflight after the drain observed zero cannot
    // start an exchange in the remaining lifetime of the runtime.
    assert!(spawn_refresh(async {}).is_err());
}
