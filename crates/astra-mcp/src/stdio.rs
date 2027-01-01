//! Process-wide ownership of stdio MCP server processes.
//!
//! Dropping a connection only schedules its cleanup. A process that exits
//! without waiting for that cleanup leaves the server running.

use std::future::Future;
use std::io;
use std::sync::LazyLock;
use std::time::Duration;

use rmcp::{
    RoleClient,
    service::{RxJsonRpcMessage, TxJsonRpcMessage},
    transport::{TokioChildProcess, Transport},
};
use tokio_util::sync::CancellationToken;
use tokio_util::task::{TaskTracker, task_tracker::TaskTrackerToken};

static CLOSING: LazyLock<CancellationToken> = LazyLock::new(CancellationToken::new);
static SERVERS: LazyLock<TaskTracker> = LazyLock::new(TaskTracker::new);

/// Cancelled when [`shutdown_stdio_servers`] starts.
pub(crate) fn connection_token() -> CancellationToken {
    CLOSING.child_token()
}

/// Permanently close every stdio MCP connection in this process and wait for
/// the servers to exit. Each server sees EOF on stdin and has a short grace
/// period before it is killed.
pub async fn shutdown_stdio_servers(timeout: Duration) {
    CLOSING.cancel();
    SERVERS.close();
    if tokio::time::timeout(timeout, SERVERS.wait()).await.is_err() {
        tracing::warn!("stdio MCP servers did not settle before shutdown");
    }
}

/// A stdio server that stays tracked until its process has been reaped, even
/// when initialization fails before a connection exists.
pub(crate) struct StdioServer(Option<(TokioChildProcess, TaskTrackerToken)>);

impl StdioServer {
    pub(crate) fn spawn(command: tokio::process::Command) -> io::Result<Self> {
        let tracked = SERVERS.token();
        Ok(Self(Some((TokioChildProcess::new(command)?, tracked))))
    }
}

impl Drop for StdioServer {
    fn drop(&mut self) {
        if let Some((mut child, tracked)) = self.0.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                if let Err(error) = child.graceful_shutdown().await {
                    tracing::warn!(%error, "failed to stop stdio MCP server");
                }
                drop(tracked);
            });
        }
    }
}

impl Transport<RoleClient> for StdioServer {
    type Error = io::Error;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        let send = self.0.as_mut().map(|(child, _)| child.send(item));
        async move {
            match send {
                Some(send) => send.await,
                None => Err(io::ErrorKind::NotConnected.into()),
            }
        }
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleClient>> {
        self.0.as_mut()?.0.receive().await
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        match self.0.take() {
            Some((mut child, _tracked)) => child.graceful_shutdown().await,
            None => Ok(()),
        }
    }
}
