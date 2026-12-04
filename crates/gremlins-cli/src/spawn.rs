//! Session entry points with explicit daemon startup policy.

use crate::daemon_client::DaemonSession;

/// Ensure the executor daemon is running and return a connected session.
pub(crate) async fn ensure_executor() -> Result<DaemonSession, String> {
    DaemonSession::connect(true).await
}

/// Connect to an existing executor without starting one.
pub(crate) async fn connect() -> Result<DaemonSession, String> {
    DaemonSession::connect(false).await
}
