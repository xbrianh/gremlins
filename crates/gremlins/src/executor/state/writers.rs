//! Shared registration and cancellation admission for blocking state writers.
use super::contracts::StateError;
use std::sync::Arc;

#[derive(Clone, Debug, Default)]
pub(super) struct BlockingWriters {
    registrations: Arc<tokio::sync::RwLock<()>>,
}

pub(super) type WriterLease = tokio::sync::oneshot::Sender<()>;

pub(super) fn check_writer(lease: &WriterLease) -> Result<(), StateError> {
    if lease.is_closed() {
        return Err(StateError::Other("state write cancelled".into()));
    }
    Ok(())
}

impl BlockingWriters {
    pub(super) async fn run<R: Send + 'static>(
        &self,
        write: impl FnOnce(&WriterLease) -> Result<R, StateError> + Send + 'static,
    ) -> Result<R, StateError> {
        // Register before spawning, including jobs still queued on the blocking pool.
        let permit = self.registrations.clone().read_owned().await;
        let (lease, owner) = tokio::sync::oneshot::channel();
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            // Drop the job's captures before releasing the drain permit.
            check_writer(&lease).and_then(move |()| write(&lease))
        })
        .await
        .map_err(|error| StateError::Other(error.to_string()))?;
        drop(owner);
        result
    }

    pub(super) async fn drain(&self) {
        drop(self.registrations.write().await);
    }
}
