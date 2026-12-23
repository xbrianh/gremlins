//! Shared registration and cancellation admission for blocking state writers.
use super::{CancellationToken, CheckpointDestination, StateError};
use std::future::Future;
use std::sync::Arc;

// Owners are opaque lifetimes, never storage or mutation authority. Inner owners
// drop first, while the enclosing chain still protects their disposal.
struct StorageLifetime {
    _owner: Arc<dyn Send + Sync>,
    _enclosing: Option<Arc<StorageLifetime>>,
}

tokio::task_local! {
    static STORAGE_LIFETIME: Arc<StorageLifetime>;
}

/// Poll preparation inline, retaining its opaque resources in submitted work.
/// Tokio restores the previous value after each poll and drops the scoped future
/// under this value on cancellation; siblings never inherit the scope.
pub(in crate::executor) async fn storage_work_scope<F: Future>(
    owner: Arc<dyn Send + Sync>,
    future: F,
) -> F::Output {
    let lifetime = Arc::new(StorageLifetime {
        _owner: owner,
        _enclosing: STORAGE_LIFETIME.try_with(Arc::clone).ok(),
    });
    STORAGE_LIFETIME.scope(lifetime, future).await
}

struct StorageSubmission<W> {
    work: W,
    // Last even for never-run work: dispose captures before releasing exclusion.
    lifetime: Option<Arc<StorageLifetime>>,
}

struct StorageCompletion<R> {
    // An abandoned returned lock, stream or backing must die before its owners.
    result: R,
    _lifetime: Option<Arc<StorageLifetime>>,
}

impl<W> StorageSubmission<W> {
    fn run<R>(self) -> StorageCompletion<R>
    where
        W: FnOnce() -> R,
    {
        let result = (self.work)();
        StorageCompletion {
            result,
            _lifetime: self.lifetime,
        }
    }
}

/// Capture on the submitting task, not the blocking thread. The completion owns
/// the same hold continuously, but normal delivery unwraps it within state under
/// the caller's still-active scope. No hold escapes with the returned value.
pub(in crate::executor::ownership::state) async fn submit_blocking<R: Send + 'static>(
    work: impl FnOnce() -> R + Send + 'static,
) -> Result<R, tokio::task::JoinError> {
    let submission = StorageSubmission {
        work,
        lifetime: STORAGE_LIFETIME.try_with(Arc::clone).ok(),
    };
    let completion = tokio::task::spawn_blocking(move || submission.run()).await?;
    Ok(completion.result)
}

#[derive(Clone, Debug, Default)]
pub struct BlockingWriters {
    registrations: Arc<tokio::sync::RwLock<()>>,
}

/// Opaque cancellation admission for one registered blocking job.
pub struct WriterLease(tokio::sync::oneshot::Sender<()>);

impl WriterLease {
    /// Check calling-future abandonment first, then optional execution cancellation.
    pub fn check(&self, cancellation: &Option<CancellationToken>) -> Result<(), StateError> {
        check_writer(self)?;
        if cancellation
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return Err(StateError::Other("stage publication cancelled".into()));
        }
        Ok(())
    }
}

pub(in crate::executor::ownership::state) fn check_writer(
    lease: &WriterLease,
) -> Result<(), StateError> {
    if lease.0.is_closed() {
        return Err(StateError::Other("state write cancelled".into()));
    }
    Ok(())
}

#[cfg(test)]
pub(in crate::executor::ownership::state) fn live_test_lease(
) -> (WriterLease, tokio::sync::oneshot::Receiver<()>) {
    let (lease, owner) = tokio::sync::oneshot::channel();
    (WriterLease(lease), owner)
}

/// Single-use authority on an exact backing, already included in its drain group.
/// Dropping without submission abandons the destination and releases registration.
pub struct RegisteredCheckpointWriter {
    destination: Box<dyn CheckpointDestination>,
    permit: tokio::sync::OwnedRwLockReadGuard<()>,
}

impl RegisteredCheckpointWriter {
    pub(in crate::executor) async fn submit(
        self,
        job: impl FnOnce(&dyn CheckpointDestination, &WriterLease) -> Result<(), StateError>
            + Send
            + 'static,
    ) -> Result<(), StateError> {
        let Self {
            destination,
            permit,
        } = self;
        spawn(permit, move |lease| job(destination.as_ref(), lease)).await
    }
}

struct BlockingJob<W> {
    write: W,
    lease: WriterLease,
    // Last within the submitted work: captures drop before the drain permit,
    // and the submission releases its lifetime hold after both.
    _permit: tokio::sync::OwnedRwLockReadGuard<()>,
}

impl<W> BlockingJob<W> {
    fn run<R>(self) -> Result<R, StateError>
    where
        W: FnOnce(&WriterLease) -> Result<R, StateError>,
    {
        check_writer(&self.lease)?;
        (self.write)(&self.lease)
    }
}

async fn spawn<R: Send + 'static>(
    permit: tokio::sync::OwnedRwLockReadGuard<()>,
    write: impl FnOnce(&WriterLease) -> Result<R, StateError> + Send + 'static,
) -> Result<R, StateError> {
    let (lease, owner) = tokio::sync::oneshot::channel();
    let job = BlockingJob {
        write,
        lease: WriterLease(lease),
        _permit: permit,
    };
    let result = submit_blocking(move || job.run())
        .await
        .map_err(|error| StateError::Other(error.to_string()))?;
    drop(owner);
    result
}

impl BlockingWriters {
    /// Register the owned exact destination before any blocking-pool queueing.
    pub async fn reserve(
        &self,
        destination: Box<dyn CheckpointDestination>,
    ) -> RegisteredCheckpointWriter {
        let permit = self.register().await;
        RegisteredCheckpointWriter {
            destination,
            permit,
        }
    }

    pub(in crate::executor::ownership::state) async fn run<R: Send + 'static>(
        &self,
        write: impl FnOnce(&WriterLease) -> Result<R, StateError> + Send + 'static,
    ) -> Result<R, StateError> {
        let permit = self.register().await;
        spawn(permit, write).await
    }

    async fn register(&self) -> tokio::sync::OwnedRwLockReadGuard<()> {
        self.registrations.clone().read_owned().await
    }

    /// Wait for this group's reservations and jobs without permanently closing it.
    pub async fn drain(&self) {
        drop(self.registrations.write().await);
    }
}
