//! Physical fixture interventions, and copy synchronization.
use super::{RawAttempt, Uri};

impl dyn super::contracts::StateStore + Send + Sync {
    pub async fn assert_output_outside_backing(&self, output: &std::path::Path) {
        let parent = output
            .parent()
            .expect("output has a parent")
            .canonicalize()
            .expect("canonicalize existing output parent");
        let probe = format!("checkout-isolation-{}", uuid::Uuid::new_v4().simple());
        assert!(
            self.publish_blob_if_absent(&probe, b"probe".to_vec())
                .await
                .expect("publish isolation probe"),
            "isolation probe name collision"
        );
        let isolated =
            parent.ancestors().try_fold(
                true,
                |isolated, ancestor| match std::fs::symlink_metadata(ancestor.join(&probe)) {
                    Ok(_) => Ok(false),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(isolated),
                    Err(error) => Err(error),
                },
            );
        self.delete_blob(&probe)
            .await
            .expect("delete isolation probe");
        assert!(
            isolated.expect("observe isolation probe at output ancestors"),
            "output destination is inside the backing"
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PreparationCopyPoint {
    Staging,
    Retained,
}

struct CopyBarrier {
    staged_artifact: Option<Uri>,
    released: std::sync::Mutex<bool>,
    release: std::sync::Condvar,
    entered: tokio::sync::Notify,
    evidence: std::sync::Mutex<Option<Vec<u8>>>,
}

static PREPARATION_COPIES: std::sync::Mutex<
    Vec<(
        std::path::PathBuf,
        PreparationCopyPoint,
        std::sync::Arc<CopyBarrier>,
    )>,
> = std::sync::Mutex::new(Vec::new());

/// Synchronizes physical work only; retains no worker, source or scoped owner.
pub struct PreparationCopyBarrier {
    barrier: std::sync::Arc<CopyBarrier>,
}

impl PreparationCopyBarrier {
    pub fn arm_staging(attempt: &RawAttempt, staged_artifact: Option<Uri>) -> Self {
        Self::arm(attempt, PreparationCopyPoint::Staging, staged_artifact)
    }

    pub fn arm_retained_copy(attempt: &RawAttempt) -> Self {
        Self::arm(attempt, PreparationCopyPoint::Retained, None)
    }

    fn arm(
        attempt: &RawAttempt,
        point: PreparationCopyPoint,
        staged_artifact: Option<Uri>,
    ) -> Self {
        let target = super::raw_fixture::directory(attempt).to_path_buf();
        let barrier = std::sync::Arc::new(CopyBarrier {
            staged_artifact,
            released: std::sync::Mutex::new(false),
            release: std::sync::Condvar::new(),
            entered: tokio::sync::Notify::new(),
            evidence: std::sync::Mutex::new(None),
        });
        PREPARATION_COPIES
            .lock()
            .unwrap()
            .push((target, point, barrier.clone()));
        Self { barrier }
    }

    pub async fn entered(&self) {
        self.barrier.entered.notified().await;
    }

    pub fn release(&self) {
        *self.barrier.released.lock().unwrap() = true;
        self.barrier.release.notify_all();
    }

    pub fn assert_copy_completed(&self, expected: &[u8]) {
        assert_eq!(
            self.barrier.evidence.lock().unwrap().as_deref(),
            Some(expected),
            "the admitted physical copy must finish before destination reacquisition"
        );
    }
}

impl Drop for PreparationCopyBarrier {
    fn drop(&mut self) {
        self.release();
        PREPARATION_COPIES
            .lock()
            .unwrap()
            .retain(|(_, _, barrier)| !std::sync::Arc::ptr_eq(barrier, &self.barrier));
    }
}

pub(super) struct PreparationCopyObservation(std::sync::Arc<CopyBarrier>);

impl PreparationCopyObservation {
    pub(super) fn completed(self, destination: &std::path::Path) -> std::io::Result<()> {
        *self.0.evidence.lock().unwrap() = Some(std::fs::read(destination)?);
        Ok(())
    }

    /// Record the requested payload from a staged artifact namespace.
    pub(super) fn staged(self, artifacts: &std::path::Path) -> std::io::Result<()> {
        let Some(uri) = self.0.staged_artifact.as_ref() else {
            return Ok(());
        };
        let path =
            super::artifacts::artifact_path_in(artifacts, uri).map_err(std::io::Error::other)?;
        self.completed(&path)
    }
}

fn pause_copy(
    root: &std::path::Path,
    point: PreparationCopyPoint,
) -> Option<PreparationCopyObservation> {
    let barrier = {
        let mut barriers = PREPARATION_COPIES.lock().unwrap();
        let index = barriers.iter().position(|(target, expected, _)| {
            target.file_name() == root.file_name()
                && target.parent().and_then(|path| path.canonicalize().ok())
                    == root.parent().and_then(|path| path.canonicalize().ok())
                && *expected == point
        })?;
        barriers.swap_remove(index).2
    };
    barrier.entered.notify_one();
    let mut released = barrier.released.lock().unwrap();
    while !*released {
        released = barrier.release.wait(released).unwrap();
    }
    drop(released);
    Some(PreparationCopyObservation(barrier))
}

pub(super) fn pause_staging_copy(root: &std::path::Path) -> Option<PreparationCopyObservation> {
    pause_copy(root, PreparationCopyPoint::Staging)
}

pub(super) fn pause_retained_copy(
    destination: &std::path::Path,
) -> Option<PreparationCopyObservation> {
    let root = destination.parent()?.parent()?;
    pause_copy(root, PreparationCopyPoint::Retained)
}
