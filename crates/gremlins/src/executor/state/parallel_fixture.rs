//! Physical fixture enumeration, interventions, and copy synchronization.
use super::contracts::StateStore;
use super::{blob_names, durable, FamilyLocation, FamilyObservation};
use serde_json::{Map, Value};

impl dyn super::contracts::StateStore + Send + Sync {
    pub(in crate::executor) fn assert_output_outside_backing(&self, output: &std::path::Path) {
        let parent = output
            .parent()
            .expect("output has a parent")
            .canonicalize()
            .expect("canonicalize existing output parent");
        let probe = format!(
            "checkout-isolation-{}",
            super::secure_token_hex(16).expect("generate isolation probe name")
        );
        assert!(
            self.publish_blob_if_absent(&probe, b"probe")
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
        self.delete_blob(&probe).expect("delete isolation probe");
        assert!(
            isolated.expect("observe isolation probe at output ancestors"),
            "output destination is inside the backing"
        );
    }
}

impl super::FileSystemStateStore {
    pub(in crate::executor) fn overwrite_accounting_log(&self, bytes: &[u8]) {
        std::fs::write(self.root.path().join(super::contracts::RUN_LOG_BLOB), bytes)
            .expect("overwrite accounting log");
    }

    pub(in crate::executor) fn remove_accounting_log(&self) {
        std::fs::remove_file(self.root.path().join(super::contracts::RUN_LOG_BLOB))
            .expect("remove accounting log");
    }

    pub(in crate::executor) fn accounting_checkpoint_bytes(&self) -> Vec<u8> {
        let name = blob_names::replacement_blob_name(super::contracts::ReservedBlob::SLOT_0)
            .expect("accounting checkpoint name");
        self.read_blob(name).expect("read accounting checkpoint")
    }

    pub(in crate::executor) fn overwrite_accounting_checkpoint(&self, bytes: &[u8]) {
        let name = blob_names::replacement_blob_name(super::contracts::ReservedBlob::SLOT_0)
            .expect("accounting checkpoint name");
        std::fs::write(self.root.path().join(name), bytes)
            .expect("overwrite accounting checkpoint");
    }

    pub(in crate::executor) fn remove_accounting_checkpoint(&self) {
        let name = blob_names::replacement_blob_name(super::contracts::ReservedBlob::SLOT_0)
            .expect("accounting checkpoint name");
        std::fs::remove_file(self.root.path().join(name)).expect("remove accounting checkpoint");
    }

    pub(in crate::executor) fn overwrite_accounting_rows(&self, bytes: &[u8]) {
        std::fs::write(
            self.root.path().join(super::contracts::TOKEN_USAGE_JSONL),
            bytes,
        )
        .expect("overwrite accounting rows");
    }

    pub(in crate::executor) fn corrupt_accounting_checkpoint(&self) {
        let name = blob_names::replacement_blob_name(super::contracts::ReservedBlob::SLOT_0)
            .expect("accounting checkpoint name");
        std::fs::write(self.root.path().join(name), b"invalid journal")
            .expect("corrupt accounting checkpoint");
    }

    pub(in crate::executor) fn obstruct_accounting_checkpoint(&self) {
        let name = blob_names::replacement_blob_name(super::contracts::ReservedBlob::SLOT_0)
            .expect("accounting checkpoint name");
        let checkpoint = self.root.path().join(name);
        std::fs::remove_file(&checkpoint).expect("remove flushed accounting checkpoint");
        std::fs::create_dir(&checkpoint).expect("obstruct accounting checkpoint");
    }

    pub(in crate::executor) fn obstruct_accounting_log(&self) {
        let log = self.root.path().join(super::contracts::RUN_LOG_BLOB);
        match std::fs::remove_file(&log) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("failed to remove parent WAL before sabotage: {error}"),
        }
        std::fs::create_dir(&log).expect("obstruct parent accounting log");
    }
}

pub(in crate::executor::ownership) fn fixture_family_observations(
    id: &str,
) -> Box<dyn Iterator<Item = FamilyObservation>> {
    super::backend::family_observations(id).expect("enumerate persisted fixture attempts")
}

impl FamilyLocation {
    pub(in crate::executor::ownership) fn read_parallel_checkpoint(self) -> Map<String, Value> {
        durable::read_json_map(&self.into_path().join("state.json"))
            .expect("read parallel attempt record")
    }

    pub(in crate::executor::ownership) fn write_parallel_checkpoint(
        self,
        record: &Map<String, Value>,
    ) -> Result<(), super::contracts::StateError> {
        durable::write_state(&self.into_path(), record)
    }

    pub(in crate::executor::ownership) fn remove_parallel_checkpoint(self) {
        std::fs::remove_file(self.into_path().join("state.json"))
            .expect("remove parallel checkpoint");
    }

    pub(in crate::executor::ownership) fn write_invalid_parallel_checkpoint_json(self) {
        std::fs::write(self.into_path().join("state.json"), "not json")
            .expect("corrupt parallel checkpoint");
    }

    pub(in crate::executor::ownership) fn write_invalid_parallel_definition_archive_json(
        self,
        revision: &str,
    ) {
        let archive = self.into_path().join(
            blob_names::definition_archive_name(revision)
                .expect("valid committed definition revision"),
        );
        assert!(archive.is_file(), "selected immutable definition archive");
        std::fs::write(archive, "not json").expect("corrupt selected immutable definition archive");
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PreparationCopyPoint {
    Staging,
    Retained,
}

struct CopyBarrier {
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
pub(in crate::executor) struct PreparationCopyBarrier {
    barrier: std::sync::Arc<CopyBarrier>,
}

impl PreparationCopyBarrier {
    pub(in crate::executor) fn arm_staging(id: &str) -> Self {
        Self::arm(id, PreparationCopyPoint::Staging)
    }

    pub(in crate::executor) fn arm_retained_copy(id: &str) -> Self {
        Self::arm(id, PreparationCopyPoint::Retained)
    }

    fn arm(id: &str, point: PreparationCopyPoint) -> Self {
        let attempt = match point {
            PreparationCopyPoint::Staging => 1,
            PreparationCopyPoint::Retained => 2,
        };
        let target = durable::attempt_dir_path(id, attempt);
        let barrier = std::sync::Arc::new(CopyBarrier {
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

    pub(in crate::executor) async fn entered(&self) {
        self.barrier.entered.notified().await;
    }

    pub(in crate::executor) fn release(&self) {
        *self.barrier.released.lock().unwrap() = true;
        self.barrier.release.notify_all();
    }

    pub(in crate::executor) fn assert_binary_copy_completed(&self) {
        assert_eq!(
            self.barrier.evidence.lock().unwrap().as_deref(),
            Some([0x00, 0xff, 0x80, 0x41, 0x0a].as_slice()),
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
