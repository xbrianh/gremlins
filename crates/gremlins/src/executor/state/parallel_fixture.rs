//! Observations and controlled damage of exact persisted parallel resume facts.
use super::contracts::StateStore;
use super::{blob_names, durable};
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

fn record(id: &str) -> Map<String, Value> {
    let dir = super::fixture_family_location(id).into_path();
    let record =
        durable::read_json_map(&dir.join("state.json")).expect("read parallel attempt record");
    assert_eq!(record.get("id").and_then(Value::as_str), Some(id));
    record
}

pub(in crate::executor) fn remove_checkpoint(id: &str) {
    record(id);
    let dir = super::fixture_family_location(id).into_path();
    std::fs::remove_file(dir.join("state.json")).expect("remove parallel checkpoint");
}

pub(in crate::executor) fn write_invalid_checkpoint_json(id: &str) {
    record(id);
    let dir = super::fixture_family_location(id).into_path();
    std::fs::write(dir.join("state.json"), "not json").expect("corrupt parallel checkpoint");
}

pub(in crate::executor) fn remove_cursor(id: &str) {
    let mut record = record(id);
    assert!(record.remove("cursor").is_some(), "saved child cursor");
    let dir = super::fixture_family_location(id).into_path();
    durable::write_state(&dir, &record).expect("write parallel checkpoint without cursor");
}

pub(in crate::executor) fn set_invalid_cursor_type(id: &str) {
    let mut record = record(id);
    let cursor = record
        .get_mut("cursor")
        .and_then(Value::as_object_mut)
        .expect("saved child cursor object");
    let stage_type = cursor.get_mut("type").expect("saved child cursor type");
    *stage_type = Value::String("invalid-stage-type".into());
    let dir = super::fixture_family_location(id).into_path();
    durable::write_state(&dir, &record)
        .expect("write parallel checkpoint with invalid cursor type");
}

pub(in crate::executor) fn remove_parallel_loop_iter(id: &str) {
    let mut record = record(id);
    assert!(
        record.remove("parallel_loop_iter").is_some(),
        "saved parallel loop iteration"
    );
    let dir = super::fixture_family_location(id).into_path();
    durable::write_state(&dir, &record).expect("write parallel checkpoint without loop iteration");
}

pub(in crate::executor) fn set_numeric_parallel_loop_iter(id: &str) {
    let mut record = record(id);
    let iteration = record
        .get_mut("parallel_loop_iter")
        .expect("saved parallel loop iteration");
    *iteration = Value::from(42);
    let dir = super::fixture_family_location(id).into_path();
    durable::write_state(&dir, &record)
        .expect("write parallel checkpoint with numeric loop iteration");
}

pub(in crate::executor) fn write_invalid_definition_archive_json(id: &str) {
    let revision = committed_revision(id);
    let dir = super::fixture_family_location(id).into_path();
    let archive = dir.join(
        blob_names::definition_archive_name(&revision.0)
            .expect("valid committed definition revision"),
    );
    assert!(archive.is_file(), "selected immutable definition archive");
    std::fs::write(archive, "not json").expect("corrupt selected immutable definition archive");
}

fn saved_cursor(record: &Map<String, Value>) -> Option<&Value> {
    record.get("cursor").filter(|cursor| !cursor.is_null())
}

pub(in crate::executor) fn outer_done_published(id: &str) -> bool {
    let record = record(id);
    saved_cursor(&record)
        .is_some_and(|cursor| cursor["child"]["child"]["branches"]["done"]["done"] == true)
}

pub(in crate::executor) fn inner_done_published(id: &str) -> bool {
    let record = record(id);
    saved_cursor(&record)
        .is_some_and(|cursor| cursor["child"]["branches"]["inner_done"]["done"] == true)
}

pub(in crate::executor) struct StoppedParallelFrame(Value);

pub(in crate::executor) fn stopped_parallel_frame(id: &str) -> StoppedParallelFrame {
    let record = record(id);
    StoppedParallelFrame(saved_cursor(&record).expect("saved parent cursor").clone())
}

impl StoppedParallelFrame {
    pub(in crate::executor) fn assert_round_children(
        &self,
        iteration: u64,
        slow_id: &str,
        done_id: &str,
    ) -> String {
        assert_eq!(self.0["child"]["iteration"], iteration);
        let branches = &self.0["child"]["child"]["branches"];
        assert_eq!(branches["slow"]["cursor_run_id"], slow_id);
        assert_eq!(branches["done"]["cursor_run_id"], done_id);
        branches["slow"]["cursor_run_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    pub(in crate::executor) fn assert_queued_unadmitted(&self) {
        let queued = &self.0["child"]["child"]["branches"]["queued"];
        assert_eq!(queued["done"], false);
        assert!(queued
            .as_object()
            .expect("queued branch record")
            .get("cursor_run_id")
            .is_none());
    }

    pub(in crate::executor) fn assert_worker_cursor(&self, state: &dyn StateStore) {
        let record = state
            .read_checkpoint()
            .expect("read supplied worker checkpoint")
            .decode_object()
            .expect("decode supplied worker checkpoint");
        assert_eq!(saved_cursor(&record), Some(&self.0));
    }
}

pub(in crate::executor) fn assert_saved_child_index(id: &str, expected: u64) {
    let record = record(id);
    let cursor = saved_cursor(&record).expect("saved child cursor");
    assert_eq!(cursor["child_index"], expected);
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::executor) struct CommittedRevision(String);

pub(in crate::executor) fn committed_revision(id: &str) -> CommittedRevision {
    let record = record(id);
    let revision = record
        .get("definition_revision")
        .and_then(Value::as_str)
        .filter(|revision| !revision.is_empty())
        .expect("nonempty committed definition revision");
    CommittedRevision(revision.to_owned())
}

pub(in crate::executor) fn assert_saved_loop(id: &str, expected: &str) {
    let record = record(id);
    assert_eq!(
        record.get("parallel_loop_iter").and_then(Value::as_str),
        Some(expected)
    );
}

pub(in crate::executor) fn assert_saved_cursor_presence(id: &str, expected: bool) {
    let record = record(id);
    assert_eq!(saved_cursor(&record).is_some(), expected);
}

pub(in crate::executor) fn assert_terminal_cursor(id: &str) {
    let record = record(id);
    let cursor = saved_cursor(&record).expect("saved terminal child cursor");
    assert_eq!(cursor["done"], true);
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
