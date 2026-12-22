//! Observations and controlled damage of exact persisted parallel resume facts.
use super::contracts::StateStore;
use super::{blob_names, durable, StateData};
use serde_json::{Map, Value};

pub(in crate::executor) struct AttemptObservation {
    directory: std::path::PathBuf,
}

struct RegistryLock {
    _file: std::fs::File,
}

impl Drop for RegistryLock {
    fn drop(&mut self) {}
}

impl super::AttemptPin {
    pub(in crate::executor) fn observe_attempt(id: &str, state: &StateData) -> AttemptObservation {
        let pin = Self::select(id);
        pin.assert_worker_backing(state);
        let directory = durable::latest_attempt_dir(id).expect("select observed attempt");
        AttemptObservation { directory }
    }
}

impl AttemptObservation {
    pub(in crate::executor) fn cleanup_command(
        &self,
        workspace: &std::path::Path,
        marker: &std::path::Path,
    ) -> String {
        fn quote(path: &std::path::Path) -> String {
            format!(
                "'{}'",
                path.to_str()
                    .expect("UTF-8 shell path")
                    .replace('\'', "'\\''")
            )
        }
        format!(
            "test -d {} && test -f {} && test -f {} && touch {}",
            quote(workspace),
            quote(&self.directory.join("state.json")),
            quote(&self.directory.join("closed")),
            quote(marker),
        )
    }

    pub(in crate::executor) fn assert_closed_checkpoint(&self) {
        for name in ["state.json", "closed"] {
            assert!(std::fs::metadata(self.directory.join(name))
                .expect("read retained attempt file metadata")
                .is_file());
        }
    }

    pub(in crate::executor) fn assert_purged(&self) {
        let error = std::fs::symlink_metadata(&self.directory)
            .expect_err("original attempt directory must be purged");
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    }

    pub(in crate::executor) fn assert_first_attempt(&self, id: &str) {
        assert_eq!(self.directory, durable::attempt_dir_path(id, 1));
    }

    pub(in crate::executor) fn write_conversation(&self, bytes: &[u8]) {
        std::fs::write(self.directory.join("artifacts/turn.json"), bytes)
            .expect("write unregistered conversation");
    }

    pub(in crate::executor) fn assert_chat_bytes(&self, log: &[u8], conversation: &[u8]) {
        assert_eq!(
            std::fs::read(self.directory.join(super::contracts::RUN_LOG_BLOB))
                .expect("read persisted chat log"),
            log
        );
        assert_eq!(
            std::fs::read(self.directory.join("artifacts/turn.json"))
                .expect("read persisted conversation"),
            conversation
        );
    }

    pub(in crate::executor) fn lock_registry(&self) -> impl Drop {
        RegistryLock {
            _file: durable::acquire_lock(&self.directory.join(blob_names::REGISTRY))
                .expect("lock original attempt registry"),
        }
    }

    pub(in crate::executor) fn has_publication_staging(&self) -> bool {
        let mut present = false;
        for entry in std::fs::read_dir(self.directory.join("artifacts"))
            .expect("read original attempt artifacts")
        {
            let entry = entry.expect("read original attempt artifact entry");
            present |= entry
                .file_name()
                .to_string_lossy()
                .starts_with("publication-");
        }
        present
    }

    pub(in crate::executor) fn has_finished_marker(&self) -> bool {
        match std::fs::symlink_metadata(self.directory.join(super::contracts::FINISHED_MARKER)) {
            Ok(metadata) => {
                assert!(metadata.is_file(), "finished marker is a regular file");
                true
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(error) => panic!("read original attempt finished marker: {error}"),
        }
    }
}

impl StateData {
    pub(in crate::executor) fn install_finished_sentinel(&self, bytes: &[u8]) {
        self.remove_finished_sentinel();
        assert!(self
            .store_ref()
            .publish_blob_if_absent(super::contracts::FINISHED_MARKER, bytes)
            .expect("install finished sentinel"));
    }

    pub(in crate::executor) fn assert_finished_sentinel(&self, bytes: &[u8]) {
        assert_eq!(
            self.store_ref()
                .read_blob(super::contracts::FINISHED_MARKER)
                .expect("read finished sentinel"),
            bytes
        );
    }

    pub(in crate::executor) fn remove_finished_sentinel(&self) {
        self.store_ref()
            .delete_blob(super::contracts::FINISHED_MARKER)
            .expect("delete finished sentinel");
    }
}

impl dyn super::contracts::StateStore + Send + Sync {
    pub(crate) fn assert_output_outside_backing(&self, output: &std::path::Path) {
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
    let dir = durable::latest_attempt_dir(id).expect("select parallel attempt");
    let record =
        durable::read_json_map(&dir.join("state.json")).expect("read parallel attempt record");
    assert_eq!(record.get("id").and_then(Value::as_str), Some(id));
    record
}

pub(in crate::executor) fn remove_checkpoint(id: &str) {
    record(id);
    let dir = durable::latest_attempt_dir(id).expect("select parallel attempt");
    std::fs::remove_file(dir.join("state.json")).expect("remove parallel checkpoint");
}

pub(in crate::executor) fn write_invalid_checkpoint_json(id: &str) {
    record(id);
    let dir = durable::latest_attempt_dir(id).expect("select parallel attempt");
    std::fs::write(dir.join("state.json"), "not json").expect("corrupt parallel checkpoint");
}

pub(in crate::executor) fn remove_cursor(id: &str) {
    let mut record = record(id);
    assert!(record.remove("cursor").is_some(), "saved child cursor");
    let dir = durable::latest_attempt_dir(id).expect("select parallel attempt");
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
    let dir = durable::latest_attempt_dir(id).expect("select parallel attempt");
    durable::write_state(&dir, &record)
        .expect("write parallel checkpoint with invalid cursor type");
}

pub(in crate::executor) fn remove_parallel_loop_iter(id: &str) {
    let mut record = record(id);
    assert!(
        record.remove("parallel_loop_iter").is_some(),
        "saved parallel loop iteration"
    );
    let dir = durable::latest_attempt_dir(id).expect("select parallel attempt");
    durable::write_state(&dir, &record).expect("write parallel checkpoint without loop iteration");
}

pub(in crate::executor) fn set_numeric_parallel_loop_iter(id: &str) {
    let mut record = record(id);
    let iteration = record
        .get_mut("parallel_loop_iter")
        .expect("saved parallel loop iteration");
    *iteration = Value::from(42);
    let dir = durable::latest_attempt_dir(id).expect("select parallel attempt");
    durable::write_state(&dir, &record)
        .expect("write parallel checkpoint with numeric loop iteration");
}

pub(in crate::executor) fn write_invalid_definition_archive_json(id: &str) {
    let revision = committed_revision(id);
    let dir = durable::latest_attempt_dir(id).expect("select parallel attempt");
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

    pub(in crate::executor) fn assert_worker_cursor(&self, state: &StateData) {
        let record = state
            .store_ref()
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
