//! Pinned, writer-side assertions for resume history tests.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
};

use tokio::sync::Notify;

use serde_json::{json, Map, Value};

use crate::executor::gremlin::{
    materialize_history, TEST_ACTIVE_INVOCATIONS as ACTIVE_INVOCATIONS,
};

use super::{
    blob_names,
    contracts::{StateError, StateStore, FINISHED_MARKER},
    durable,
    filesystem::FileSystemStateStore,
};

const ACCEPTANCE_HISTORY: &[u8] = b"historical bytes\n\0";

#[derive(PartialEq, Eq)]
pub(in crate::executor) struct AttemptPin {
    directory: PathBuf,
}

#[derive(PartialEq, Eq)]
pub(in crate::executor) struct TreeSnapshot {
    entries: BTreeMap<PathBuf, TreeEntry>,
}

#[derive(PartialEq, Eq)]
enum TreeEntry {
    Directory,
    File(Vec<u8>),
    Symlink(PathBuf),
}

#[derive(PartialEq, Eq)]
pub(in crate::executor) struct RecordSnapshot {
    bytes: Vec<u8>,
}

#[derive(PartialEq, Eq)]
pub(in crate::executor) struct EnclosingValues {
    model: Value,
    task_models: Value,
}

pub(in crate::executor) struct RejectionFixture {
    directory: PathBuf,
    original: Map<String, Value>,
}

impl std::fmt::Debug for AttemptPin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AttemptPin")
    }
}

impl std::fmt::Debug for TreeSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TreeSnapshot")
    }
}

impl std::fmt::Debug for EnclosingValues {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EnclosingValues")
    }
}

impl std::fmt::Debug for RecordSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RecordSnapshot")
    }
}

struct RegistryLock {
    _file: fs::File,
}

impl Drop for RegistryLock {
    fn drop(&mut self) {}
}

impl AttemptPin {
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

impl AttemptPin {
    fn exec_log_path(&self, stem: &str) -> PathBuf {
        assert_eq!(
            Path::new(stem).file_name(),
            Some(std::ffi::OsStr::new(stem)),
            "exec log stem must be one filename component"
        );
        self.directory
            .join("command_logs")
            .join(format!("exec-{stem}.log"))
    }

    pub(in crate::executor) fn exec_log_text(&self, stem: &str) -> String {
        fs::read_to_string(self.exec_log_path(stem)).expect("read expected exec log")
    }

    pub(in crate::executor) fn obstruct_command_logs(&self) {
        fs::write(self.directory.join("command_logs"), "block")
            .expect("obstruct command log directory with a regular file");
    }

    pub(in crate::executor) fn assert_no_drain_events_sidecar(&self) {
        assert!(!self
            .exec_log_path("drain")
            .with_extension("log.events")
            .exists());
    }

    pub(in crate::executor) fn assert_no_resilient_log(&self) {
        assert!(!self.exec_log_path("resilient").exists());
    }

    pub(in crate::executor) fn assert_exec_log_contained(&self) {
        let path = self.exec_log_path("_________etc_passwd");
        assert!(path.exists());
        let directory = self.directory.join("command_logs").canonicalize().unwrap();
        assert!(path.canonicalize().unwrap().starts_with(directory));
    }

    pub(in crate::executor) fn observe_terminal(&self) -> TerminalObservation {
        self.register_terminal(TerminalFault::None, false)
    }

    pub(in crate::executor) fn arrange_terminal_patch_failure(&self) -> TerminalObservation {
        self.register_terminal(TerminalFault::Patch, false)
    }

    pub(in crate::executor) fn arrange_terminal_marker_failure(&self) -> TerminalObservation {
        self.register_terminal(TerminalFault::Marker, false)
    }

    pub(in crate::executor) fn gate_command_close(&self) -> TerminalObservation {
        self.register_terminal(TerminalFault::None, true)
    }

    fn register_terminal(&self, fault: TerminalFault, gate: bool) -> TerminalObservation {
        let state = Arc::new(TerminalState {
            fault,
            gate,
            marker_attempts: AtomicUsize::new(0),
            pid: AtomicUsize::new(0),
            closing: Notify::new(),
            release_close: Notify::new(),
            closed: AtomicUsize::new(0),
            drains: AtomicUsize::new(0),
        });
        let inserted = {
            let mut table = observations().lock().unwrap();
            match table.entry(self.directory.clone()) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(state.clone());
                    true
                }
                std::collections::btree_map::Entry::Occupied(_) => false,
            }
        };
        // Panic outside the lock: a duplicate must not poison the registry.
        assert!(inserted, "attempt already has a terminal observation");
        TerminalObservation {
            directory: self.directory.clone(),
            state,
        }
    }

    pub(in crate::executor) fn publish_final(&self) {
        let store = FileSystemStateStore::from_path(self.directory.clone());
        assert!(store
            .publish_blob_if_absent("final", b"complete")
            .expect("publish final blob"));
    }

    pub(in crate::executor) fn assert_final(&self) {
        let store = FileSystemStateStore::from_path(self.directory.clone());
        assert_eq!(
            store.read_blob("final").expect("read final blob"),
            b"complete"
        );
    }

    pub(in crate::executor) fn assert_terminal(&self, status: &str, exit: i64) {
        let record = strict_record(&self.directory);
        assert_eq!(record.get("status").and_then(Value::as_str), Some(status));
        assert_eq!(record.get("exit_code").and_then(Value::as_i64), Some(exit));
        assert!(!record.contains_key(ACTIVE_INVOCATIONS));
    }

    pub(in crate::executor) fn assert_terminal_end_time(&self) {
        assert!(strict_record(&self.directory)
            .get("ended_at")
            .is_some_and(Value::is_string));
    }

    pub(in crate::executor) fn assert_nonterminal(&self) {
        let record = strict_record(&self.directory);
        assert!(record.get("exit_code").is_none_or(Value::is_null));
        assert!(record.get("ended_at").is_none_or(Value::is_null));
        assert_ne!(record.get("status").and_then(Value::as_str), Some("done"));
        assert_ne!(
            record.get("status").and_then(Value::as_str),
            Some("stopped")
        );
    }

    pub(in crate::executor) fn assert_no_finished_marker(&self) {
        let store = FileSystemStateStore::from_path(self.directory.clone());
        assert!(!store
            .try_exists(FINISHED_MARKER)
            .expect("check finished marker existence"));
    }

    pub(in crate::executor) fn select(id: &str) -> Self {
        let directory = super::fixture_family_location(id).into_path();
        let record = strict_record(&directory);
        assert_eq!(record.get("id").and_then(Value::as_str), Some(id));
        Self { directory }
    }

    pub(in crate::executor) fn assert_recorded_project_root(&self, expected: &str) {
        let record = strict_record(&self.directory);
        assert_eq!(record.get("project_root"), Some(&json!(expected)));
    }

    pub(in crate::executor) fn assert_recorded_running(&self) {
        let record = strict_record(&self.directory);
        assert_eq!(record.get("status"), Some(&json!("running")));
    }

    pub(in crate::executor) fn assert_recorded_log_level(&self, expected: &str) {
        let record = strict_record(&self.directory);
        assert_eq!(record.get("log_level"), Some(&json!(expected)));
    }

    pub(in crate::executor) fn assert_recorded_stopped(&self) {
        let record = strict_record(&self.directory);
        assert_eq!(record.get("status"), Some(&json!("stopped")));
    }

    pub(in crate::executor) fn bind_rejected_log_level_assertion(&self) -> impl Fn() + '_ {
        let baseline =
            materialize_history(&FileSystemStateStore::from_path(self.directory.clone()));
        move || {
            assert_eq!(
                materialize_history(&FileSystemStateStore::from_path(self.directory.clone())),
                baseline
            );
        }
    }

    pub(in crate::executor) fn assert_worker_backing(&self, state: &dyn StateStore) {
        let mut probe =
            tempfile::NamedTempFile::new_in(&self.directory).expect("create attempt backing probe");
        let payload = b"claimed attempt backing\n";
        probe.write_all(payload).expect("write backing probe");
        probe.flush().expect("flush backing probe");
        let basename = probe
            .path()
            .file_name()
            .expect("probe basename")
            .to_str()
            .expect("probe basename is UTF-8");
        let read = state.read_blob(basename);
        probe.close().expect("close and remove backing probe");
        assert_eq!(read.expect("read worker backing probe"), payload);
    }

    pub(in crate::executor) fn assert_finished_marker_mtime_is_last(&self) {
        let checkpoint = fs::metadata(self.directory.join("state.json"))
            .expect("read checkpoint metadata")
            .modified()
            .expect("read checkpoint modification time");
        let finished = fs::metadata(self.directory.join(super::contracts::FINISHED_MARKER))
            .expect("read finished marker metadata")
            .modified()
            .expect("read finished marker modification time");
        assert!(
            checkpoint <= finished,
            "checkpoint is newer than finished marker"
        );
    }

    pub(in crate::executor) fn assert_removed(self) {
        let error = fs::symlink_metadata(&self.directory)
            .expect_err("pinned attempt directory should be gone");
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    }

    pub(in crate::executor) fn remove_definition_mirror(&self) {
        fs::remove_file(self.directory.join("definition.json"))
            .expect("remove existing definition mirror");
    }

    pub(in crate::executor) fn assert_model_selection(
        &self,
        model: &str,
        model_override: &str,
        metadata: &Value,
    ) {
        let record = strict_record(&self.directory);
        assert_eq!(record.get("model"), Some(&json!(model)));
        assert_eq!(record.get("model_override"), Some(&json!(model_override)));
        assert_eq!(record.get("metadata"), Some(metadata));
    }

    pub(in crate::executor) fn assert_done(&self) {
        assert_eq!(
            strict_record(&self.directory).get("status"),
            Some(&json!("done"))
        );
    }

    pub(in crate::executor) fn arrange_branch_resume_ready(&self) {
        let record = strict_record(&self.directory);
        let workspace = record
            .get("workdir")
            .and_then(Value::as_str)
            .filter(|workspace| !workspace.is_empty())
            .expect("recorded branch workspace is nonempty");
        fs::create_dir_all(workspace).expect("recreate branch workspace");
        fs::write(Path::new(workspace).join("resume-ready"), "ready")
            .expect("write branch resume prerequisite");
        self.set_stopped();
    }

    pub(in crate::executor) fn assert_finished_file(&self) {
        assert!(self
            .directory
            .join(super::contracts::FINISHED_MARKER)
            .is_file());
    }

    pub(in crate::executor) fn edit_saved_script_helper(&self) {
        let store = FileSystemStateStore::from_path(self.directory.clone());
        store
            .delete_blob("bin/lib/common.sh")
            .expect("delete saved script helper");
        assert!(store
            .publish_blob_if_absent("bin/lib/common.sh", b"VALUE='saved-edited'\n")
            .expect("publish edited saved script helper"));
    }

    pub(in crate::executor) fn recorded_root_branch_child_id(&self) -> String {
        Value::Object(strict_record(&self.directory))
            .pointer("/cursor/branches/branch/cursor_run_id")
            .and_then(Value::as_str)
            .expect("recorded root branch child ID is a string")
            .to_owned()
    }

    pub(in crate::executor) fn definition_mirror(&self) -> Vec<u8> {
        fs::read(self.directory.join("definition.json")).expect("read definition mirror")
    }

    pub(in crate::executor) fn tree_snapshot(&self) -> TreeSnapshot {
        snapshot(&self.directory)
    }

    pub(in crate::executor) fn root_snapshot(&self) -> TreeSnapshot {
        snapshot(self.directory.parent().expect("attempt has state root"))
    }

    pub(in crate::executor) fn record_snapshot(&self) -> RecordSnapshot {
        let bytes = fs::read(self.directory.join("state.json")).expect("read state record");
        let _: Map<String, Value> =
            serde_json::from_slice(&bytes).expect("state record is a JSON object");
        RecordSnapshot { bytes }
    }

    pub(in crate::executor) fn set_stopped(&self) {
        let mut record = strict_record(&self.directory);
        record.insert("status".into(), json!("stopped"));
        durable::write_state(&self.directory, &record).expect("write stopped status");
    }

    pub(in crate::executor) fn seed_selection_profile(&self, profile: Option<&str>) {
        let mut record = strict_record(&self.directory);
        match profile {
            Some(profile) => {
                record.insert("model_selection_profile".into(), json!(profile));
            }
            None => {
                record.remove("model_selection_profile");
            }
        }
        durable::write_state(&self.directory, &record).expect("write selection profile");
    }

    pub(in crate::executor) fn assert_null_selection_profile(&self) {
        let record = strict_record(&self.directory);
        assert_eq!(record.get("model_selection_profile"), Some(&Value::Null));
    }

    pub(in crate::executor) fn enclosing_values(
        &self,
        scout: &str,
        implement: &str,
    ) -> EnclosingValues {
        let record = strict_record(&self.directory);
        let model = record
            .get("enclosing_model")
            .expect("saved enclosing model");
        let task_models = record
            .get("enclosing_task_models")
            .expect("saved enclosing task models");
        assert_eq!(task_models["Scout"], scout);
        assert_eq!(task_models["Implement"], implement);
        EnclosingValues {
            model: model.clone(),
            task_models: task_models.clone(),
        }
    }

    pub(in crate::executor) fn assert_history(&self, snapshots: &[&[u8]]) {
        let record = strict_record(&self.directory);
        let history = record
            .get("definition_history")
            .and_then(Value::as_array)
            .expect("definition history is an array");
        assert_eq!(history.len(), snapshots.len());
        assert!(!history.is_empty(), "definition history is nonempty");
        let store = FileSystemStateStore::from_path(self.directory.clone());
        let mut ids = BTreeSet::new();
        let mut predecessor = Value::Null;
        for (entry, expected) in history.iter().zip(snapshots) {
            let entry = entry.as_object().expect("history entry is an object");
            let id = entry
                .get("id")
                .and_then(Value::as_str)
                .expect("revision ID is a string");
            assert!(ids.insert(id), "duplicate revision ID: {id}");
            assert_eq!(entry.get("predecessor"), Some(&predecessor));
            assert_eq!(
                crate::executor::state::read_definition_archive(&store, id)
                    .expect("read immutable revision"),
                *expected
            );
            predecessor = Value::String(id.to_owned());
        }
        assert_eq!(record.get("definition_revision"), Some(&predecessor));
    }

    pub(in crate::executor) fn assert_nonempty_materialized_history(&self) {
        let store = FileSystemStateStore::from_path(self.directory.clone());
        let tree = materialize_history(&store);
        let history = tree
            .get("progress_history")
            .and_then(Value::as_array)
            .expect("materialized progress history is an array");
        assert!(
            !history.is_empty(),
            "materialized progress history is nonempty"
        );
    }

    pub(in crate::executor) fn seed_acceptance_history(&self) {
        fs::write(
            self.directory.join("artifacts/acceptance-history"),
            ACCEPTANCE_HISTORY,
        )
        .expect("seed acceptance history");
    }

    pub(in crate::executor) fn assert_acceptance_history(&self) {
        assert_eq!(
            fs::read(self.directory.join("artifacts/acceptance-history"))
                .expect("read acceptance history"),
            ACCEPTANCE_HISTORY
        );
    }

    pub(in crate::executor) fn stop_at_gate(&self, frame: Value) {
        let mut record = strict_record(&self.directory);
        record.insert("status".into(), json!("stopped"));
        durable::write_state(&self.directory, &record).expect("write stopped state");
        record.insert("stage".into(), json!("gate"));
        record.insert("cursor".into(), frame);
        durable::write_state(&self.directory, &record).expect("write gate cursor");
    }

    pub(in crate::executor) fn seed_misleading_hints_at_gate(&self) {
        let mut record = strict_record(&self.directory);
        assert_eq!(
            record
                .get("cursor")
                .and_then(|cursor| cursor.pointer("/child/name")),
            Some(&json!("gate"))
        );
        record.insert("stage".into(), json!("wrong-stage"));
        record.insert("sub_stage".into(), json!("wrong-leaf"));
        record.insert("model_stage_path".into(), json!("wrong/path"));
        record.insert("active_sequence".into(), json!(["wrong-sequence"]));
        durable::write_state(&self.directory, &record).expect("write misleading hints");
    }

    pub(in crate::executor) fn recorded_branch_child_id(&self) -> String {
        strict_record(&self.directory)
            .get("cursor")
            .and_then(|cursor| cursor.pointer("/child/branches/branch/cursor_run_id"))
            .and_then(Value::as_str)
            .expect("recorded branch child ID is a string")
            .to_owned()
    }

    pub(in crate::executor) fn rejection_fixture(&self) -> RejectionFixture {
        RejectionFixture {
            directory: self.directory.clone(),
            original: strict_record(&self.directory),
        }
    }
}

impl RejectionFixture {
    pub(in crate::executor) fn missing_cursor(&self) {
        let mut record = self.original.clone();
        record.remove("cursor");
        durable::write_state(&self.directory, &record).expect("write missing cursor");
    }

    pub(in crate::executor) fn malformed_cursor(&self) {
        let mut record = self.original.clone();
        record.insert("cursor".into(), json!({"malformed": true}));
        durable::write_state(&self.directory, &record).expect("write malformed cursor");
    }

    pub(in crate::executor) fn original_cursor(&self) {
        durable::write_state(&self.directory, &self.original).expect("restore original record");
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TerminalFault {
    None,
    Patch,
    Marker,
}

struct TerminalState {
    fault: TerminalFault,
    gate: bool,
    marker_attempts: AtomicUsize,
    pid: AtomicUsize,
    closing: Notify,
    release_close: Notify,
    closed: AtomicUsize,
    drains: AtomicUsize,
}

/// Owns only fixture registration, never a store or a writer.
pub(in crate::executor) struct TerminalObservation {
    directory: PathBuf,
    state: Arc<TerminalState>,
}

fn observations() -> &'static Mutex<BTreeMap<PathBuf, Arc<TerminalState>>> {
    static TABLE: OnceLock<Mutex<BTreeMap<PathBuf, Arc<TerminalState>>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn observation(root: &Path) -> Option<Arc<TerminalState>> {
    observations().lock().unwrap().get(root).cloned()
}

impl Drop for TerminalObservation {
    fn drop(&mut self) {
        {
            let mut table = observations().lock().unwrap();
            if table
                .get(&self.directory)
                .is_some_and(|state| Arc::ptr_eq(state, &self.state))
            {
                table.remove(&self.directory);
            }
        }
        // Also unblock a retained close observation when a test unwinds.
        self.state.release_close.notify_one();
    }
}

impl TerminalObservation {
    pub(in crate::executor) fn marker_attempts(&self) -> usize {
        self.state.marker_attempts.load(Ordering::SeqCst)
    }

    pub(in crate::executor) fn record_command_pid(&self, pid: usize) {
        assert!(
            pid > 0 && libc::pid_t::try_from(pid).is_ok(),
            "invalid command PID"
        );
        self.state.pid.store(pid, Ordering::SeqCst);
    }

    pub(in crate::executor) async fn wait_for_command_close(&self) {
        self.state.closing.notified().await;
    }

    pub(in crate::executor) fn release_command_close(&self) {
        self.state.release_close.notify_one();
    }

    pub(in crate::executor) fn assert_command_reaped(&self) {
        self.state.assert_command_reaped();
    }

    pub(in crate::executor) fn successful_command_closes(&self) -> usize {
        self.state.closed.load(Ordering::SeqCst)
    }

    pub(in crate::executor) fn drains(&self) -> usize {
        self.state.drains.load(Ordering::SeqCst)
    }
}

impl TerminalState {
    fn assert_command_reaped(&self) {
        let pid = self.pid.load(Ordering::SeqCst);
        assert!(pid > 0, "command PID was not recorded");
        assert_eq!(
            unsafe { libc::kill(pid as libc::pid_t, 0) },
            -1,
            "command still alive"
        );
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
    }
}

fn injected_terminal_error(operation: &str) -> StateError {
    StateError::Io(std::io::Error::other(format!(
        "injected terminal {operation} failure"
    )))
}

pub(super) fn observe_checkpoint(root: &Path, bytes: &[u8]) -> Result<(), StateError> {
    let Some(state) = observation(root) else {
        return Ok(());
    };
    if state.fault != TerminalFault::Patch {
        return Ok(());
    }
    let candidate: Map<String, Value> = serde_json::from_slice(bytes)?;
    let terminal = candidate
        .get("exit_code")
        .and_then(Value::as_i64)
        .is_some_and(|exit| {
            candidate.get("status").and_then(Value::as_str)
                == Some(if exit == 0 { "done" } else { "stopped" })
        })
        && candidate.get("ended_at").is_some_and(Value::is_string)
        && !candidate.contains_key(ACTIVE_INVOCATIONS);
    if terminal {
        return Err(injected_terminal_error("patch"));
    }
    Ok(())
}

pub(super) fn observe_publication(root: &Path, name: &str) -> Result<(), StateError> {
    let Some(state) = observation(root) else {
        return Ok(());
    };
    if name == FINISHED_MARKER {
        state.marker_attempts.fetch_add(1, Ordering::SeqCst);
        if state.fault == TerminalFault::Marker {
            return Err(injected_terminal_error("marker"));
        }
    }
    Ok(())
}

pub(super) fn observe_drain(root: &Path) {
    let Some(state) = observation(root) else {
        return;
    };
    if state.gate {
        state.assert_command_reaped();
        assert_eq!(
            state.closed.load(Ordering::SeqCst),
            1,
            "pump not joined before drain"
        );
        state.drains.fetch_add(1, Ordering::SeqCst);
    }
}

pub(super) struct CloseObservation {
    state: Arc<TerminalState>,
}

pub(super) fn command_close(root: &Path, path: &Path) -> Option<CloseObservation> {
    let state = observation(root)?;
    if !state.gate {
        return None;
    }
    let remainder = path
        .strip_prefix(root)
        .ok()?
        .strip_prefix("command_logs")
        .ok()?;
    if remainder.as_os_str().is_empty() {
        return None;
    }
    Some(CloseObservation { state })
}

impl CloseObservation {
    pub(super) async fn entering(&self) {
        self.state.closing.notify_one();
        self.state.release_close.notified().await;
    }

    /// Called only after successful real close and release of the real writer.
    pub(super) fn succeeded(&self) {
        self.state.closed.fetch_add(1, Ordering::SeqCst);
    }
}

fn strict_record(directory: &Path) -> Map<String, Value> {
    let bytes = fs::read(directory.join("state.json")).expect("read state record");
    serde_json::from_slice(&bytes).expect("state record is a JSON object")
}

fn snapshot(root: &Path) -> TreeSnapshot {
    let mut entries = BTreeMap::new();
    collect(root, root, &mut entries);
    TreeSnapshot { entries }
}

fn collect(root: &Path, directory: &Path, entries: &mut BTreeMap<PathBuf, TreeEntry>) {
    for entry in fs::read_dir(directory).expect("read snapshot directory") {
        let entry = entry.expect("read snapshot entry");
        let path = entry.path();
        let kind = entry.file_type().expect("read snapshot entry type");
        let value = if kind.is_dir() {
            collect(root, &path, entries);
            TreeEntry::Directory
        } else if kind.is_symlink() {
            TreeEntry::Symlink(fs::read_link(&path).expect("read snapshot symlink"))
        } else {
            assert!(kind.is_file(), "unsupported snapshot entry: {path:?}");
            TreeEntry::File(fs::read(&path).expect("read snapshot file"))
        };
        entries.insert(path.strip_prefix(root).unwrap().to_path_buf(), value);
    }
}

pub(in crate::executor) struct PurgeFamilyEvidence {
    removed: Vec<PathBuf>,
    retained: Vec<PathBuf>,
    outside: Vec<PathBuf>,
    _targets: tempfile::TempDir,
}

impl AttemptPin {
    pub(in crate::executor) fn mixed_purge_family(&self, id: &str) -> PurgeFamilyEvidence {
        use std::os::unix::fs::symlink;
        let parent = self.directory.parent().unwrap();
        let targets = tempfile::tempdir().unwrap();
        let checkpoint = fs::read(self.directory.join("state.json")).unwrap();
        let mut removed = vec![self.directory.clone()];
        let mut retained = Vec::new();
        let names = vec![
            std::ffi::OsString::from(format!("{id}-0002")),
            format!("{id}-0003").into(),
            format!("{id}-.leftover").into(),
        ];
        // macOS filesystems reject invalid UTF-8 filenames.
        #[cfg(target_os = "linux")]
        let names = {
            use std::os::unix::ffi::OsStringExt;
            let mut names = names;
            let mut leftover = format!("{id}-.leftover").into_bytes();
            leftover.push(0xff);
            names.push(std::ffi::OsString::from_vec(leftover));
            names
        };
        for name in names {
            let path = parent.join(name);
            fs::create_dir(&path).unwrap();
            fs::write(path.join("state.json"), &checkpoint).unwrap();
            removed.push(path);
        }
        for (suffix, bytes) in [
            ("0004", b"{malformed".as_slice()),
            ("0005", b"{}".as_slice()),
            ("0006", b"{\"id\":\"another-run\"}".as_slice()),
            (
                "0007",
                b"{\"id\":\"foreign\",\"id\":\"foreign\"}".as_slice(),
            ),
        ] {
            let path = parent.join(format!("{id}-{suffix}"));
            fs::create_dir(&path).unwrap();
            fs::write(path.join("state.json"), bytes).unwrap();
            retained.push(path);
        }
        fs::write(
            parent.join(format!("{id}-0007")).join("state.json"),
            format!(r#"{{"id":"foreign","id":"{id}"}}"#),
        )
        .unwrap();
        let missing = parent.join(format!("{id}-0008"));
        fs::create_dir(&missing).unwrap();
        retained.push(missing);
        let prefix = parent.join(format!("{id}-prefix-0001"));
        fs::create_dir(&prefix).unwrap();
        fs::write(prefix.join("state.json"), &checkpoint).unwrap();
        retained.push(prefix);
        let mut outside = Vec::new();
        for suffix in ["9998", "9999"] {
            let target = targets.path().join(suffix);
            fs::create_dir(&target).unwrap();
            fs::write(target.join("state.json"), &checkpoint).unwrap();
            let entry = parent.join(format!("{id}-{suffix}"));
            if suffix == "9999" {
                symlink(&target, &entry).unwrap();
            } else {
                fs::create_dir(&entry).unwrap();
                symlink(target.join("state.json"), entry.join("state.json")).unwrap();
            }
            retained.push(entry);
            outside.push(target);
        }
        PurgeFamilyEvidence {
            removed,
            retained,
            outside,
            _targets: targets,
        }
    }
}

impl PurgeFamilyEvidence {
    pub(in crate::executor) fn assert_confirmed_only_removed(&self) {
        for path in &self.removed {
            assert!(
                !path.exists(),
                "confirmed namespace survived: {}",
                path.display()
            );
        }
        for path in &self.retained {
            assert!(
                fs::symlink_metadata(path).is_ok(),
                "unsafe entry removed: {}",
                path.display()
            );
            assert!(!path.join("closed").exists());
        }
        for path in &self.outside {
            assert!(path.join("state.json").is_file());
            assert!(!path.join("closed").exists());
        }
    }
}

impl AttemptPin {
    pub(in crate::executor) fn accounting_writer(
        id: &str,
    ) -> (Arc<dyn StateStore + Send + Sync>, Self) {
        let store = super::fixture_disk_store(id).expect("select accounting attempt");
        let directory = store.root.path().to_path_buf();
        let record = strict_record(&directory);
        assert_eq!(record.get("id").and_then(Value::as_str), Some(id));
        (Arc::new(store), Self { directory })
    }

    pub(in crate::executor) fn overwrite_accounting_log(&self, bytes: &[u8]) {
        FileSystemStateStore::from_path(self.directory.clone()).overwrite_accounting_log(bytes);
    }

    pub(in crate::executor) fn remove_accounting_log(&self) {
        FileSystemStateStore::from_path(self.directory.clone()).remove_accounting_log();
    }

    pub(in crate::executor) fn accounting_checkpoint_bytes(&self) -> Vec<u8> {
        FileSystemStateStore::from_path(self.directory.clone()).accounting_checkpoint_bytes()
    }

    pub(in crate::executor) fn overwrite_accounting_checkpoint(&self, bytes: &[u8]) {
        FileSystemStateStore::from_path(self.directory.clone())
            .overwrite_accounting_checkpoint(bytes);
    }

    pub(in crate::executor) fn remove_accounting_checkpoint(&self) {
        FileSystemStateStore::from_path(self.directory.clone()).remove_accounting_checkpoint();
    }

    pub(in crate::executor) fn overwrite_accounting_rows(&self, bytes: &[u8]) {
        FileSystemStateStore::from_path(self.directory.clone()).overwrite_accounting_rows(bytes);
    }

    pub(in crate::executor) fn corrupt_accounting_checkpoint(&self) {
        FileSystemStateStore::from_path(self.directory.clone()).corrupt_accounting_checkpoint();
    }

    pub(in crate::executor) fn obstruct_accounting_checkpoint(&self) {
        FileSystemStateStore::from_path(self.directory.clone()).obstruct_accounting_checkpoint();
    }

    pub(in crate::executor) fn obstruct_accounting_log(&self) {
        FileSystemStateStore::from_path(self.directory.clone()).obstruct_accounting_log();
    }
}
