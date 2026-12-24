//! Physical pinned record interventions, byte evidence and terminal fixture hooks.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
};

use tokio::sync::Notify;

use serde_json::{Map, Value};

use super::{
    blob_names,
    contracts::{CheckpointObservation, StateError, StateStore, FINISHED_MARKER},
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

pub(in crate::executor::ownership) struct PinnedReader {
    store: FileSystemStateStore,
}

impl PinnedReader {
    pub(in crate::executor::ownership) fn observe_checkpoint(
        &self,
    ) -> Result<Box<dyn CheckpointObservation + '_>, StateError> {
        self.store.observe_checkpoint()
    }

    pub(in crate::executor::ownership) fn read_definition_archive(
        &self,
        revision: &str,
    ) -> Result<Vec<u8>, String> {
        super::read_definition_archive(&self.store, revision)
    }
}

impl AttemptPin {
    pub(in crate::executor::ownership) fn strict_checkpoint_object(&self) -> Map<String, Value> {
        strict_record(&self.directory)
    }

    pub(in crate::executor::ownership) fn write_checkpoint_object(
        &self,
        record: &Map<String, Value>,
    ) -> Result<(), StateError> {
        durable::write_state(&self.directory, record)
    }

    pub(in crate::executor::ownership) fn reader(&self) -> PinnedReader {
        PinnedReader {
            store: FileSystemStateStore::from_path(self.directory.clone()),
        }
    }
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

    pub(in crate::executor::ownership) fn register_terminal_patch_failure(
        &self,
        predicate: fn(&[u8]) -> Result<bool, serde_json::Error>,
    ) -> TerminalObservation {
        self.register_terminal(TerminalFault::Patch(predicate), false)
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

    pub(in crate::executor) fn assert_no_finished_marker(&self) {
        let store = FileSystemStateStore::from_path(self.directory.clone());
        assert!(!store
            .try_exists(FINISHED_MARKER)
            .expect("check finished marker existence"));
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
}

#[derive(Clone, Copy)]
enum TerminalFault {
    None,
    Patch(fn(&[u8]) -> Result<bool, serde_json::Error>),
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
    let TerminalFault::Patch(predicate) = state.fault else {
        return Ok(());
    };
    if predicate(bytes)? {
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
        if matches!(state.fault, TerminalFault::Marker) {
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

pub(in crate::executor::ownership) struct PurgeFamilyEvidence {
    checkpoint_copies: Vec<PathBuf>,
    damaged_foreign_missing: Vec<PathBuf>,
    prefix_decoy: PathBuf,
    links_and_targets: Vec<(PathBuf, PathBuf)>,
    _targets: tempfile::TempDir,
}

impl AttemptPin {
    pub(in crate::executor::ownership) fn mixed_purge_family(
        &self,
        id: &str,
        checkpoint_inputs: [&[u8]; 5],
    ) -> PurgeFamilyEvidence {
        use std::os::unix::fs::symlink;
        super::validate_namespace_key(id).expect("valid physical family key");
        let parent = self.directory.parent().unwrap();
        let targets = tempfile::tempdir().unwrap();
        let checkpoint = fs::read(self.directory.join("state.json")).unwrap();
        let mut checkpoint_copies = vec![self.directory.clone()];
        let mut damaged_foreign_missing = Vec::new();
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
            checkpoint_copies.push(path);
        }
        for (suffix, bytes) in ["0004", "0005", "0006", "0007"]
            .into_iter()
            .zip(checkpoint_inputs[..4].iter())
        {
            let path = parent.join(format!("{id}-{suffix}"));
            fs::create_dir(&path).unwrap();
            fs::write(path.join("state.json"), bytes).unwrap();
            damaged_foreign_missing.push(path);
        }
        fs::write(
            parent.join(format!("{id}-0007")).join("state.json"),
            checkpoint_inputs[4],
        )
        .unwrap();
        let missing = parent.join(format!("{id}-0008"));
        fs::create_dir(&missing).unwrap();
        damaged_foreign_missing.push(missing);
        let prefix = parent.join(format!("{id}-prefix-0001"));
        fs::create_dir(&prefix).unwrap();
        fs::write(prefix.join("state.json"), &checkpoint).unwrap();
        let mut links_and_targets = Vec::new();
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
            links_and_targets.push((entry, target));
        }
        PurgeFamilyEvidence {
            checkpoint_copies,
            damaged_foreign_missing,
            prefix_decoy: prefix,
            links_and_targets,
            _targets: targets,
        }
    }
}

impl PurgeFamilyEvidence {
    pub(in crate::executor::ownership) fn assert_checkpoint_copies_absent(&self) {
        for path in &self.checkpoint_copies {
            assert_eq!(
                fs::symlink_metadata(path).unwrap_err().kind(),
                std::io::ErrorKind::NotFound,
                "checkpoint copy remains: {}",
                path.display(),
            );
        }
    }

    pub(in crate::executor::ownership) fn assert_damaged_foreign_missing_entries_present(&self) {
        for path in &self.damaged_foreign_missing {
            Self::assert_present_without_closed_marker(path);
        }
    }

    pub(in crate::executor::ownership) fn assert_prefix_decoy_present(&self) {
        Self::assert_present_without_closed_marker(&self.prefix_decoy);
        assert!(self.prefix_decoy.join("state.json").is_file());
    }

    pub(in crate::executor::ownership) fn assert_links_and_targets_present(&self) {
        for (entry, target) in &self.links_and_targets {
            Self::assert_present_without_closed_marker(entry);
            Self::assert_present_without_closed_marker(target);
            assert!(target.join("state.json").is_file());
        }
    }

    fn assert_present_without_closed_marker(path: &Path) {
        assert!(
            fs::symlink_metadata(path).is_ok(),
            "missing entry: {}",
            path.display()
        );
        assert_eq!(
            fs::symlink_metadata(path.join("closed"))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound,
        );
    }
}

impl AttemptPin {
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

impl super::FamilyLocation {
    pub(in crate::executor::ownership) fn into_attempt_pin(self) -> AttemptPin {
        AttemptPin {
            directory: self.into_path(),
        }
    }

    pub(in crate::executor::ownership) fn into_accounting_writer(
        self,
    ) -> (Arc<dyn StateStore + Send + Sync>, AttemptPin) {
        let store = self.into_managed_store();
        let directory = store.root.path().to_path_buf();
        (Arc::new(store), AttemptPin { directory })
    }
}
