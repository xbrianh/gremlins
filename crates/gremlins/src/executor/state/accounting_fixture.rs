//! Physical interventions and byte evidence for exact accounting fixture roots.
use super::blob_names::replacement_blob_name;
use super::contracts::{ReservedBlob, StateError, StateStore, RUN_LOG_BLOB, TOKEN_USAGE_JSONL};
use super::filesystem::FileSystemStateStore;
use super::memory_store::MemoryStore;
use serde_json::{Map, Value};
use std::path::Path;
use std::sync::Arc;

pub(in crate::executor) fn open_disk(
    owner: &tempfile::TempDir,
) -> Arc<dyn StateStore + Send + Sync> {
    let root = owner.path();
    Arc::new(FileSystemStateStore::from_path(root.to_owned()))
}

pub(in crate::executor) fn create_ephemeral_log(
    id: &str,
) -> Result<Arc<dyn StateStore + Send + Sync>, StateError> {
    Ok(Arc::new(FileSystemStateStore::create(
        id,
        &Default::default(),
        true,
    )?))
}

pub(in crate::executor) fn read_summary_bytes(root: &Path) -> std::io::Result<Vec<u8>> {
    std::fs::read(root.join("state.json"))
}

pub(in crate::executor) fn overwrite_summary(
    owner: &tempfile::TempDir,
    bytes: &[u8],
) -> std::io::Result<()> {
    let root = owner.path();
    std::fs::write(root.join("state.json"), bytes)
}

pub(in crate::executor) struct AccountingControl {
    store: Arc<MemoryStore>,
}

impl AccountingControl {
    pub(in crate::executor) fn compete_on_next_replacement(&self, checkpoint: Map<String, Value>) {
        self.store.compete_on_next_replacement(checkpoint);
    }

    pub(in crate::executor) fn fail_after_next_replacement(&self) {
        self.store.fail_after_next_replacement();
    }

    pub(in crate::executor) fn replacement_attempts(&self) -> Option<usize> {
        self.store.replacement_attempts()
    }
}

pub(in crate::executor) fn accounting_memory(
) -> (Arc<dyn StateStore + Send + Sync>, AccountingControl) {
    let store = Arc::new(MemoryStore::default());
    (store.clone(), AccountingControl { store })
}

pub(in crate::executor) struct StreamControl {
    store: Arc<MemoryStore>,
}

impl StreamControl {
    pub(in crate::executor) fn fail_stream_write_after(&self, bytes: usize) {
        self.store.fail_stream_write_after(bytes);
    }

    pub(in crate::executor) fn resume_stream_writes(&self) {
        self.store.resume_stream_writes();
    }
}

pub(in crate::executor) fn stream_memory() -> (Arc<dyn StateStore + Send + Sync>, StreamControl) {
    let store = Arc::new(MemoryStore::default());
    (store.clone(), StreamControl { store })
}

pub(in crate::executor) fn log_bytes(store: &dyn StateStore) -> Result<Vec<u8>, StateError> {
    store.read_blob(RUN_LOG_BLOB)
}

pub(in crate::executor) fn rows_present(store: &dyn StateStore) -> Result<bool, StateError> {
    store.try_exists(TOKEN_USAGE_JSONL)
}

pub(in crate::executor) fn checkpoint_present(store: &dyn StateStore) -> Result<bool, StateError> {
    store.try_exists(replacement_blob_name(ReservedBlob::SLOT_0)?)
}

pub(in crate::executor) fn delete_rows(store: &dyn StateStore) -> Result<(), StateError> {
    store.delete_blob(TOKEN_USAGE_JSONL)
}

pub(in crate::executor) fn disk_log_bytes(root: &Path) -> std::io::Result<Vec<u8>> {
    std::fs::read(root.join(RUN_LOG_BLOB))
}

pub(in crate::executor) fn disk_checkpoint_bytes(root: &Path) -> std::io::Result<Vec<u8>> {
    std::fs::read(root.join(replacement_blob_name(ReservedBlob::SLOT_0).unwrap()))
}

pub(in crate::executor) fn disk_rows_bytes(root: &Path) -> std::io::Result<Vec<u8>> {
    std::fs::read(root.join(TOKEN_USAGE_JSONL))
}

pub(in crate::executor) fn overwrite_log(
    owner: &tempfile::TempDir,
    bytes: &[u8],
) -> std::io::Result<()> {
    let root = owner.path();
    std::fs::write(root.join(RUN_LOG_BLOB), bytes)
}

pub(in crate::executor) fn overwrite_checkpoint(
    owner: &tempfile::TempDir,
    bytes: &[u8],
) -> std::io::Result<()> {
    let root = owner.path();
    std::fs::write(
        root.join(replacement_blob_name(ReservedBlob::SLOT_0).unwrap()),
        bytes,
    )
}

pub(in crate::executor) fn remove_checkpoint(owner: &tempfile::TempDir) -> std::io::Result<()> {
    let root = owner.path();
    std::fs::remove_file(root.join(replacement_blob_name(ReservedBlob::SLOT_0).unwrap()))
}

pub(in crate::executor) fn remove_rows(owner: &tempfile::TempDir) -> std::io::Result<()> {
    let root = owner.path();
    std::fs::remove_file(root.join(TOKEN_USAGE_JSONL))
}

pub(in crate::executor) fn obstruct_rows(owner: &tempfile::TempDir) {
    let root = owner.path();
    let rows = root.join(TOKEN_USAGE_JSONL);
    if rows.exists() {
        std::fs::remove_file(&rows).unwrap();
    }
    std::fs::create_dir(rows).unwrap();
}

pub(in crate::executor) fn restore_rows(owner: &tempfile::TempDir) {
    let root = owner.path();
    std::fs::remove_dir(root.join(TOKEN_USAGE_JSONL)).unwrap();
}

pub(in crate::executor) fn assert_rows_obstructed(root: &Path) {
    assert!(root.join(TOKEN_USAGE_JSONL).is_dir());
}

pub(in crate::executor) fn assert_rows_absent_or_empty(root: &Path) {
    let rows = root.join(TOKEN_USAGE_JSONL);
    assert!(!rows.exists() || std::fs::read_to_string(rows).unwrap().is_empty());
}

pub(in crate::executor) fn log_exists(root: &Path) -> bool {
    root.join(RUN_LOG_BLOB).exists()
}

pub(in crate::executor) fn assert_log_display(root: &Path, actual: &Path) {
    assert_eq!(actual, root.join("log"));
}

pub(in crate::executor) fn append_synced_log(owner: &tempfile::TempDir, bytes: &[u8]) {
    let root = owner.path();
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join(RUN_LOG_BLOB))
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

pub(in crate::executor) fn append_existing_log(owner: &tempfile::TempDir, bytes: &[u8]) {
    let root = owner.path();
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(root.join(RUN_LOG_BLOB))
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::executor) struct ProjectionBytes(Vec<Vec<u8>>);

pub(in crate::executor) fn projection_bytes(root: &Path) -> ProjectionBytes {
    ProjectionBytes(vec![
        std::fs::read(root.join("state.json")).unwrap(),
        disk_checkpoint_bytes(root).unwrap(),
        disk_rows_bytes(root).unwrap(),
    ])
}

pub(in crate::executor) fn ledger_bytes(root: &Path) -> ProjectionBytes {
    let mut bytes = projection_bytes(root);
    bytes.0.push(disk_log_bytes(root).unwrap());
    bytes
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::executor) struct DirectoryBytes(Vec<(std::ffi::OsString, Vec<u8>)>);

pub(in crate::executor) fn directory_bytes(root: &Path) -> DirectoryBytes {
    let mut files = std::fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.file_name(), std::fs::read(entry.path()).unwrap())
        })
        .collect::<Vec<_>>();
    files.sort();
    DirectoryBytes(files)
}

pub(in crate::executor) fn seed_orphans(owner: &tempfile::TempDir, contents: &[u8]) {
    let root = owner.path();
    for stem in ["state", "usage_checkpoint", "token_usage"] {
        std::fs::write(
            root.join(format!("{stem}.0123456789abcdef01234567.tmp")),
            contents,
        )
        .unwrap();
    }
}

pub(in crate::executor) fn assert_orphans_absent(root: &Path) {
    for stem in ["state", "usage_checkpoint", "token_usage"] {
        let path = root.join(format!("{stem}.0123456789abcdef01234567.tmp"));
        assert!(!path.exists(), "orphan not cleaned: {path:?}");
    }
}

pub(in crate::executor) fn assert_no_temps(root: &Path) {
    for entry in std::fs::read_dir(root).unwrap() {
        let name = entry.unwrap().file_name();
        assert!(
            !name.to_string_lossy().contains(".tmp"),
            "temporary publication file leaked: {name:?}"
        );
    }
}

pub(in crate::executor) fn obstruct_bail_checkpoint() {
    let root = crate::config::state_root().join("gr-test-0001");
    let checkpoint = root.join(replacement_blob_name(ReservedBlob::SLOT_0).unwrap());
    if checkpoint.exists() {
        std::fs::remove_file(&checkpoint).unwrap();
    }
    std::fs::create_dir(checkpoint).unwrap();
}

pub(in crate::executor) fn bail_rows_bytes() -> std::io::Result<Vec<u8>> {
    disk_rows_bytes(&crate::config::state_root().join("gr-test-0001"))
}

pub(in crate::executor) fn prepare_recovery(owner: &tempfile::TempDir, checkpoint: &[u8]) {
    overwrite_summary(owner, checkpoint).unwrap();
    seed_orphans(owner, b"interrupted");
    std::fs::write(owner.path().join("state.manual.tmp"), b"keep").unwrap();
}

pub(in crate::executor) fn assert_recovery_files(owner: &tempfile::TempDir) {
    assert_orphans_absent(owner.path());
    assert_eq!(
        std::fs::read(owner.path().join("state.manual.tmp")).unwrap(),
        b"keep"
    );
    assert_eq!(std::fs::read_dir(owner.path()).unwrap().count(), 5);
}
