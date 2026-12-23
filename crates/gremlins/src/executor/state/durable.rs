//! Filesystem discovery, locking, and atomic persistence primitives.
use super::contracts::{storage_work_scope, submit_blocking, StateError};
use crate::config;
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::fs::File;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

pub(super) struct RemoveOnDrop(pub(super) PathBuf);
impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReplaceFault {
    Start,
    AfterDirectorySync,
    DuringAppend,
    AfterAppendDirectorySync,
    BeforeRename,
    BeforeDirectorySync,
}

#[cfg(test)]
thread_local! {
    static REPLACE_FAULT: std::cell::Cell<Option<ReplaceFault>> = const { std::cell::Cell::new(None) };
    static REPLACE_PROBE: std::cell::RefCell<Option<ReplaceProbe>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
type ReplaceProbe = Box<dyn FnMut(&Path, ReplaceFault) -> Result<(), StateError>>;

#[cfg(test)]
pub(super) fn with_replace_probe<T>(probe: ReplaceProbe, operation: impl FnOnce() -> T) -> T {
    struct Restore(Option<ReplaceProbe>);
    impl Drop for Restore {
        fn drop(&mut self) {
            REPLACE_PROBE.with(|probe| *probe.borrow_mut() = self.0.take());
        }
    }
    let _restore = Restore(REPLACE_PROBE.with(|slot| slot.replace(Some(probe))));
    operation()
}

#[cfg(test)]
fn replacement_probe(path: &Path, point: ReplaceFault) -> Result<(), StateError> {
    REPLACE_PROBE.with(|probe| match probe.borrow_mut().as_mut() {
        Some(probe) => probe(path, point),
        None => Ok(()),
    })
}

/// Scope injection to this thread and restore even when the operation unwinds.
#[cfg(test)]
pub(super) fn with_replace_fault<T>(point: ReplaceFault, operation: impl FnOnce() -> T) -> T {
    struct Restore(Option<ReplaceFault>);
    impl Drop for Restore {
        fn drop(&mut self) {
            REPLACE_FAULT.with(|fault| fault.set(self.0));
        }
    }
    let _restore = Restore(REPLACE_FAULT.with(|fault| fault.replace(Some(point))));
    operation()
}

#[cfg(test)]
fn replace_fault(point: ReplaceFault) -> Result<(), StateError> {
    if REPLACE_FAULT.with(|fault| fault.get() == Some(point)) {
        return Err(StateError::Io(std::io::Error::other(format!(
            "injected durable replacement failure: {point:?}"
        ))));
    }
    Ok(())
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BlobOperation {
    Prepare,
    Publish,
    Delete,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BlobFault {
    BeforeLink,
    BeforeDirectorySync(BlobOperation, &'static str),
}

#[cfg(test)]
thread_local! {
    static BLOB_FAULT: std::cell::Cell<Option<BlobFault>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) fn with_blob_fault<T>(point: BlobFault, operation: impl FnOnce() -> T) -> T {
    struct Restore(Option<BlobFault>);
    impl Drop for Restore {
        fn drop(&mut self) {
            BLOB_FAULT.with(|fault| fault.set(self.0));
        }
    }
    let _restore = Restore(BLOB_FAULT.with(|fault| fault.replace(Some(point))));
    operation()
}

#[cfg(test)]
pub(super) fn blob_fault(point: BlobFault) -> std::io::Result<()> {
    if BLOB_FAULT.with(|fault| fault.get() == Some(point)) {
        return Err(std::io::Error::other(format!(
            "injected blob durability failure: {point:?}"
        )));
    }
    Ok(())
}

pub(super) fn sync_blob_directory(
    root: &Path,
    relative: &Path,
    #[cfg(test)] operation: BlobOperation,
) -> std::io::Result<()> {
    let directory = File::open(root.join(relative))?;
    sync_open_blob_directory(
        &directory,
        relative,
        #[cfg(test)]
        operation,
    )
}

pub(super) fn sync_open_blob_directory(
    directory: &File,
    relative: &Path,
    #[cfg(test)] operation: BlobOperation,
) -> std::io::Result<()> {
    #[cfg(not(test))]
    let _ = relative;
    #[cfg(test)]
    BLOB_FAULT.with(|fault| {
        if let Some(BlobFault::BeforeDirectorySync(expected, path)) = fault.get() {
            if expected == operation && Path::new(path) == relative {
                return blob_fault(BlobFault::BeforeDirectorySync(expected, path));
            }
        }
        Ok(())
    })?;
    crate::core::durable::sync(directory)
}

/// Caller holds the checkpoint writer lock. This never publishes a boundary.
pub(super) fn durable_append(
    path: &Path,
    append: &super::contracts::CheckpointAppend,
) -> Result<(), StateError> {
    use std::io::{Seek, SeekFrom, Write};
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    append.checked_end()?;
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_file() || metadata.nlink() != 1 => {
            return Err(StateError::Other(
                "unsafe reserved stream backing file".into(),
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut file = std::fs::OpenOptions::new()
        .custom_flags(libc::O_NOFOLLOW)
        .create(append.committed_bytes() == 0)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(StateError::Other(
            "unsafe reserved stream backing file".into(),
        ));
    }
    if metadata.len() < append.committed_bytes() {
        return Err(StateError::Other("truncated reserved stream".into()));
    }
    file.set_len(append.committed_bytes())?;
    file.seek(SeekFrom::Start(append.committed_bytes()))?;
    #[cfg(test)]
    if REPLACE_FAULT.with(|fault| fault.get() == Some(ReplaceFault::DuringAppend)) {
        file.write_all(&append.suffix()[..append.suffix().len().div_ceil(2)])?;
        replace_fault(ReplaceFault::DuringAppend)?;
    }
    file.write_all(append.suffix())?;
    crate::core::durable::sync(&file)?;
    crate::core::durable::sync(&File::open(path.parent().unwrap())?)?;
    #[cfg(test)]
    replace_fault(ReplaceFault::AfterAppendDirectorySync)?;
    Ok(())
}

pub(super) fn stage(dir: &Path, bytes: &[u8]) -> Result<tempfile::NamedTempFile, String> {
    use std::io::Write;
    let mut file = tempfile::NamedTempFile::new_in(dir).map_err(|e| e.to_string())?;
    file.write_all(bytes).map_err(|e| e.to_string())?;
    crate::core::durable::sync(file.as_file()).map_err(|e| e.to_string())?;
    Ok(file)
}

pub(super) fn sync_dir(dir: &Path) -> Result<(), String> {
    File::open(dir)
        .and_then(|file| crate::core::durable::sync(&file))
        .map_err(|e| e.to_string())
}

pub(super) fn durable_replace(path: &Path, bytes: &[u8]) -> Result<(), StateError> {
    durable_replace_phased(path, bytes).map_err(ReplaceError::into_state_error)
}

pub(super) fn durable_replace_private(path: &Path, bytes: &[u8]) -> Result<(), StateError> {
    durable_replace_with_mode(path, bytes, 0o600).map_err(ReplaceError::into_state_error)
}

#[derive(Debug)]
pub(super) enum ReplaceError {
    BeforeRename(StateError),
    AfterRename(StateError),
}

impl ReplaceError {
    fn into_state_error(self) -> StateError {
        match self {
            Self::BeforeRename(error) | Self::AfterRename(error) => error,
        }
    }
}

pub(super) fn durable_replace_phased(path: &Path, bytes: &[u8]) -> Result<(), ReplaceError> {
    durable_replace_with_mode(path, bytes, 0o666)
}

fn durable_replace_with_mode(path: &Path, bytes: &[u8], mode: u32) -> Result<(), ReplaceError> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let (_cleanup, _file) = (|| -> Result<_, StateError> {
        #[cfg(test)]
        replacement_probe(path, ReplaceFault::Start)?;
        let tmp = path.with_extension(format!("{}.tmp", rand_hex(12)));
        let cleanup = RemoveOnDrop(tmp.clone());
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(mode)
            .open(&tmp)?;
        file.write_all(bytes)?;
        crate::core::durable::sync(&file)?;
        #[cfg(test)]
        {
            replacement_probe(path, ReplaceFault::BeforeRename)?;
            replace_fault(ReplaceFault::BeforeRename)?;
        }
        std::fs::rename(&tmp, path)?;
        Ok((cleanup, file))
    })()
    .map_err(ReplaceError::BeforeRename)?;
    (|| -> Result<(), StateError> {
        #[cfg(test)]
        {
            replacement_probe(path, ReplaceFault::BeforeDirectorySync)?;
            replace_fault(ReplaceFault::BeforeDirectorySync)?;
        }
        crate::core::durable::sync(&File::open(path.parent().unwrap())?)?;
        #[cfg(test)]
        replacement_probe(path, ReplaceFault::AfterDirectorySync)?;
        Ok(())
    })()
    .map_err(ReplaceError::AfterRename)
}

/// The supplied attempt directory for `gremlin_id` under the state root.
pub(super) fn attempt_dir_path(gremlin_id: &str, attempt: u32) -> PathBuf {
    config::state_root().join(format!("{gremlin_id}-{attempt:04}"))
}

/// Exclusively create the first entry of a validated persisted family.
pub(in crate::executor) fn create_first_entry(key: &str) -> std::io::Result<()> {
    super::filesystem::validate_gremlin_id_format(key).map_err(|error| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, error.to_string())
    })?;
    std::fs::create_dir(attempt_dir_path(key, 1))
}

/// Observe occupied families without requiring a checkpoint or opening a backing.
pub(in crate::executor) fn occupied_families(prefix: &str) -> std::io::Result<HashSet<String>> {
    occupied_families_at(&config::state_root(), prefix)
}

fn occupied_families_at(root: &Path, prefix: &str) -> std::io::Result<HashSet<String>> {
    let mut families = HashSet::new();
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(families),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let Some(name) = entry.file_name().into_string().ok() else {
            continue;
        };
        let Some(base) = strip_attempt_suffix(&name) else {
            continue;
        };
        if !base.starts_with(prefix) {
            continue;
        }
        if std::fs::metadata(entry.path())?.is_dir() {
            families.insert(base);
        }
    }
    Ok(families)
}

#[cfg(test)]
pub(in crate::executor) struct EmptyAttemptEvidence(PathBuf);

#[cfg(test)]
impl EmptyAttemptEvidence {
    pub(in crate::executor) fn assert_empty(&self) {
        assert_eq!(std::fs::read_dir(&self.0).unwrap().count(), 0);
    }
}

#[cfg(test)]
pub(in crate::executor) fn seed_empty_attempt(id: &str, number: u32) -> EmptyAttemptEvidence {
    let directory = attempt_dir_path(id, number);
    std::fs::create_dir_all(&directory).unwrap();
    EmptyAttemptEvidence(directory)
}

#[cfg(test)]
pub(in crate::executor) fn seed_checkpoint_attempt(
    id: &str,
    number: u32,
    bytes: &[u8],
) -> EmptyAttemptEvidence {
    let evidence = seed_empty_attempt(id, number);
    std::fs::write(evidence.0.join("state.json"), bytes).unwrap();
    evidence
}

#[cfg(feature = "store-test-support")]
pub(crate) fn write_first_entry_record(id: &str, record: &Map<String, Value>) {
    let directory = attempt_dir_path(id, 1);
    std::fs::create_dir_all(&directory).unwrap();
    write_state(&directory, record).expect("write complete fixture record");
}

#[cfg(feature = "store-test-support")]
pub(crate) fn write_first_entry_finished_marker(id: &str) {
    super::marker_fixture::write_finished_marker(&attempt_dir_path(id, 1)).unwrap();
}

/// Strip a trailing `-NNNN` attempt suffix from a state directory name.
///
/// Returns `None` when the name does not look like a padded attempt
/// directory. The suffix must be exactly 4 ASCII digits; the base may be
/// any string, including an empty base.
pub(super) fn strip_attempt_suffix(name: &str) -> Option<String> {
    let (base, suffix) = name.rsplit_once('-')?;
    if suffix.len() == 4 && suffix.bytes().all(|b| b.is_ascii_digit()) {
        Some(base.to_string())
    } else {
        None
    }
}

fn physical_entries(
    root: &Path,
    admit: impl Fn(&str) -> bool + 'static,
) -> Box<dyn Iterator<Item = (String, PathBuf)>> {
    let Ok(entries) = std::fs::read_dir(root) else {
        return Box::new(std::iter::empty());
    };
    Box::new(entries.flatten().filter_map(move |entry| {
        let name = entry.file_name().into_string().ok()?;
        if !admit(&name) {
            return None;
        }
        let path = entry.path();
        (path.is_dir() && path.join("state.json").is_file()).then_some((name, path))
    }))
}

pub(super) fn parent_is_state_root(dir: &Path) -> Result<bool, String> {
    let root = match config::state_root().canonicalize() {
        Ok(root) => root,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.to_string()),
    };
    let parent = dir
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    Ok(parent.canonicalize().map_err(|error| error.to_string())? == root)
}

pub(super) fn physical_family(id: &str) -> Box<dyn Iterator<Item = (String, PathBuf)>> {
    physical_family_at(&config::state_root(), id)
}

pub(super) fn physical_family_at(
    root: &Path,
    id: &str,
) -> Box<dyn Iterator<Item = (String, PathBuf)>> {
    let prefix = format!("{id}-");
    physical_entries(root, move |name| {
        name.strip_prefix(&prefix)
            .is_some_and(|suffix| suffix.len() == 4 && suffix.bytes().all(|b| b.is_ascii_digit()))
    })
}

pub(super) fn physical_catalogue(
) -> impl Iterator<Item = (String, Option<String>, Map<String, Value>, PathBuf)> {
    physical_entries(&config::state_root(), |name| {
        !name.starts_with(".fork-to-stage-")
    })
    .map(|(key, path)| {
        let base = strip_attempt_suffix(&key);
        let raw = read_state_json(Some(&path.join("state.json")));
        (key, base, raw, path)
    })
}

#[cfg(test)]
pub(in crate::executor) fn seed_listing_extra_attempt(raw: &Map<String, Value>) {
    let path = attempt_dir_path("gr-list", 3);
    std::fs::create_dir_all(&path).unwrap();
    write_state(&path, raw).unwrap();
}

/// Read a direct child of a prepared destination while its writer lock is held.
/// A failed read is absence only when the entry itself is confirmed missing.
pub(super) fn read_optional_bytes(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            match std::fs::symlink_metadata(path) {
                Err(missing) if missing.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error),
                Ok(_) => Err(error),
            }
        }
        Err(error) => Err(error),
    }
}

pub(super) fn read_state_json(sf: Option<&Path>) -> Map<String, Value> {
    let Some(p) = sf else {
        return Map::new();
    };
    std::fs::read_to_string(p)
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .unwrap_or_default()
}

#[cfg(any(test, feature = "store-test-support"))]
pub(crate) fn write_state(state_dir: &Path, data: &Map<String, Value>) -> Result<(), StateError> {
    let sf = state_dir.join("state.json");
    let _lock = acquire_lock(&sf)?;
    let tmp = state_dir.join(format!(
        "state.json.{}.{}.tmp",
        std::process::id(),
        rand_hex(4)
    ));
    std::fs::write(&tmp, serde_json::to_string(data)?)?;
    std::fs::rename(&tmp, &sf)?;
    Ok(())
}

#[cfg(test)]
pub(in crate::executor) fn obstruct_boundary_checkpoint(directory: &Path, initial: &str) {
    let checkpoint = directory.join("state.json");
    std::fs::write(&checkpoint, initial).unwrap();
    std::fs::create_dir(lock_path(&checkpoint)).unwrap();
    assert!(acquire_lock(&checkpoint).is_err());
}

#[cfg(test)]
pub(in crate::executor) fn boundary_checkpoint_text(directory: &Path) -> String {
    std::fs::read_to_string(directory.join("state.json")).unwrap()
}

#[cfg(test)]
pub(in crate::executor) fn prepare_accounting_checkpoint_lock(directory: &Path) {
    drop(acquire_lock(&directory.join("state.json")).unwrap());
}

fn lock_path(sf: &Path) -> PathBuf {
    let name = sf
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.json");
    sf.with_file_name(format!("{name}.lock"))
}

#[cfg(test)]
static LOCK_ATTEMPTS: std::sync::Mutex<Vec<(PathBuf, tokio::sync::oneshot::Sender<()>)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(super) fn signal_lock_attempt(path: &Path) -> tokio::sync::oneshot::Receiver<()> {
    let (signal, observed) = tokio::sync::oneshot::channel();
    LOCK_ATTEMPTS
        .lock()
        .unwrap()
        .push((path.to_owned(), signal));
    observed
}

#[cfg(test)]
fn notify_lock_attempt(path: &Path) {
    let signal = {
        let mut attempts = LOCK_ATTEMPTS.lock().unwrap();
        attempts
            .iter()
            .position(|(expected, _)| expected == path)
            .map(|index| attempts.swap_remove(index).1)
    };
    if let Some(signal) = signal {
        let _ = signal.send(());
    }
}

pub(super) fn acquire_lock(sf: &Path) -> Result<File, StateError> {
    let f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(lock_path(sf))?;
    #[cfg(test)]
    notify_lock_attempt(sf);
    let rc = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) };
    if rc != 0 {
        return Err(StateError::Io(std::io::Error::last_os_error()));
    }
    Ok(f)
}

/// Capture the caller's lifetimes before queueing flock, including the backing
/// owner. An abandoned completion closes its file before releasing those owners.
pub(super) async fn acquire_lock_async(
    sf: &Path,
    owner: std::sync::Arc<dyn Send + Sync>,
) -> Result<File, StateError> {
    let sf = sf.to_path_buf();
    storage_work_scope(owner, submit_blocking(move || acquire_lock(&sf)))
        .await
        .map_err(|e| StateError::Io(std::io::Error::other(e.to_string())))?
}

pub(super) fn read_json_map(sf: &Path) -> Result<Map<String, Value>, StateError> {
    Ok(serde_json::from_str(&std::fs::read_to_string(sf)?)?)
}

/// Storage-only arrangements for supervisor log-policy scenarios.
#[cfg(test)]
pub(in crate::executor) mod log_policy_fixture {
    use super::{attempt_dir_path, lock_path, write_state};
    use serde_json::{json, Map, Value};
    use std::{
        fs,
        path::{Path, PathBuf},
    };

    fn record(id: &str) -> (PathBuf, Map<String, Value>) {
        let dir = super::super::fixture_family_location(id).into_path();
        let bytes = fs::read(dir.join("state.json")).expect("read log-policy record");
        let data: Map<String, Value> =
            serde_json::from_slice(&bytes).expect("decode log-policy record");
        assert_eq!(data.get("id"), Some(&json!(id)));
        (dir, data)
    }

    pub(in crate::executor) fn assert_saved_log_level(id: &str, expected: Option<&str>) {
        let (_, data) = record(id);
        assert_eq!(
            data.get("log_level"),
            expected.map(|level| json!(level)).as_ref()
        );
    }

    pub(in crate::executor) fn seed_stopped_process(id: &str, pid: u32, started_at: &str) {
        let (dir, mut data) = record(id);
        assert_eq!(data.get("status"), Some(&json!("stopped")));
        data.insert("pid".into(), json!(pid));
        data.insert("started_at".into(), json!(started_at));
        data.insert("pid_recorded_at".into(), json!(started_at));
        write_state(&dir, &data).expect("seed stopped process");
    }

    pub(in crate::executor) fn move_stopped_attempt_to_child(id: &str, child: &str) {
        let (original, mut data) = record(id);
        assert_eq!(data.get("status"), Some(&json!("stopped")));
        let dir = attempt_dir_path(child, 1);
        fs::rename(original, &dir).expect("move complete stopped attempt");
        data.insert("id".into(), json!(child));
        data.insert("status".into(), json!("stopped"));
        write_state(&dir, &data).expect("record child identity");
    }

    pub(in crate::executor) struct LevelWriteFault {
        lock: PathBuf,
    }

    impl Drop for LevelWriteFault {
        fn drop(&mut self) {
            // Leave lock creation to the normal writer, including during unwind.
            if let Err(error) = fs::remove_dir(&self.lock) {
                if !std::thread::panicking() {
                    panic!("remove state lock obstruction: {error}");
                }
            }
        }
    }

    fn obstruct_state_lock(dir: &Path) -> PathBuf {
        let lock = lock_path(&dir.join("state.json"));
        fs::remove_file(&lock).expect("remove existing state lock");
        fs::create_dir(&lock).expect("obstruct state lock creation");
        lock
    }

    pub(in crate::executor) fn block_level_write(id: &str) -> LevelWriteFault {
        let (dir, _) = record(id);
        let lock = obstruct_state_lock(&dir);
        LevelWriteFault { lock }
    }

    pub(in crate::executor) struct FailedLaunchObservation {
        dir: PathBuf,
    }

    impl FailedLaunchObservation {
        pub(in crate::executor) fn assert_removed(self) {
            let error = fs::symlink_metadata(&self.dir)
                .expect_err("failed launch must remove the exact attempt directory");
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        }
    }

    pub(in crate::executor) fn block_launch_options_write(id: &str) -> FailedLaunchObservation {
        let (dir, _) = record(id);
        obstruct_state_lock(&dir);
        FailedLaunchObservation { dir }
    }
}

#[cfg(test)]
thread_local! {
    static RESUME_WRITE_FAILURE: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_resume_write_failure(point: Option<&'static str>) {
    RESUME_WRITE_FAILURE.with(|failure| failure.set(point));
}

pub(crate) fn resume_write_failure(point: &str) -> std::io::Result<()> {
    #[cfg(test)]
    if RESUME_WRITE_FAILURE.with(|failure| failure.get() == Some(point)) {
        return Err(std::io::Error::other(format!(
            "injected resume {point} write failure"
        )));
    }
    let _ = point;
    Ok(())
}

pub(super) fn atomic_write_bytes(sf: &Path, bytes: &[u8]) -> Result<(), StateError> {
    let name = sf
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.json");
    let tmp = sf.with_file_name(format!("{name}.{}.{}.tmp", std::process::id(), rand_hex(8)));
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, sf)?;
    Ok(())
}

/// Recursively copy `src` into `dst`, creating directories as needed.
/// Symlinks are recreated as symlinks (not followed).
pub(super) fn copy_dir_sync(src: &Path, dst: &Path) -> Result<(), std::io::Error> {
    if !src.is_dir() {
        return Ok(());
    }
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        let ft = entry.file_type()?;
        if ft.is_symlink() {
            // Recreate the symlink pointing to the same target.
            let link_dest = std::fs::read_link(entry.path())?;
            std::os::unix::fs::symlink(&link_dest, &target)?;
        } else if ft.is_dir() {
            copy_dir_sync(&entry.path(), &target)?;
        } else if ft.is_file() {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}

pub(super) fn rand_hex(n_bytes: usize) -> String {
    let mut buf = vec![0u8; n_bytes];
    let filled = File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut buf))
        .is_ok();
    if !filled {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        for (i, b) in buf.iter_mut().enumerate() {
            *b = (seed >> ((i % 16) * 8)) as u8;
        }
    }
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod chat_id_scan_tests {
    use super::*;

    #[test]
    fn scan_collects_only_chat_attempt_directories() {
        let root = tempfile::tempdir().unwrap();
        for name in ["chat-0001-0001", "chat-0001-0002", "chat-000a-9999"] {
            std::fs::create_dir(root.path().join(name)).unwrap();
        }
        for name in ["other-0001", "chat-0002-001", "chat-0003-abcd"] {
            std::fs::create_dir(root.path().join(name)).unwrap();
        }
        std::fs::write(root.path().join("chat-0004-0001"), b"").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink("chat-0001-0001", root.path().join("chat-000b-0001")).unwrap();
        assert_eq!(
            occupied_families_at(root.path(), "chat-").unwrap(),
            HashSet::from([
                "chat-0001".to_string(),
                "chat-000a".to_string(),
                #[cfg(unix)]
                "chat-000b".to_string(),
            ])
        );
    }

    #[test]
    fn missing_root_is_empty_but_other_root_errors_propagate() {
        let root = tempfile::tempdir().unwrap();
        assert!(occupied_families_at(&root.path().join("missing"), "chat-")
            .unwrap()
            .is_empty());
        let file = root.path().join("file");
        std::fs::write(&file, b"").unwrap();
        assert!(occupied_families_at(&file, "chat-").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn entry_metadata_errors_propagate() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        symlink("missing", root.path().join("other-0001-0001")).unwrap();
        assert!(occupied_families_at(root.path(), "chat-")
            .unwrap()
            .is_empty());
        std::fs::create_dir(root.path().join("chat-0001-0002")).unwrap();
        let link = root.path().join("chat-0001-0001");
        symlink("missing", &link).unwrap();
        assert!(occupied_families_at(root.path(), "chat-").is_err());
        std::fs::remove_file(&link).unwrap();
        symlink("chat-0001-0001", &link).unwrap();
        assert!(occupied_families_at(root.path(), "chat-").is_err());
    }
}
