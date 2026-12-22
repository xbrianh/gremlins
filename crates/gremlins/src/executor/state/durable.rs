//! Filesystem discovery, locking, and atomic persistence primitives.
use super::contracts::StateError;
use crate::config;
use serde_json::{Map, Value};
use std::collections::HashMap;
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

/// The first attempt directory for `gremlin_id` under the state root.
pub(crate) fn attempt_dir_path(gremlin_id: &str, attempt: u32) -> PathBuf {
    config::state_root().join(format!("{gremlin_id}-{attempt:04}"))
}

/// Strip a trailing `-NNNN` attempt suffix from a state directory name.
///
/// Returns `None` when the name does not look like a padded attempt
/// directory. The suffix must be exactly 4 ASCII digits; the base may be
/// any non-empty string (including gremlin ids with no internal hyphen).
pub(super) fn strip_attempt_suffix(name: &str) -> Option<String> {
    let (base, suffix) = name.rsplit_once('-')?;
    if suffix.len() == 4 && suffix.bytes().all(|b| b.is_ascii_digit()) {
        Some(base.to_string())
    } else {
        None
    }
}

/// Resolve the latest attempt directory for `gremlin_id` as the
/// lexicographically largest valid `<gremlin_id>-NNNN` directory.
///
/// Scans the entire state root; only considers directories whose state.json
/// records the matching gremlin id.
pub(super) fn latest_attempt_dir(gremlin_id: &str) -> Result<PathBuf, StateError> {
    existing_attempt_dir(gremlin_id)?
        .ok_or_else(|| StateError::Other(format!("no state directory for {gremlin_id:?}")))
}

pub(super) fn recorded_attempt_id(directory: &Path) -> Option<String> {
    read_state_json(Some(&directory.join("state.json")))
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_string)
}

pub(super) fn existing_attempt_dir(gremlin_id: &str) -> Result<Option<PathBuf>, StateError> {
    let root = config::state_root();

    // Scan all `<gremlin_id>-NNNN` directories and pick the
    // lexicographically largest valid one. Only considers directories
    // whose state.json contains the matching recorded gremlin id.
    let prefix = format!("{gremlin_id}-");
    let mut best: Option<(String, PathBuf)> = None;

    if let Ok(entries) = std::fs::read_dir(&root) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if !name.starts_with(&prefix) {
                continue;
            }
            let suffix = &name[prefix.len()..];
            if suffix.len() != 4 || !suffix.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let state_json = path.join("state.json");
            if !state_json.is_file() {
                continue;
            }
            // Verify the gremlin id recorded inside matches so that a
            // stale or mis-planted directory is never selected, and so
            // that gremlin ids that themselves end in four digits are not
            // mistaken for attempt directories of a different gremlin.
            let recorded_id = recorded_attempt_id(&path);
            if recorded_id.as_deref() != Some(gremlin_id) {
                continue;
            }
            if best.as_ref().is_none_or(|(best_name, _)| name > *best_name) {
                best = Some((name, path));
            }
        }
    }

    Ok(best.map(|(_, path)| path))
}

struct AttemptCandidate {
    name: String,
    dir: PathBuf,
    snapshot: Map<String, Value>,
}

/// Select the latest attempt per identity before omitting closed or unreadable winners.
/// Capture presentation-only locations, including the caller-selected blob, from
/// that same directory without opening the blob. Marker absence is confirmed
/// only by a successful lookup; lookup errors do not imply absence.
pub(in crate::executor) fn discover_open_attempts(
    blob_name: &str,
) -> Vec<super::DiscoveredAttempt> {
    let root = config::state_root();
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut latest: HashMap<String, AttemptCandidate> = HashMap::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name.starts_with(".fork-to-stage-") {
            continue;
        }
        let state_json_path = path.join("state.json");
        if !state_json_path.is_file() {
            continue;
        }

        // Prefer the recorded gremlin id from state.json; otherwise use the
        // directory name with any attempt suffix stripped.
        let snapshot = read_state_json(Some(&state_json_path));
        let id = snapshot
            .get("id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| strip_attempt_suffix(&name))
            .unwrap_or_else(|| name.clone());

        if latest.get(&id).is_none_or(|best| name > best.name) {
            latest.insert(
                id,
                AttemptCandidate {
                    name,
                    dir: path,
                    snapshot,
                },
            );
        }
    }

    latest
        .into_iter()
        .filter_map(|(id, AttemptCandidate { dir, snapshot, .. })| {
            if dir.join("closed").exists() || snapshot.is_empty() {
                return None;
            }
            Some(super::DiscoveredAttempt {
                id,
                snapshot,
                display_artifact_dir: dir.join("artifacts"),
                display_blob: dir.join(blob_name),
                finished_marker_absent: super::finished_marker_absent(&dir),
                display_state_dir: dir,
            })
        })
        .collect()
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

pub fn read_state_json(sf: Option<&Path>) -> Map<String, Value> {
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

pub(crate) fn validate_resume_attempt(dir: &Path) -> Result<bool, String> {
    let Some(name) = dir.file_name().and_then(|name| name.to_str()) else {
        return Ok(true);
    };
    let Some(id) = strip_attempt_suffix(name) else {
        return Ok(true);
    };
    let state = read_state_json(Some(&dir.join("state.json")));
    // Arbitrary backend paths are not part of persisted attempt discovery.
    if state.get("id").and_then(Value::as_str) != Some(id.as_str()) {
        return Ok(true);
    }
    let root = match config::state_root().canonicalize() {
        Ok(root) => root,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error.to_string()),
    };
    let parent = dir
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if parent.canonicalize().map_err(|error| error.to_string())? != root {
        return Ok(true);
    }
    let selected = latest_attempt_dir(&id).map_err(|error| error.to_string())?;
    Ok(selected.file_name() == dir.file_name())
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

pub fn acquire_lock(sf: &Path) -> Result<File, StateError> {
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

/// Async counterpart of [`acquire_lock`]: runs the flock on a blocking thread
/// so the tokio runtime is never blocked on filesystem locks.
pub async fn acquire_lock_async(sf: &Path) -> Result<File, StateError> {
    let sf = sf.to_path_buf();
    tokio::task::spawn_blocking(move || acquire_lock(&sf))
        .await
        .map_err(|e| StateError::Io(std::io::Error::other(e.to_string())))?
}

pub fn read_json_map(sf: &Path) -> Result<Map<String, Value>, StateError> {
    Ok(serde_json::from_str(&std::fs::read_to_string(sf)?)?)
}

/// Storage-only arrangements for supervisor log-policy scenarios.
#[cfg(test)]
pub(in crate::executor) mod log_policy_fixture {
    use super::{attempt_dir_path, latest_attempt_dir, lock_path, write_state};
    use serde_json::{json, Map, Value};
    use std::{
        fs,
        path::{Path, PathBuf},
    };

    fn record(id: &str) -> (PathBuf, Map<String, Value>) {
        let dir = latest_attempt_dir(id).expect("existing log-policy attempt");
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

pub fn atomic_write_json(sf: &Path, data: &Map<String, Value>) -> Result<(), StateError> {
    let name = sf
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.json");
    let tmp = sf.with_file_name(format!("{name}.{}.{}.tmp", std::process::id(), rand_hex(8)));
    std::fs::write(&tmp, serde_json::to_string(data)?)?;
    std::fs::rename(&tmp, sf)?;
    Ok(())
}

/// Async counterpart of [`atomic_write_json`]: uses [`tokio::fs::write`] and
/// [`tokio::fs::rename`] so the write + rename never block the runtime.
pub async fn atomic_write_json_async(
    sf: &Path,
    data: &Map<String, Value>,
) -> Result<(), StateError> {
    let name = sf
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("state.json");
    let tmp = sf.with_file_name(format!("{name}.{}.{}.tmp", std::process::id(), rand_hex(8)));
    tokio::fs::write(&tmp, serde_json::to_string(data)?).await?;
    tokio::fs::rename(&tmp, sf).await?;
    Ok(())
}

/// Exclusive-lock, read, apply, atomically replace.
pub fn locked_update(
    sf: &Path,
    apply: impl FnOnce(&mut Map<String, Value>),
) -> Result<(), StateError> {
    let _lock = acquire_lock(sf)?;
    let mut data = read_json_map(sf)?;
    apply(&mut data);
    atomic_write_json(sf, &data)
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
