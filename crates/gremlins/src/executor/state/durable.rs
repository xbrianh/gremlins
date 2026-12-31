//! Filesystem discovery, locking, and atomic persistence primitives.
use super::contracts::StateError;
#[cfg(any(test, feature = "store-test-support"))]
use crate::config;
#[cfg(any(test, feature = "store-test-support"))]
use serde_json::{Map, Value};
use std::fs::File;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

/// Flush `file` to stable storage. Unit tests skip the flush: they never
/// survive a power loss, and a full drive flush per state write dominates
/// their run time.
pub(crate) fn sync(file: &File) -> std::io::Result<()> {
    if cfg!(test) {
        return Ok(());
    }
    file.sync_all()
}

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

#[cfg(test)]
static REPLACE_FAULTS: std::sync::Mutex<Vec<(PathBuf, ReplaceFault)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(super) async fn with_replace_fault<T>(
    root: &Path,
    point: ReplaceFault,
    operation: impl std::future::Future<Output = T>,
) -> T {
    struct Restore(PathBuf, ReplaceFault);
    impl Drop for Restore {
        fn drop(&mut self) {
            REPLACE_FAULTS
                .lock()
                .unwrap()
                .retain(|(root, point)| root != &self.0 || point != &self.1);
        }
    }
    REPLACE_FAULTS
        .lock()
        .unwrap()
        .push((root.to_owned(), point));
    let _restore = Restore(root.to_owned(), point);
    operation.await
}

#[cfg(test)]
fn fault_armed(path: &Path, point: ReplaceFault) -> bool {
    REPLACE_FAULTS
        .lock()
        .unwrap()
        .iter()
        .any(|(root, fault)| path.parent() == Some(root.as_path()) && *fault == point)
}

#[cfg(test)]
fn replace_fault(path: &Path, point: ReplaceFault) -> Result<(), StateError> {
    if fault_armed(path, point) {
        return Err(StateError::Io(std::io::Error::other(format!(
            "injected durable replacement failure: {point:?}"
        ))));
    }
    Ok(())
}

pub(super) fn sync_blob_directory(root: &Path, relative: &Path) -> std::io::Result<()> {
    sync(&File::open(root.join(relative))?)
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
    if fault_armed(path, ReplaceFault::DuringAppend) {
        file.write_all(&append.suffix()[..append.suffix().len().div_ceil(2)])?;
        replace_fault(path, ReplaceFault::DuringAppend)?;
    }
    file.write_all(append.suffix())?;
    sync(&file)?;
    sync(&File::open(path.parent().unwrap())?)?;
    #[cfg(test)]
    replace_fault(path, ReplaceFault::AfterAppendDirectorySync)?;
    Ok(())
}

pub(super) fn durable_replace(path: &Path, bytes: &[u8]) -> Result<(), StateError> {
    durable_replace_phased(path, bytes).map_err(ReplaceError::into_state_error)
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

pub(super) fn replacement_temp_prefix(path: &Path) -> Result<String, StateError> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| StateError::Other("replacement blob has no filename".into()))?;
    Ok(format!(".blob_..replace.{name}."))
}

fn durable_replace_with_mode(path: &Path, bytes: &[u8], mode: u32) -> Result<(), ReplaceError> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let (_cleanup, _file) = (|| -> Result<_, StateError> {
        #[cfg(test)]
        replacement_probe(path, ReplaceFault::Start)?;
        let tmp = path.with_file_name(format!(
            "{}{}.tmp",
            replacement_temp_prefix(path)?,
            &uuid::Uuid::new_v4().simple().to_string()[..24]
        ));
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(mode)
            .open(&tmp)?;
        let cleanup = RemoveOnDrop(tmp.clone());
        file.write_all(bytes)?;
        sync(&file)?;
        #[cfg(test)]
        {
            replacement_probe(path, ReplaceFault::BeforeRename)?;
            replace_fault(path, ReplaceFault::BeforeRename)?;
        }
        std::fs::rename(&tmp, path)?;
        Ok((cleanup, file))
    })()
    .map_err(ReplaceError::BeforeRename)?;
    (|| -> Result<(), StateError> {
        #[cfg(test)]
        {
            replacement_probe(path, ReplaceFault::BeforeDirectorySync)?;
            replace_fault(path, ReplaceFault::BeforeDirectorySync)?;
        }
        sync(&File::open(path.parent().unwrap())?)?;
        #[cfg(test)]
        replacement_probe(path, ReplaceFault::AfterDirectorySync)?;
        Ok(())
    })()
    .map_err(ReplaceError::AfterRename)
}

/// The supplied attempt directory for `gremlin_id` under the state root.
#[cfg(any(test, feature = "store-test-support"))]
pub(super) fn attempt_dir_path(gremlin_id: &str, attempt: u32) -> PathBuf {
    config::state_root().join(attempt_dir_name(gremlin_id, attempt))
}

#[cfg(any(test, feature = "store-test-support"))]
pub(super) fn attempt_dir_name(gremlin_id: &str, attempt: u32) -> String {
    format!("{gremlin_id}-{attempt:04}")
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
pub(crate) fn write_first_entry_finished_marker(id: &str, name: &str) {
    super::marker_fixture::write_finished_marker(&attempt_dir_path(id, 1), name).unwrap();
}

#[cfg(test)]
pub(in crate::executor) fn seed_listing_extra_attempt(raw: &Map<String, Value>) {
    let path = attempt_dir_path("gr-list", 3);
    std::fs::create_dir_all(&path).unwrap();
    write_state(&path, raw).unwrap();
}

#[cfg(any(test, feature = "store-test-support"))]
pub(super) fn write_state(state_dir: &Path, data: &Map<String, Value>) -> Result<(), StateError> {
    let sf = state_dir.join("state.json");
    let _lock = acquire_lock(&sf)?;
    let tmp = state_dir.join(format!(
        "state.json.{}.{}.tmp",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::write(&tmp, serde_json::to_string(data)?)?;
    std::fs::rename(&tmp, &sf)?;
    Ok(())
}

pub(super) fn lock_path(sf: &Path) -> PathBuf {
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
