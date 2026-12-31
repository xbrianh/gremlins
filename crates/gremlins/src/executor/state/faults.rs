//! Test-only obstruction of one stored object of a run's selected backing.
use super::artifacts::{artifact_dir_in, artifact_path_in};
use super::contracts::StateError;
use crate::executor::state::Uri;
use std::path::PathBuf;

/// A stored object a test can obstruct.
#[derive(Clone, Copy, Debug)]
pub(in crate::executor) enum StoredObject<'a> {
    Checkpoint,
    Blob(&'a str),
    /// Fail presence probes, rather than atomic replacement writes.
    BlobPresence(&'a str),
    Artifact(&'a Uri),
}

/// Obstructs the selected access until dropped, then restores the object
/// exactly as it was.
pub(in crate::executor) struct Obstruction {
    path: PathBuf,
    saved: Option<Vec<u8>>,
}

impl Drop for Obstruction {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir(&self.path);
        let _ = std::fs::remove_file(&self.path);
        if let Some(bytes) = &self.saved {
            std::fs::write(&self.path, bytes).unwrap();
        }
    }
}

/// Obstruct `object` of `attempt` until the guard drops. The
/// backend chooses how; callers name only the attempt and the object.
pub(in crate::executor) fn obstruct(
    attempt: &super::RawAttempt,
    object: StoredObject<'_>,
) -> Obstruction {
    let path = object_path(attempt, object).unwrap();
    let mut missing = path.clone();
    while !missing.parent().unwrap().try_exists().unwrap() {
        missing = missing.parent().unwrap().to_path_buf();
    }
    if missing != path {
        std::fs::write(&missing, b"obstruction").unwrap();
        return Obstruction {
            path: missing,
            saved: None,
        };
    }
    let saved = match std::fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("read {object:?} before obstructing it: {error}"),
    };
    if saved.is_some() {
        std::fs::remove_file(&path).unwrap();
    }
    if matches!(object, StoredObject::BlobPresence(_)) {
        std::os::unix::fs::symlink(path.file_name().unwrap(), &path).unwrap();
    } else {
        std::fs::create_dir(&path).unwrap();
    }
    Obstruction { path, saved }
}

/// Fail every checkpoint write of `attempt`, while reads still succeed,
/// until the guard drops. Tolerates the run
/// being removed meanwhile.
pub(in crate::executor) fn block_checkpoint_writes(attempt: &super::RawAttempt) -> impl Drop {
    struct Blocked(PathBuf);
    impl Drop for Blocked {
        fn drop(&mut self) {
            match std::fs::remove_dir(&self.0) {
                Err(error)
                    if error.kind() != std::io::ErrorKind::NotFound
                        && !std::thread::panicking() =>
                {
                    panic!("remove checkpoint write block: {error}")
                }
                _ => {}
            }
        }
    }
    let checkpoint = object_path(attempt, StoredObject::Checkpoint).unwrap();
    let lock = super::durable::lock_path(&checkpoint);
    match std::fs::remove_file(&lock) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => panic!("{error}"),
        _ => {}
    }
    std::fs::create_dir(&lock).unwrap();
    Blocked(lock)
}

fn object_path(
    attempt: &super::RawAttempt,
    object: StoredObject<'_>,
) -> Result<PathBuf, StateError> {
    let root = super::raw_fixture::existing_directory(attempt);
    match object {
        StoredObject::Checkpoint => Ok(root.join(super::blob_names::CHECKPOINT)),
        StoredObject::Blob(name) | StoredObject::BlobPresence(name) => {
            super::blob_names::validate_blob_name(name)?;
            Ok(root.join(name))
        }
        StoredObject::Artifact(uri) => artifact_path_in(&artifact_dir_in(root), uri),
    }
}
