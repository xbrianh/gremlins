//! Test-only obstruction of one stored object of a run's selected backing.
use super::blob_names::DiagnosticSlot;
use super::contracts::{ReservedBlob, StateError, RUN_LOG_BLOB};
use super::filesystem::FileSystemStateStore;
use std::path::PathBuf;

/// A stored object a test can make unreadable and unwritable.
#[derive(Clone, Copy, Debug)]
pub(in crate::executor) enum StoredObject {
    Checkpoint,
    Diagnostic(&'static str),
    UsageCheckpoint,
    UsageRows,
    Log,
    CommandLogs,
    Registry,
}

/// Fails every read and write of the object until dropped, then restores it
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

/// Obstruct `object` of run `id`'s registered store, or else of attempt `key`,
/// until the guard drops. The
/// backend chooses how; callers name only the attempt and the object.
pub(in crate::executor) fn obstruct(
    id: &str,
    key: Option<&str>,
    object: StoredObject,
) -> Obstruction {
    let path = selected(id, key).root.path().join(name(object).unwrap());
    let saved = match std::fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("read {object:?} before obstructing it: {error}"),
    };
    if saved.is_some() {
        std::fs::remove_file(&path).unwrap();
    }
    if matches!(object, StoredObject::CommandLogs) {
        std::fs::write(&path, b"obstruction").unwrap();
    } else {
        std::fs::create_dir(&path).unwrap();
    }
    Obstruction { path, saved }
}

/// Fail every checkpoint write of run `id`'s registered store, or else of attempt
/// `key`, while reads still succeed, until the guard drops. Tolerates the run
/// being removed meanwhile.
pub(in crate::executor) fn block_checkpoint_writes(id: &str, key: Option<&str>) -> impl Drop {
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
    let lock = super::durable::lock_path(&selected(id, key).state_file());
    match std::fs::remove_file(&lock) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => panic!("{error}"),
        _ => {}
    }
    std::fs::create_dir(&lock).unwrap();
    Blocked(lock)
}

fn name(object: StoredObject) -> Result<String, StateError> {
    Ok(match object {
        StoredObject::Diagnostic(suffix) => {
            return Ok(DiagnosticSlot::new(suffix).blob_name().into())
        }
        StoredObject::Checkpoint => "state.json",
        StoredObject::UsageCheckpoint => {
            super::blob_names::replacement_blob_name(ReservedBlob::USAGE_CHECKPOINT)?
        }
        StoredObject::UsageRows => {
            super::blob_names::replacement_blob_name(ReservedBlob::USAGE_ROWS)?
        }
        StoredObject::Log => RUN_LOG_BLOB,
        StoredObject::CommandLogs => "command_logs",
        StoredObject::Registry => super::blob_names::REGISTRY,
    }
    .into())
}

/// A registered test store, or else persisted attempt `key`.
fn selected(id: &str, key: Option<&str>) -> FileSystemStateStore {
    if let Some(registered) = super::backend::open_registered(id) {
        return registered
            .unwrap()
            .expect("registered test store has a checkpoint");
    }
    let key = key.expect("Gremlin selects a persisted attempt");
    super::attempt_fixture::location(id, key).into_managed_store()
}
