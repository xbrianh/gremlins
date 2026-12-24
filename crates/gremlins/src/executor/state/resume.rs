//! Journalled durable checkpoint publication and the journal's physical settlement.
//! Deciding whether a journalled target committed belongs to Gremlin.
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::blob_names::definition_archive_name;
use super::contracts::{
    CheckpointWrite, DurableCheckpointReplacement, DurableWrite, PendingRecovery,
    RecoverySettlement, StateError,
};
use super::durable::{acquire_lock, resume_write_failure, stage, sync_dir};

const JOURNAL: &str = ".resume-model-recovery.json";

#[derive(Serialize, Deserialize)]
struct Journal {
    committed_state: String,
    committed: bool,
    // Outstanding durable marker-deletion obligation, independent of commit evidence.
    invalidate_finished: bool,
}

fn replace(dir: &Path, name: &str, bytes: &[u8]) -> Result<(), String> {
    stage(dir, bytes)?
        .persist(dir.join(name))
        .map_err(|e| e.to_string())?;
    Ok(())
}

fn invalidate_finished(dir: &Path) -> Result<(), String> {
    resume_write_failure("terminal-marker").map_err(|e| e.to_string())?;
    match fs::remove_file(dir.join(super::contracts::MarkerSlot::SLOT_0.blob_name())) {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => return Err(error.to_string()),
    }
    resume_write_failure("terminal-marker-sync").map_err(|e| e.to_string())?;
    sync_dir(dir)
}

pub(super) fn replace_durably(
    dir: &Path,
    replacement: &DurableCheckpointReplacement,
) -> Result<DurableWrite, StateError> {
    let _lock = acquire_lock(&dir.join("state.json"))?;
    match fs::symlink_metadata(dir.join(JOURNAL)) {
        Ok(_) => return Ok(DurableWrite::Written(CheckpointWrite::Conflict)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => return Err(StateError::Other(error.to_string())),
    }
    install_locked(dir, replacement).map_err(StateError::Other)
}

fn install_locked(
    dir: &Path,
    replacement: &DurableCheckpointReplacement,
) -> Result<DurableWrite, String> {
    let original = fs::read(dir.join("state.json")).map_err(|e| e.to_string())?;
    let _: Map<String, Value> = serde_json::from_slice(&original).map_err(|e| e.to_string())?;
    let _: Map<String, Value> =
        serde_json::from_slice(replacement.checkpoint()).map_err(|e| e.to_string())?;
    if !replacement.expected().matches(&original) {
        return Ok(DurableWrite::Written(CheckpointWrite::Conflict));
    }
    let alias = match fs::symlink_metadata(dir.join("definition.json")) {
        Ok(_) => fs::read(dir.join("definition.json"))
            .map(|_| true)
            .map_err(|error| format!("failed to read predecessor definition: {error}"))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(format!("failed to read predecessor definition: {error}")),
    };
    match replacement.predecessor() {
        Some(key) => {
            fs::read(dir.join(definition_archive_name(key)?)).map_err(|e| e.to_string())?;
        }
        None if alias => return Err(super::revision::MISSING_REVISION.into()),
        None => (),
    }
    install_checked(dir, replacement)
}

fn install_checked(
    dir: &Path,
    replacement: &DurableCheckpointReplacement,
) -> Result<DurableWrite, String> {
    {
        let definition = replacement.payload().map(|payload| payload.contents());
        if let Some((id, bytes)) = definition {
            super::revision::archive(dir, id, bytes)?;
        }
        let target_state =
            String::from_utf8(replacement.checkpoint().to_vec()).map_err(|e| e.to_string())?;
        let metadata = stage(dir, replacement.checkpoint())?;
        let snapshot = definition.map(|(_, bytes)| stage(dir, bytes)).transpose()?;
        let invalidate_terminal = replacement.deletion().is_some();
        let mut journal = Journal {
            committed_state: target_state,
            committed: false,
            invalidate_finished: invalidate_terminal,
        };
        let journal_bytes = serde_json::to_vec(&journal).map_err(|e| e.to_string())?;
        if snapshot.is_some() {
            resume_write_failure("snapshot").map_err(|e| e.to_string())?;
        }
        replace(dir, JOURNAL, &journal_bytes)?;
        let publication = (|| {
            // The recovery journal must be durable before state is replaced.
            sync_dir(dir)?;
            #[cfg(test)]
            publication_boundary(dir, PublicationBoundary::BeforeCommit);
            resume_write_failure("metadata").map_err(|e| e.to_string())?;
            metadata
                .persist(dir.join("state.json"))
                .map_err(|e| e.to_string())?;
            Ok::<(), String>(())
        })();
        if let Err(error) = publication {
            // A failed precommit publication retains its journal until recovery succeeds.
            let preservation = match fs::symlink_metadata(dir.join(JOURNAL)) {
                Ok(_) => Ok(()),
                Err(cause) if cause.kind() == std::io::ErrorKind::NotFound => {
                    replace(dir, JOURNAL, &journal_bytes).and_then(|()| sync_dir(dir))
                }
                Err(cause) => Err(cause.to_string()),
            };
            preservation.map_err(|cause| {
            format!("failed to publish resume state: {error}; preserving recovery journal failed: {cause}")
        })?;
            return Ok(DurableWrite::FailedPrecommit(error));
        }
        // Rename makes the commit visible; directory sync makes it durable. On
        // uncertainty retain the journal and forbid dispatch or a blind retry.
        resume_write_failure("commit-sync")
        .map_err(|e| e.to_string())
        .and_then(|()| sync_dir(dir))
        .map_err(|error| format!("resume publication indeterminate after state rename: {error}; recover before retrying"))?;
        if journal.invalidate_finished {
            invalidate_finished(dir).map_err(|error| {
            format!("resume publication committed; terminal marker invalidation failed: {error}; recover before retrying")
        })?;
            journal.invalidate_finished = false;
        }
        journal.committed = true;
        let retirement = (|| {
            #[cfg(test)]
            publication_boundary(dir, PublicationBoundary::AfterCommit);
            resume_write_failure("journal-commit").map_err(|e| e.to_string())?;
            replace(
                dir,
                JOURNAL,
                &serde_json::to_vec(&journal).map_err(|e| e.to_string())?,
            )?;
            sync_dir(dir)
        })();
        if let Err(error) = retirement {
            if invalidate_terminal {
                return Err(format!("resume publication committed; journal retirement failed: {error}; recover before retrying"));
            }
            log::warn!("resume committed; recovery journal cleanup deferred: {error}");
            return Ok(DurableWrite::Written(CheckpointWrite::Applied));
        }
        let cleanup = (|| {
            // Update the definition alias only after commit; revision-backed
            // readers use the durable archive while the alias is still unchanged.
            if let Some(snapshot) = snapshot {
                resume_write_failure("alias").map_err(|e| e.to_string())?;
                snapshot
                    .persist(dir.join("definition.json"))
                    .map_err(|e| e.to_string())?;
                sync_dir(dir)?;
            }
            resume_write_failure("journal-removal").map_err(|e| e.to_string())?;
            fs::remove_file(dir.join(JOURNAL)).map_err(|e| e.to_string())?;
            sync_dir(dir)
        })();
        if let Err(error) = cleanup {
            log::warn!("resume committed; recovery journal cleanup deferred: {error}");
        }
        Ok(DurableWrite::Written(CheckpointWrite::Applied))
    }
}

pub(super) fn read_recovery(dir: &Path) -> Result<Option<PendingRecovery>, StateError> {
    let _lock = acquire_lock(&dir.join("state.json"))?;
    let Some(journal) = read_journal(dir)? else {
        return Ok(None);
    };
    let current = if journal.committed {
        None
    } else {
        Some(fs::read(dir.join("state.json")).map_err(|error| {
            StateError::Other(format!(
                "resume recovery indeterminate: failed to read current checkpoint: {error}"
            ))
        })?)
    };
    Ok(Some(PendingRecovery {
        target: journal.committed_state,
        current,
    }))
}

pub(super) fn settle_recovery(
    dir: &Path,
    settlement: RecoverySettlement,
) -> Result<(), StateError> {
    let _lock = acquire_lock(&dir.join("state.json"))?;
    let Some(journal) = read_journal(dir)? else {
        return Err(StateError::Other("no pending resume recovery".into()));
    };
    let RecoverySettlement::Committed { revision } = settlement else {
        return remove_recovery_journal(dir);
    };
    if journal.invalidate_finished {
        invalidate_finished(dir).map_err(|error| {
            StateError::Other(format!("resume publication committed; terminal marker invalidation failed: {error}; recover before retrying"))
        })?;
    }
    if let Some(revision) = revision {
        let name = definition_archive_name(&revision).map_err(StateError::Other)?;
        let bytes =
            fs::read(dir.join(name)).map_err(|error| StateError::Other(error.to_string()))?;
        replace(dir, "definition.json", &bytes).map_err(StateError::Other)?;
        sync_dir(dir).map_err(StateError::Other)?;
    }
    remove_recovery_journal(dir)
}

fn read_journal(dir: &Path) -> Result<Option<Journal>, StateError> {
    match fs::symlink_metadata(dir.join(JOURNAL)) {
        Ok(_) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(StateError::Other(error.to_string())),
    }
    let bytes = fs::read(dir.join(JOURNAL)).map_err(|e| StateError::Other(e.to_string()))?;
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|e| StateError::Other(e.to_string()))
}

fn remove_recovery_journal(dir: &Path) -> Result<(), StateError> {
    fs::remove_file(dir.join(JOURNAL)).map_err(|error| StateError::Other(error.to_string()))?;
    sync_dir(dir).map_err(StateError::Other)
}

/// Where a resume publication can be observed by readers.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::executor) enum PublicationBoundary {
    BeforeCommit,
    AfterCommit,
}

#[cfg(test)]
type BoundaryHook = std::rc::Rc<dyn Fn(&Path, PublicationBoundary)>;

#[cfg(test)]
thread_local! {
    static BOUNDARY_HOOK: std::cell::RefCell<Option<BoundaryHook>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn publication_boundary(directory: &Path, boundary: PublicationBoundary) {
    let callback = BOUNDARY_HOOK.with(|slot| slot.borrow().clone());
    if let Some(callback) = callback {
        callback(directory, boundary);
    }
}

/// Show `observer` what a fresh reader of the publishing backing sees at each
/// boundary of resume publications on this thread, until the guard drops.
#[cfg(test)]
pub(in crate::executor) fn observe_publication(
    observer: fn(PublicationBoundary, &dyn super::contracts::StateStore),
) -> impl Drop {
    struct Reset(std::marker::PhantomData<std::rc::Rc<()>>);
    impl Drop for Reset {
        fn drop(&mut self) {
            BOUNDARY_HOOK.with(|hook| *hook.borrow_mut() = None);
        }
    }
    BOUNDARY_HOOK.with(|hook| {
        let mut hook = hook.borrow_mut();
        assert!(hook.is_none());
        *hook = Some(std::rc::Rc::new(move |directory: &Path, boundary| {
            let reader = super::FileSystemStateStore::from_path(directory.to_path_buf());
            observer(boundary, &reader);
        }));
    });
    Reset(std::marker::PhantomData)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::state::contracts::MarkerSlot;

    #[test]
    fn unmatched_settlement_discards_only_the_journal() {
        let dir = tempfile::tempdir().unwrap();
        let marker = MarkerSlot::SLOT_0.blob_name();
        let files: [(&str, &[u8]); 3] = [
            ("state.json", br#"{"cost":99}"#),
            ("definition.json", b"unrelated snapshot"),
            (marker, b"done"),
        ];
        for (name, bytes) in files {
            fs::write(dir.path().join(name), bytes).unwrap();
        }
        let journal = Journal {
            committed_state: r#"{"resume_publication_id":"unpublished"}"#.into(),
            committed: false,
            invalidate_finished: true,
        };
        fs::write(
            dir.path().join(JOURNAL),
            serde_json::to_vec(&journal).unwrap(),
        )
        .unwrap();
        settle_recovery(dir.path(), RecoverySettlement::Unmatched).unwrap();
        assert!(!dir.path().join(JOURNAL).exists());
        for (name, bytes) in files {
            assert_eq!(fs::read(dir.path().join(name)).unwrap(), bytes, "{name}");
        }
    }
}
