//! Locked physical publication and journal evidence for Gremlin-owned settlement.
//! Recovery continuations retain the journal's exact directory without interpreting
//! checkpoint fields; the protected envelope retains exclusion through settlement.
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::blob_names::definition_archive_name;
use super::contracts::{CheckpointWrite, DurableCheckpointReplacement, StateError};
use super::durable::{
    acquire_lock, parent_is_state_root, physical_family, read_state_json, resume_write_failure,
    stage, strip_attempt_suffix, sync_dir,
};
use crate::executor::protected_publication::{
    AliasEvidence, CheckedPredecessor, DurableInstall, DurablePlacement, DurablePublication,
    FamilyScan, PlacementAuthorization, PredecessorDecision, ProtectedRecovery, RecoveryPacket,
    RecoveryRepair,
};

const JOURNAL: &str = ".resume-model-recovery.json";

#[cfg(test)]
pub(super) fn journal_exists(directory: &Path) -> bool {
    directory.join(JOURNAL).exists()
}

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

pub(super) fn begin_durable_replacement<'a>(
    dir: &'a Path,
    replacement: &'a DurableCheckpointReplacement,
) -> Result<DurablePublication<'a>, StateError> {
    let lock = acquire_lock(&dir.join("state.json"))?;
    match fs::symlink_metadata(dir.join(JOURNAL)) {
        Ok(_) => return Ok(DurablePublication::conflict()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => return Err(StateError::Other(error.to_string())),
    }
    let placement = Box::new(Placement {
        _lock: lock,
        dir,
        replacement,
    });
    let family = dir
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(strip_attempt_suffix);
    let Some(family) = family else {
        return Ok(DurablePublication::direct(placement));
    };
    let raw = read_state_json(Some(&dir.join("state.json")));
    let scan_family = family.clone();
    Ok(DurablePublication::numbered(
        family,
        raw,
        placement,
        move || family_scan(dir, &scan_family).map_err(StateError::Other),
    ))
}

fn family_scan<'a>(dir: &'a Path, family: &str) -> Result<Option<FamilyScan<'a>>, String> {
    if !parent_is_state_root(dir)? {
        return Ok(None);
    }
    Ok(Some(Box::new(physical_family(family).map(
        move |(name, path)| {
            let raw = read_state_json(Some(&path.join("state.json")));
            let same_source = path.file_name() == dir.file_name();
            (name, raw, same_source)
        },
    ))))
}

/// Single-use placement retains the original lock and replacement through physical
/// predecessor observation and the checked-only publication continuation.
struct Placement<'a> {
    _lock: fs::File,
    dir: &'a Path,
    replacement: &'a DurableCheckpointReplacement,
}

impl<'a> DurablePlacement<'a> for Placement<'a> {
    fn install(
        self: Box<Self>,
        authorization: PlacementAuthorization,
    ) -> Result<DurableInstall<'a>, StateError> {
        (*self)
            .install_locked(authorization)
            .map_err(StateError::Other)
    }
}

impl<'a> Placement<'a> {
    fn install_locked(
        self,
        authorization: PlacementAuthorization,
    ) -> Result<DurableInstall<'a>, String> {
        let dir = self.dir;
        let replacement = self.replacement;
        let original = fs::read(dir.join("state.json")).map_err(|e| e.to_string())?;
        let _: Map<String, Value> = serde_json::from_slice(&original).map_err(|e| e.to_string())?;
        let _: Map<String, Value> =
            serde_json::from_slice(replacement.checkpoint()).map_err(|e| e.to_string())?;
        if !replacement.expected().matches(&original) {
            return Ok(DurableInstall::Written(CheckpointWrite::Conflict));
        }
        let old_definition = match fs::read(dir.join("definition.json")) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(format!("failed to read predecessor definition: {error}")),
        };
        let checked = match authorization.decide(
            replacement.protected_input(),
            AliasEvidence::Observed(old_definition.is_some()),
        )? {
            PredecessorDecision::Archive(request) => {
                let lookup = fs::read(dir.join(definition_archive_name(request.key())?))
                    .map_err(|error| error.to_string());
                let (checked, _) = request.checked(lookup)?;
                checked
            }
            PredecessorDecision::Probe(pending) => pending.observe(old_definition.is_some())?,
            PredecessorDecision::Accepted(checked) => checked,
        };
        self.install_checked(checked)
    }

    fn install_checked(
        self,
        checked: CheckedPredecessor<'_>,
    ) -> Result<DurableInstall<'a>, String> {
        checked.consume(self.replacement.protected_input())?;
        let dir = self.dir;
        let replacement = self.replacement;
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
            publication_boundary(dir, "before-commit");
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
            let recovery = ProtectedRecovery::new(inspect_recovery(dir), self._lock);
            return Ok(DurableInstall::FailedPrecommit { error, recovery });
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
            publication_boundary(dir, "after-commit");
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
            return Ok(DurableInstall::Written(CheckpointWrite::Applied));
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
        Ok(DurableInstall::Written(CheckpointWrite::Applied))
    }
}

/// Acquire and retain protection over the exact backing until Gremlin settles it.
pub(super) fn begin_recovery(dir: &Path) -> Result<ProtectedRecovery<'_>, StateError> {
    let lock = acquire_lock(&dir.join("state.json"))?;
    Ok(ProtectedRecovery::new(inspect_recovery(dir), lock))
}

/// Inspect physical journal evidence while the caller retains the writer lock.
pub(super) fn inspect_recovery(dir: &Path) -> Result<RecoveryPacket<'_>, StateError> {
    match fs::symlink_metadata(dir.join(JOURNAL)) {
        Ok(_) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(RecoveryPacket::clean());
        }
        Err(error) => return Err(StateError::Other(error.to_string())),
    }
    let bytes = fs::read(dir.join(JOURNAL)).map_err(|e| StateError::Other(e.to_string()))?;
    let journal: Journal =
        serde_json::from_slice(&bytes).map_err(|e| StateError::Other(e.to_string()))?;
    let current = if journal.committed {
        None
    } else {
        Some(fs::read(dir.join("state.json")).map_err(|error| {
            StateError::Other(format!(
                "resume recovery indeterminate: failed to read current checkpoint: {error}"
            ))
        })?)
    };
    Ok(RecoveryPacket::pending(
        journal.committed_state,
        current,
        move || remove_recovery_journal(dir),
        move || {
            if journal.invalidate_finished {
                invalidate_finished(dir).map_err(|error| {
                    StateError::Other(format!("resume publication committed; terminal marker invalidation failed: {error}; recover before retrying"))
                })?;
            }
            Ok(RecoveryRepair::new(move |revision| {
                if let Some(revision) = revision {
                    let name = definition_archive_name(&revision).map_err(StateError::Other)?;
                    let bytes = fs::read(dir.join(name))
                        .map_err(|error| StateError::Other(error.to_string()))?;
                    replace(dir, "definition.json", &bytes).map_err(StateError::Other)?;
                    sync_dir(dir).map_err(StateError::Other)?;
                }
                remove_recovery_journal(dir)
            }))
        },
    ))
}

fn remove_recovery_journal(dir: &Path) -> Result<(), StateError> {
    fs::remove_file(dir.join(JOURNAL)).map_err(|error| StateError::Other(error.to_string()))?;
    sync_dir(dir).map_err(StateError::Other)
}

#[cfg(test)]
pub(in crate::executor::ownership) mod recovery_contract_fixture;

#[cfg(test)]
type PublicationBoundary = std::rc::Rc<dyn Fn(&Path, &str)>;

#[cfg(test)]
thread_local! {
    static PUBLICATION_BOUNDARY: std::cell::RefCell<Option<PublicationBoundary>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn publication_boundary(directory: &Path, boundary: &str) {
    let callback = PUBLICATION_BOUNDARY.with(|slot| slot.borrow().clone());
    if let Some(callback) = callback {
        callback(directory, boundary);
    }
}
