//! Lock-scoped resume publication with a durable commit-aware recovery journal.
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::blob_names::definition_archive_name;
use super::contracts::{
    CheckpointRecovery, CheckpointWrite, DurableCheckpointReplacement, StateError,
};
use super::durable::{
    acquire_lock, parent_is_state_root, physical_family, read_state_json, resume_write_failure,
    stage, strip_attempt_suffix, sync_dir,
};
use super::revision::PUBLICATION_ID;
use crate::executor::protected_publication::{DurablePlacement, DurablePublication, FamilyScan};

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
    match fs::remove_file(dir.join("finished")) {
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

struct Placement<'a> {
    _lock: fs::File,
    dir: &'a Path,
    replacement: &'a DurableCheckpointReplacement,
}

impl DurablePlacement for Placement<'_> {
    fn install(self: Box<Self>) -> Result<CheckpointWrite, StateError> {
        (*self).install_locked().map_err(StateError::Other)
    }
}

impl Placement<'_> {
    fn install_locked(self) -> Result<CheckpointWrite, String> {
        let dir = self.dir;
        let replacement = self.replacement;
        let original = fs::read(dir.join("state.json")).map_err(|e| e.to_string())?;
        let state: Map<String, Value> =
            serde_json::from_slice(&original).map_err(|e| e.to_string())?;
        let _: Map<String, Value> =
            serde_json::from_slice(replacement.checkpoint()).map_err(|e| e.to_string())?;
        if !replacement.expected().matches(&original) {
            return Ok(CheckpointWrite::Conflict);
        }
        let old_definition = match fs::read(dir.join("definition.json")) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(format!("failed to read predecessor definition: {error}")),
        };
        match state.get("definition_revision") {
            Some(Value::String(revision)) => {
                fs::read(dir.join(definition_archive_name(revision)?))
                    .map_err(|error| error.to_string())?;
            }
            Some(_) => return Err("invalid definition_revision: expected a string".into()),
            None if old_definition.is_some() => {
                return Err("saved definition has no committed revision".into());
            }
            None => {}
        }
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
            recover_unlocked(dir).map_err(|recovery| {
                format!("failed to publish resume state: {error}; recovery failed: {recovery}")
            })?;
            return Err(format!("failed to publish resume state: {error}"));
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
            return Ok(CheckpointWrite::Applied);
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
        Ok(CheckpointWrite::Applied)
    }
}

pub(super) fn recover(dir: &Path) -> Result<CheckpointRecovery, StateError> {
    let _lock = acquire_lock(&dir.join("state.json"))?;
    recover_unlocked(dir)
}

fn journal_is_committed(dir: &Path, journal: &Journal) -> Result<bool, String> {
    if journal.committed {
        return Ok(true);
    }
    let indeterminate =
        |evidence: &str, cause: &str| format!("resume recovery indeterminate: {evidence}: {cause}");
    let current = fs::read(dir.join("state.json"))
        .map_err(|error| indeterminate("failed to read current checkpoint", &error.to_string()))?;
    let current: Map<String, Value> = serde_json::from_slice(&current)
        .map_err(|error| indeterminate("invalid current checkpoint object", &error.to_string()))?;
    let target: Map<String, Value> = serde_json::from_str(&journal.committed_state)
        .map_err(|error| indeterminate("invalid journal target object", &error.to_string()))?;
    let target_id = target
        .get(PUBLICATION_ID)
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            indeterminate(
                "invalid journal target publication ID",
                "expected a nonempty string",
            )
        })?;
    match current.get(PUBLICATION_ID) {
        None => Ok(false),
        Some(Value::String(id)) if !id.is_empty() => Ok(id == target_id),
        Some(_) => Err(indeterminate(
            "invalid current checkpoint publication ID",
            "expected a nonempty string",
        )),
    }
}

fn restore_committed_alias(dir: &Path, journal: &Journal) -> Result<(), String> {
    let state: Map<String, Value> =
        serde_json::from_str(&journal.committed_state).map_err(|e| e.to_string())?;
    let id = match state.get("definition_revision") {
        None => return Ok(()),
        Some(Value::String(id))
            if id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            id
        }
        Some(_) => return Err("invalid definition revision in recovery journal".into()),
    };
    let bytes = fs::read(dir.join("definition-revisions").join(format!("{id}.json")))
        .map_err(|e| e.to_string())?;
    replace(dir, "definition.json", &bytes)?;
    sync_dir(dir)?;
    Ok(())
}

#[cfg(test)]
type PublicationBoundary = fn(&Path, &str);

#[cfg(test)]
thread_local! {
    static PUBLICATION_BOUNDARY: std::cell::RefCell<Option<PublicationBoundary>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn publication_boundary(dir: &Path, boundary: &str) {
    PUBLICATION_BOUNDARY.with(|hook| {
        if let Some(hook) = *hook.borrow() {
            hook(dir, boundary);
        }
    });
}

// Caller owns state.json.lock, including when invoked after publication failure.
pub(super) fn recover_unlocked(dir: &Path) -> Result<CheckpointRecovery, StateError> {
    // Only an absent directory entry is clean; dangling or unreadable journals fail closed.
    match fs::symlink_metadata(dir.join(JOURNAL)) {
        Ok(_) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(CheckpointRecovery::Clean);
        }
        Err(error) => return Err(StateError::Other(error.to_string())),
    }
    let bytes = fs::read(dir.join(JOURNAL)).map_err(|e| StateError::Other(e.to_string()))?;
    let journal: Journal =
        serde_json::from_slice(&bytes).map_err(|e| StateError::Other(e.to_string()))?;
    if journal_is_committed(dir, &journal).map_err(StateError::Other)? {
        if journal.invalidate_finished {
            invalidate_finished(dir).map_err(|error| {
                StateError::Other(format!("resume publication committed; terminal marker invalidation failed: {error}; recover before retrying"))
            })?;
        }
        restore_committed_alias(dir, &journal).map_err(StateError::Other)?;
        fs::remove_file(dir.join(JOURNAL)).map_err(|e| StateError::Other(e.to_string()))?;
        sync_dir(dir).map_err(StateError::Other)?;
        return Ok(CheckpointRecovery::Recovered);
    }
    // An unmatched target must not overwrite unrelated worker progress.
    fs::remove_file(dir.join(JOURNAL)).map_err(|e| StateError::Other(e.to_string()))?;
    sync_dir(dir).map_err(StateError::Other)?;
    Ok(CheckpointRecovery::Recovered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::gremlin::materialize_history;
    use crate::executor::gremlin::publication::{initialize, resume};
    use crate::executor::state::contracts::StateStore;
    use crate::executor::state::{
        read_definition_archive, set_resume_write_failure, FileSystemStateStore,
    };
    use serde_json::json;

    fn seed(dir: &Path) -> FileSystemStateStore {
        fs::write(dir.join("state.json"), r#"{"status":"paused","cost":7}"#).unwrap();
        let store = FileSystemStateStore::from_path(dir.to_path_buf());
        initialize(&store, br#"{"model":"old"}"#).unwrap();
        store
    }

    #[test]
    fn revisions_archive_exact_bytes_and_link_selection() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("state.json"), b"{}").unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let initial = b"{ \"model\" : \"old\" }\n";
        initialize(&store, initial).unwrap();
        let expected = materialize_history(&store);
        let metadata = json!({"requested_selection":{"model":"new"},"resolved_selection":{"model":"provider/new"}});
        resume(
            &store,
            &expected,
            &Map::new(),
            Some(b"new snapshot"),
            metadata.as_object().unwrap(),
        )
        .unwrap();
        let state = materialize_history(&store);
        let history = state["definition_history"].as_array().unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(
            read_definition_archive(&store, history[0]["id"].as_str().unwrap()).unwrap(),
            initial
        );
        assert_eq!(history[1]["predecessor"], history[0]["id"]);
        assert_eq!(
            history[1]["requested_selection"],
            metadata["requested_selection"]
        );
        assert_eq!(
            read_definition_archive(&store, state["definition_revision"].as_str().unwrap())
                .unwrap(),
            b"new snapshot"
        );
        let second = materialize_history(&store);
        resume(
            &store,
            &second,
            &Map::new(),
            Some(b"third snapshot\n"),
            metadata.as_object().unwrap(),
        )
        .unwrap();
        let state = materialize_history(&store);
        let history = state["definition_history"].as_array().unwrap();
        assert_eq!(history.len(), 3);
        assert!(history[0]["predecessor"].is_null());
        for (index, bytes) in [initial.as_slice(), b"new snapshot", b"third snapshot\n"]
            .into_iter()
            .enumerate()
        {
            assert_eq!(
                read_definition_archive(&store, history[index]["id"].as_str().unwrap()).unwrap(),
                bytes
            );
            if index > 0 {
                assert_eq!(history[index]["predecessor"], history[index - 1]["id"]);
                assert_eq!(
                    history[index]["requested_selection"],
                    metadata["requested_selection"]
                );
                assert_eq!(
                    history[index]["resolved_selection"],
                    metadata["resolved_selection"]
                );
            }
        }
        assert_eq!(state["definition_revision"], history[2]["id"]);
        let before = fs::read(dir.path().join("state.json")).unwrap();
        assert!(
            resume(&store, &expected, &Map::new(), Some(b"stale"), &Map::new())
                .unwrap_err()
                .contains("conflict")
        );
        assert_eq!(fs::read(dir.path().join("state.json")).unwrap(), before);
    }

    #[test]
    fn conditional_success_invalidates_marker_with_or_without_definition() {
        for definition in [None, Some(b"successor".as_slice())] {
            let dir = tempfile::tempdir().unwrap();
            let store = seed(dir.path());
            fs::write(dir.path().join("finished"), b"original").unwrap();
            resume(
                &store,
                &materialize_history(&store),
                &Map::new(),
                definition,
                &Map::new(),
            )
            .unwrap();
            assert!(!store.exists("finished"));
            resume(
                &store,
                &materialize_history(&store),
                &Map::new(),
                None,
                &Map::new(),
            )
            .unwrap();
            assert!(!store.exists("finished"));
            assert_eq!(
                store.recover_checkpoint().unwrap(),
                CheckpointRecovery::Clean
            );
        }
    }

    #[test]
    fn conditional_marker_failure_is_committed_and_recovery_retries_invalidation() {
        for fault in ["terminal-marker", "terminal-marker-sync"] {
            for definition in [None, Some(b"successor".as_slice())] {
                let dir = tempfile::tempdir().unwrap();
                let store = seed(dir.path());
                fs::write(dir.path().join("finished"), b"original").unwrap();
                let expected = materialize_history(&store);
                set_resume_write_failure(Some(fault));
                let result = resume(
                    &store,
                    &expected,
                    json!({"status":"running"}).as_object().unwrap(),
                    definition,
                    &Map::new(),
                );
                set_resume_write_failure(None);
                let error = result.unwrap_err();
                assert!(error.contains("committed"), "{error}");
                assert!(error.contains("terminal marker"), "{error}");
                assert!(dir.path().join(JOURNAL).exists());
                assert_eq!(materialize_history(&store)["status"], "running");
                assert_eq!(store.exists("finished"), fault == "terminal-marker");
                // Worker patches do not invalidate the journal's commit evidence.
                let snapshot = store.read_checkpoint().unwrap();
                let mut state = snapshot.decode_object().unwrap();
                state.insert("cost".into(), json!(99));
                super::super::assert_checkpoint_replaced(&store, snapshot.version(), &state);
                let committed = materialize_history(&store);
                set_resume_write_failure(Some("terminal-marker"));
                let recovery = store.recover_checkpoint();
                set_resume_write_failure(None);
                assert!(recovery.unwrap_err().to_string().contains("committed"));
                assert!(dir.path().join(JOURNAL).exists());
                drop(store);
                let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
                assert_eq!(
                    reopened.recover_checkpoint().unwrap(),
                    CheckpointRecovery::Recovered
                );
                assert!(!reopened.exists("finished"));
                assert_eq!(materialize_history(&reopened), committed);
                assert_eq!(
                    reopened.recover_checkpoint().unwrap(),
                    CheckpointRecovery::Clean
                );
            }
        }
    }

    #[test]
    fn recovery_only_invalidates_markers_for_conditional_publications() {
        for conditional in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = if conditional {
                seed(dir.path())
            } else {
                fs::write(dir.path().join("state.json"), b"{}").unwrap();
                FileSystemStateStore::from_path(dir.path().to_path_buf())
            };
            fs::write(dir.path().join("finished"), b"original").unwrap();
            let expected = materialize_history(&store);
            set_resume_write_failure(Some("commit-sync"));
            let result = if conditional {
                resume(
                    &store,
                    &expected,
                    json!({"status":"running"}).as_object().unwrap(),
                    Some(b"successor"),
                    &Map::new(),
                )
            } else {
                initialize(&store, b"successor")
            };
            set_resume_write_failure(None);
            assert!(result.unwrap_err().contains("indeterminate"));
            let checkpoint = dir.path().join("state.json");
            let successor = fs::read(&checkpoint).unwrap();
            let journal = fs::read(dir.path().join(JOURNAL)).unwrap();
            assert!(
                !serde_json::from_slice::<Journal>(&journal)
                    .unwrap()
                    .committed
            );
            let marker = fs::read(dir.path().join("finished")).unwrap();
            let alias = fs::read(dir.path().join("definition.json")).ok();
            let saved_checkpoint = dir.path().join("saved-state.json");
            fs::rename(&checkpoint, &saved_checkpoint).unwrap();
            for fault in [
                None,
                Some(b"".as_slice()),
                Some(b"{malformed".as_slice()),
                Some(br#"{"resume_publication_id":42}"#.as_slice()),
            ] {
                match fault {
                    None => (),
                    Some(b"") => fs::create_dir(&checkpoint).unwrap(),
                    Some(bytes) => fs::write(&checkpoint, bytes).unwrap(),
                }
                let error = store.recover_checkpoint().unwrap_err();
                assert!(
                    error.to_string().contains("resume recovery indeterminate"),
                    "{error}"
                );
                assert_eq!(fs::read(dir.path().join(JOURNAL)).unwrap(), journal);
                assert_eq!(fs::read(dir.path().join("finished")).unwrap(), marker);
                assert_eq!(fs::read(dir.path().join("definition.json")).ok(), alias);
                assert_eq!(fs::read(&saved_checkpoint).unwrap(), successor);
                match fault {
                    None => assert!(!checkpoint.exists()),
                    Some(b"") => {
                        assert!(checkpoint.is_dir());
                        assert_eq!(fs::read_dir(&checkpoint).unwrap().count(), 0);
                        fs::remove_dir(&checkpoint).unwrap();
                    }
                    Some(bytes) => {
                        assert_eq!(fs::read(&checkpoint).unwrap(), bytes);
                        fs::remove_file(&checkpoint).unwrap();
                    }
                }
            }
            fs::rename(&saved_checkpoint, &checkpoint).unwrap();
            drop(store);
            let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
            assert_eq!(
                reopened.recover_checkpoint().unwrap(),
                CheckpointRecovery::Recovered
            );
            if conditional {
                assert_eq!(materialize_history(&reopened)["status"], "running");
            }
            assert_eq!(fs::read(&checkpoint).unwrap(), successor);
            assert_eq!(
                fs::read(dir.path().join("definition.json")).unwrap(),
                b"successor"
            );
            assert_eq!(reopened.exists("finished"), !conditional);
            if !conditional {
                assert_eq!(fs::read(dir.path().join("finished")).unwrap(), marker);
            }
            assert!(!dir.path().join(JOURNAL).exists());
            assert_eq!(
                reopened.recover_checkpoint().unwrap(),
                CheckpointRecovery::Clean
            );
        }
    }

    #[test]
    fn marker_removal_io_error_retains_committed_recovery_journal() {
        let dir = tempfile::tempdir().unwrap();
        let store = seed(dir.path());
        fs::create_dir(dir.path().join("finished")).unwrap();
        let error = resume(
            &store,
            &materialize_history(&store),
            &Map::new(),
            None,
            &Map::new(),
        )
        .unwrap_err();
        assert!(error.contains("committed"));
        assert!(dir.path().join(JOURNAL).exists());
        fs::remove_dir(dir.path().join("finished")).unwrap();
        assert_eq!(
            store.recover_checkpoint().unwrap(),
            CheckpointRecovery::Recovered
        );
        assert!(!store.exists("finished"));
    }

    #[test]
    fn predecessor_read_error_aborts_without_publication() {
        let dir = tempfile::tempdir().unwrap();
        let store = seed(dir.path());
        let original = fs::read(dir.path().join("state.json")).unwrap();
        fs::remove_file(dir.path().join("definition.json")).unwrap();
        fs::create_dir(dir.path().join("definition.json")).unwrap();
        let error = resume(
            &store,
            &materialize_history(&store),
            &Map::new(),
            Some(b"successor"),
            &Map::new(),
        )
        .unwrap_err();
        assert!(error.contains("predecessor definition"));
        assert_eq!(fs::read(dir.path().join("state.json")).unwrap(), original);
        assert!(!dir.path().join(JOURNAL).exists());
        assert_eq!(
            fs::read_dir(dir.path().join("definition-revisions"))
                .unwrap()
                .count(),
            1
        );
    }

    #[test]
    fn uncommitted_new_journal_preserves_unrelated_definition_and_state() {
        let dir = tempfile::tempdir().unwrap();
        let store = seed(dir.path());
        let current = fs::read(dir.path().join("state.json")).unwrap();
        fs::write(dir.path().join("definition.json"), b"unrelated snapshot").unwrap();
        fs::write(
            dir.path().join(JOURNAL),
            serde_json::to_vec(&json!({
                "committed_state": "{\"resume_publication_id\":\"unpublished\"}",
                "committed": false,
                "invalidate_finished": false
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            store.recover_checkpoint().unwrap(),
            CheckpointRecovery::Recovered
        );
        assert_eq!(fs::read(dir.path().join("state.json")).unwrap(), current);
        assert_eq!(
            fs::read(dir.path().join("definition.json")).unwrap(),
            b"unrelated snapshot"
        );
    }

    #[test]
    fn launch_initial_revision_and_invalid_revision_id() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("state.json"), "{}").unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        initialize(&store, b"initial").unwrap();
        assert_eq!(
            materialize_history(&store)["definition_history"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert!(read_definition_archive(&store, "../bad").is_err());
    }

    #[test]
    fn readers_see_matching_definition_at_publication_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let store = seed(dir.path());
        PUBLICATION_BOUNDARY.with(|hook| {
            *hook.borrow_mut() = Some(|dir, boundary| {
                let store = FileSystemStateStore::from_path(dir.to_path_buf());
                let state = materialize_history(&store);
                let bytes = crate::executor::gremlin::definition_bytes_from_store(&store).unwrap();
                // The alias is still old on both sides of the state commit.
                assert_eq!(
                    fs::read(dir.join("definition.json")).unwrap(),
                    br#"{"model":"old"}"#
                );
                if boundary == "before-commit" {
                    assert_eq!(state["status"], "paused");
                    assert!(state["definition_revision"].is_string());
                    assert_eq!(bytes, br#"{"model":"old"}"#);
                } else {
                    assert_eq!(state["status"], "running");
                    assert!(state["definition_revision"].is_string());
                    assert_eq!(bytes, b"new snapshot");
                }
            });
        });
        let result = resume(
            &store,
            &materialize_history(&store),
            json!({"status":"running"}).as_object().unwrap(),
            Some(b"new snapshot"),
            &Map::new(),
        );
        PUBLICATION_BOUNDARY.with(|hook| *hook.borrow_mut() = None);
        result.unwrap();
        assert_eq!(
            fs::read(dir.path().join("definition.json")).unwrap(),
            b"new snapshot"
        );
    }

    #[test]
    fn alias_failure_is_committed_and_repaired_on_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let store = seed(dir.path());
        set_resume_write_failure(Some("alias"));
        let result = resume(
            &store,
            &materialize_history(&store),
            json!({"status":"running"}).as_object().unwrap(),
            Some(b"new snapshot"),
            &Map::new(),
        );
        set_resume_write_failure(None);
        result.unwrap();
        assert_eq!(materialize_history(&store)["status"], "running");
        assert_eq!(
            fs::read(dir.path().join("definition.json")).unwrap(),
            br#"{"model":"old"}"#
        );
        assert_eq!(
            store.recover_checkpoint().unwrap(),
            CheckpointRecovery::Recovered
        );
        assert_eq!(
            fs::read(dir.path().join("definition.json")).unwrap(),
            b"new snapshot"
        );
        assert_eq!(
            store.recover_checkpoint().unwrap(),
            CheckpointRecovery::Clean
        );
    }

    #[test]
    fn committed_history_and_later_update_survive_cleanup_failures_on_restart() {
        for fault in ["journal-commit", "alias", "journal-removal"] {
            committed_history_and_later_update_survive_restart(fault);
        }
    }

    fn committed_history_and_later_update_survive_restart(fault: &'static str) {
        let dir = tempfile::tempdir().unwrap();
        let store = seed(dir.path());
        initialize(&store, b"revision A").unwrap();
        let predecessor = materialize_history(&store)["definition_revision"].clone();
        fs::write(dir.path().join("finished"), b"predecessor completion").unwrap();

        set_resume_write_failure(Some(fault));
        let result = resume(
            &store,
            &materialize_history(&store),
            json!({"status":"running"}).as_object().unwrap(),
            Some(b"revision B"),
            &Map::new(),
        );
        set_resume_write_failure(None);
        if fault == "journal-commit" {
            let error = result.unwrap_err();
            assert!(error.contains("committed"), "{error}");
            assert!(error.contains("recover before retrying"), "{error}");
        } else {
            result.unwrap();
            assert!(!store.exists("finished"));
            fs::write(dir.path().join("finished"), b"fresh worker completion\n").unwrap();
        }
        let committed = materialize_history(&store);
        assert_ne!(committed["definition_revision"], predecessor);
        let journal: Value =
            serde_json::from_slice(&fs::read(dir.path().join(JOURNAL)).unwrap()).unwrap();
        assert_eq!(journal["committed"], fault != "journal-commit");
        assert_eq!(
            fs::read(dir.path().join("definition.json")).unwrap(),
            if fault == "journal-removal" {
                b"revision B"
            } else {
                b"revision A"
            }
        );

        let snapshot = store.read_checkpoint().unwrap();
        let mut state = snapshot.decode_object().unwrap();
        state.insert("cost".into(), json!(99));
        state.insert("stage".into(), json!("worker-progress"));
        super::super::assert_checkpoint_replaced(&store, snapshot.version(), &state);
        let updated = fs::read(dir.path().join("state.json")).unwrap();
        drop(store);

        let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
        assert_eq!(
            reopened.recover_checkpoint().unwrap(),
            CheckpointRecovery::Recovered
        );
        assert_eq!(fs::read(dir.path().join("state.json")).unwrap(), updated);
        if fault != "journal-commit" {
            assert_eq!(
                fs::read(dir.path().join("finished")).unwrap(),
                b"fresh worker completion\n"
            );
        }
        let recovered = materialize_history(&reopened);
        assert_eq!(
            recovered["definition_revision"],
            committed["definition_revision"]
        );
        assert_eq!(
            recovered["definition_history"],
            committed["definition_history"]
        );
        let history = recovered["definition_history"].as_array().unwrap();
        assert_eq!(history.last().unwrap()["predecessor"], predecessor);
        assert_eq!(recovered["cost"], 99);
        assert_eq!(recovered["stage"], "worker-progress");
        assert_eq!(
            fs::read(dir.path().join("definition.json")).unwrap(),
            b"revision B"
        );
        assert_eq!(
            reopened.recover_checkpoint().unwrap(),
            CheckpointRecovery::Clean
        );
    }

    #[test]
    fn uncommitted_publication_id_does_not_match_worker_update() {
        let dir = tempfile::tempdir().unwrap();
        let store = seed(dir.path());
        initialize(&store, b"revision A").unwrap();
        let original = fs::read_to_string(dir.path().join("state.json")).unwrap();
        let mut target: Value = serde_json::from_str(&original).unwrap();
        target[PUBLICATION_ID] = json!("uncommitted-publication");
        fs::write(
            dir.path().join(JOURNAL),
            serde_json::to_vec(&json!({
                "committed_state": target.to_string(),
                "committed": false,
                "invalidate_finished": false
            }))
            .unwrap(),
        )
        .unwrap();
        let snapshot = store.read_checkpoint().unwrap();
        let mut state = snapshot.decode_object().unwrap();
        state.insert("cost".into(), json!(99));
        super::super::assert_checkpoint_replaced(&store, snapshot.version(), &state);

        assert_eq!(
            store.recover_checkpoint().unwrap(),
            CheckpointRecovery::Recovered
        );
        assert_eq!(materialize_history(&store)["cost"], 99);
        assert_eq!(
            materialize_history(&store)[PUBLICATION_ID],
            serde_json::from_str::<Value>(&original).unwrap()[PUBLICATION_ID]
        );
        assert_eq!(
            store.recover_checkpoint().unwrap(),
            CheckpointRecovery::Clean
        );
    }

    #[test]
    fn publication_merges_fields_with_and_without_snapshot() {
        for definition in [None, Some(br#"{"model":"new"}"#.as_slice())] {
            let dir = tempfile::tempdir().unwrap();
            let store = seed(dir.path());
            resume(
                &store,
                &materialize_history(&store),
                json!({"status":"running"}).as_object().unwrap(),
                definition,
                &Map::new(),
            )
            .unwrap();
            assert_eq!(materialize_history(&store)["cost"], 7);
            assert_eq!(materialize_history(&store)["status"], "running");
            assert_eq!(
                store.recover_checkpoint().unwrap(),
                CheckpointRecovery::Clean
            );
        }
    }

    #[test]
    fn publication_faults_restore_original_bytes() {
        for fault in ["snapshot", "metadata"] {
            let dir = tempfile::tempdir().unwrap();
            let store = seed(dir.path());
            let state = fs::read(dir.path().join("state.json")).unwrap();
            let definition = fs::read(dir.path().join("definition.json")).unwrap();
            set_resume_write_failure(Some(fault));
            let result = resume(
                &store,
                &materialize_history(&store),
                json!({"status":"running"}).as_object().unwrap(),
                Some(br#"{"model":"new"}"#),
                &Map::new(),
            );
            set_resume_write_failure(None);
            assert!(result.is_err(), "{fault}");
            assert_eq!(fs::read(dir.path().join("state.json")).unwrap(), state);
            assert_eq!(
                fs::read(dir.path().join("definition.json")).unwrap(),
                definition
            );
            assert_eq!(
                store.recover_checkpoint().unwrap(),
                CheckpointRecovery::Clean
            );
        }
    }

    #[test]
    fn generic_writes_ignore_resume_metadata_fault() {
        let dir = tempfile::tempdir().unwrap();
        let store = seed(dir.path());
        let predecessor = store.read_checkpoint().unwrap();
        let mut checkpoint = materialize_history(&store);
        checkpoint.insert("cost".into(), json!(8));
        let fields = json!({"status":"running"}).as_object().unwrap().clone();
        set_resume_write_failure(Some("metadata"));
        let write = store.replace_checkpoint(
            predecessor.version(),
            &serde_json::to_vec(&checkpoint).unwrap(),
        );
        let atomic = super::super::atomic_write_json(&dir.path().join("state.json"), &checkpoint);
        let publication = resume(
            &store,
            &materialize_history(&store),
            &fields,
            None,
            &Map::new(),
        );
        set_resume_write_failure(None);
        assert_eq!(
            write.unwrap(),
            super::super::contracts::CheckpointWrite::Applied
        );
        atomic.unwrap();
        assert!(publication
            .unwrap_err()
            .contains("injected resume metadata write failure"));
    }
}
