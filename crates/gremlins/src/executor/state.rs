//! Backend-neutral storage contracts, backend selection and private persistence.
//!
//! Consumers use the [`contracts`] types; filesystem roots, locks and file I/O stay
//! within state. State admits literal physical keys from a nonempty ASCII
//! alphanumeric, `_`, `-`, `.` allowlist, reserving leading dots for hidden
//! entries, and interprets no hierarchy. It enumerates physical observations and
//! creates stores; run selection and every checkpoint field's meaning belong to
//! Gremlin.
//!
//! `backend` resolves registrations and composes physical handoffs. `filesystem`
//! implements [`contracts::StateStore`] over `durable` persistence primitives and
//! `artifacts` registry operations. Private `history` maps reserved stream slots to
//! physical names, and private `staging` prepares payloads for output publication.
//! Only state knows the physical names behind marker, append and replacement
//! slots.

use std::collections::HashMap;
#[cfg(test)]
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

mod backend;
#[cfg(test)]
use backend::FamilyObservation;
pub(in crate::executor) use backend::{catalogue_observations, SummaryRoot};
pub(super) use backend::{create, open_candidates, resolve_store, StoreResolution};
mod blob_names;
mod command_storage;
#[cfg(test)]
pub(in crate::executor) use blob_names::delete_checkpoint;
pub(in crate::executor) use blob_names::{checkpoint_entry_present, DiagnosticSlot};
pub(crate) use command_storage::ToolStreams;
#[cfg(test)]
pub(crate) use command_storage::{
    assert_disk_tool_stream, disk_tool_streams, handler_tool_streams, running_bash_tool_streams,
    temporary_tool_streams, ProcessStreamFixture,
};
pub(in crate::executor) use command_storage::{SavedEntry, WorkspaceAppend};
pub mod contracts;
#[cfg(any(test, feature = "store-test-support"))]
mod marker_fixture;
#[cfg(test)]
use contracts::StateStore;

mod artifacts;
mod durable;
#[cfg(test)]
pub(in crate::executor) use durable::seed_listing_extra_attempt;
mod filesystem;
#[cfg(any(test, feature = "store-test-support"))]
mod query_fixture;
#[cfg(feature = "store-test-support")]
pub(crate) use query_fixture::persist_compact_usage_listing;
#[cfg(test)]
pub(in crate::executor) use query_fixture::{status_query_fixture, QueryDiskEvidence};
#[cfg(feature = "store-test-support")]
pub(crate) mod cli_fixture;
#[cfg(feature = "store-test-support")]
pub(crate) mod prefetch_fixture;
#[cfg(feature = "store-test-support")]
mod replay_fixture;
#[cfg(feature = "store-test-support")]
pub(crate) use replay_fixture::{
    capture_reconnect, capture_run, require_sandbox as require_replay_sandbox, reserve_arrival,
    reserve_failure, seed as seed_replay, seed_deleted, seed_replay_run,
};
#[cfg(feature = "store-test-support")]
pub(crate) mod replay_types {
    pub use super::replay_fixture::{ReplayCleanup, ReplayLog, RunReplayLog};
}
mod staging;
mod streams;
#[cfg(feature = "store-test-support")]
pub(crate) mod watch_fixture;
#[cfg(feature = "store-test-support")]
use durable::attempt_dir_path;
#[cfg(feature = "store-test-support")]
use durable::write_state;
pub(in crate::executor) use durable::{create_first_entry, occupied_families};
#[cfg(test)]
pub(in crate::executor) use durable::{seed_checkpoint_attempt, seed_empty_attempt};
#[cfg(feature = "store-test-support")]
pub(crate) use durable::{write_first_entry_finished_marker, write_first_entry_record};
#[cfg(test)]
use filesystem::FileSystemStateStore;
#[cfg(test)]
pub(in crate::executor) fn assert_definition_mirror_present(
    state: &dyn StateStore,
    expected: bool,
) {
    assert_eq!(
        state
            .try_exists("definition.json")
            .expect("look up editable definition mirror entry"),
        expected
    );
}

#[cfg(test)]
mod faults;
mod history;
#[cfg(test)]
pub(in crate::executor) use faults::{
    block_checkpoint_writes, obstruct, Obstruction, StoredObject,
};
#[cfg(test)]
mod journal_tests;
#[cfg(test)]
mod parallel_fixture;
#[cfg(test)]
mod stream_tests;
#[cfg(test)]
pub(in crate::executor) use parallel_fixture::PreparationCopyBarrier;
#[cfg(test)]
mod terminal_fixture;
#[cfg(test)]
pub(in crate::executor) use terminal_fixture::{
    gate_command_close, observe_terminal, TerminalObservation,
};
#[cfg(test)]
mod attempt_fixture;
#[cfg(test)]
pub(in crate::executor) use attempt_fixture::{
    attempt_keys, copy_attempt, open_attempt, overwrite_checkpoint, seed_attempt,
};

fn validate_namespace_key(key: &str) -> Result<(), contracts::StateError> {
    if key.is_empty()
        || key.starts_with('.')
        || !key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(contracts::StateError::Other(format!(
            "invalid namespace key {key:?}"
        )));
    }
    Ok(())
}

fn encode_registry(registry: HashMap<String, String>) -> Result<Vec<u8>, contracts::StateError> {
    let object: Map<String, Value> = registry
        .into_iter()
        .map(|(key, binding)| (key, Value::String(binding)))
        .collect();
    Ok(serde_json::to_vec(&object)?)
}

#[cfg(test)]
pub(in crate::executor::ownership) fn fixture_family_observations(
    id: &str,
) -> Box<dyn Iterator<Item = FamilyObservation>> {
    backend::family_observations(id).expect("enumerate persisted fixture attempts")
}

/// Private temporary backing for tests, without exposing its concrete type.
#[cfg(test)]
pub(crate) fn temporary_store() -> impl StateStore + Clone + 'static {
    FileSystemStateStore::temporary()
}

/// Keeps a registered test store discoverable by its run ID until dropped.
#[cfg(test)]
pub(in crate::executor) struct TestRegistration {
    _registration: backend::Registration,
}

/// A persisted first attempt for `id`, selected by ID like a real run's.
#[cfg(test)]
pub(in crate::executor) fn persistent_fixture(
    id: &str,
    initial: &Map<String, Value>,
) -> Box<dyn StateStore + Send + Sync> {
    create(id, initial, false).unwrap()
}

/// A temporary backing that run discovery opens under `id` while the
/// registration lives, as if a run with that ID existed.
#[cfg(test)]
pub(in crate::executor) fn registered_temporary_store(
    id: &str,
) -> (std::sync::Arc<dyn StateStore>, TestRegistration) {
    let store = FileSystemStateStore::temporary();
    let registration = TestRegistration {
        _registration: backend::register_store(id, &store),
    };
    (std::sync::Arc::new(store), registration)
}

#[cfg(test)]
pub(in crate::executor) use view_fixtures::{invalid_state_fixture, InvalidStateCase};

#[cfg(test)]
mod view_fixtures {
    use super::*;

    pub(in crate::executor) enum InvalidStateCase {
        BrokenJson,
        Array,
        EmptyObject,
    }

    pub(in crate::executor) fn invalid_state_fixture(case: InvalidStateCase) -> impl Drop {
        let root = crate::config::state_root().join("gr-invalid-state-0001");
        std::fs::create_dir_all(&root).unwrap();
        let bytes = match case {
            InvalidStateCase::BrokenJson => "{broken",
            InvalidStateCase::Array => "[]",
            InvalidStateCase::EmptyObject => "{}",
        };
        std::fs::write(root.join("state.json"), bytes).unwrap();
        // Discovery cannot select malformed checkpoints; use the explicit private root.
        backend::register("view-invalid-state", move |id| {
            (id == "gr-invalid-state")
                .then(|| Ok(Some(FileSystemStateStore::from_path(root.clone()))))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::contracts::{CheckpointWrite, StateError, StateStore};
    use super::*;

    fn blob_mutation_scenario(store: &dyn StateStore) {
        let winner = b"complete\0\xff\n";
        for name in ["../escape", "/absolute", "bad\0name", "nested/../escape"] {
            assert!(store.publish_blob_if_absent(name, b"bad").is_err());
            assert!(store.delete_blob(name).is_err());
            assert!(matches!(store.read_blob(name), Err(StateError::Other(_))));
        }
        store.delete_blob("missing/parent/data").unwrap();
        assert!(store.publish_blob_if_absent("nested/data", winner).unwrap());
        assert!(!store
            .publish_blob_if_absent("nested/data", b"loser")
            .unwrap());
        assert_eq!(store.read_blob("nested/data").unwrap(), winner);
        store.delete_blob("nested/data").unwrap();
        store.delete_blob("nested/data").unwrap();
        assert!(
            matches!(store.read_blob("nested/data"), Err(StateError::Io(error))
            if error.kind() == std::io::ErrorKind::NotFound)
        );
        assert!(store
            .publish_blob_if_absent("nested/data", b"replacement")
            .unwrap());
        assert_eq!(store.read_blob("nested/data").unwrap(), b"replacement");
    }

    #[test]
    fn blob_mutation_contract() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        blob_mutation_scenario(&store);
        assert!(!dir.path().join("missing").exists());
    }

    fn blob_files(root: &Path) -> Vec<PathBuf> {
        fn visit(root: &Path, path: &Path, files: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(path).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    visit(root, &entry.path(), files);
                } else {
                    files.push(entry.path().strip_prefix(root).unwrap().to_path_buf());
                }
            }
        }
        let mut files = Vec::new();
        visit(root, root, &mut files);
        files.sort();
        files
    }

    #[test]
    fn blob_publication_filesystem_failures() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        std::fs::create_dir(dir.path().join("nested")).unwrap();
        std::fs::write(dir.path().join("nested/data"), b"seed").unwrap();
        assert!(store
            .publish_blob_if_absent("nested/data/child", b"bad")
            .is_err());
        assert!(store
            .publish_blob_if_absent("nested/missing/", b"bad")
            .is_err());
        assert_eq!(
            std::fs::read(dir.path().join("nested/data")).unwrap(),
            b"seed"
        );
        assert_eq!(blob_files(dir.path()), vec![PathBuf::from("nested/data")]);
        assert!(store.delete_blob("nested").is_err());
    }

    fn checkpoint_replace_scenario(store: &dyn StateStore, sibling: &dyn StateStore) {
        let snapshot = store.read_checkpoint().expect("read initial checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode initial checkpoint");
        candidate.insert("nested".into(), serde_json::json!({"left": 1, "right": 2}));
        candidate.insert("sibling".into(), Value::Bool(true));
        let bytes = serde_json::to_vec(&candidate).expect("encode initial checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("seed replacement scenario"),
            CheckpointWrite::Applied
        );
        let first = store.read_checkpoint().unwrap();
        let stale = store.read_checkpoint().unwrap();
        assert_eq!(first.bytes(), stale.bytes());
        assert!(store.replace_checkpoint(first.version(), b"[]").is_err());
        assert_eq!(store.read_checkpoint().unwrap().bytes(), first.bytes());
        let mut changed = first.decode_object().unwrap();
        changed.get_mut("nested").unwrap()["left"] = Value::from(3);
        let bytes = serde_json::to_vec(&changed).unwrap();
        assert_eq!(
            sibling.replace_checkpoint(first.version(), &bytes).unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(
            store
                .replace_checkpoint(stale.version(), stale.bytes())
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(store.read_checkpoint().unwrap().bytes(), bytes);

        let fresh = store.read_checkpoint().unwrap();
        let mut merged = fresh.decode_object().unwrap();
        merged.get_mut("nested").unwrap()["third"] = Value::from(4);
        assert_eq!(
            store
                .replace_checkpoint(fresh.version(), &serde_json::to_vec(&merged).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
        let saved = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(
            saved["nested"],
            serde_json::json!({"left": 3, "right": 2, "third": 4})
        );
        assert_eq!(saved["sibling"], Value::Bool(true));

        // Byte identity intentionally permits ABA when exactly the same bytes return.
        let current = store.read_checkpoint().unwrap();
        assert_eq!(
            store
                .replace_checkpoint(current.version(), stale.bytes())
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(
            store
                .replace_checkpoint(stale.version(), stale.bytes())
                .unwrap(),
            CheckpointWrite::Applied
        );
    }

    #[test]
    fn checkpoint_replace_contract() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("state.json"), b"{}").unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let sibling = FileSystemStateStore::from_path(dir.path().to_path_buf());
        checkpoint_replace_scenario(&store, &sibling);
    }

    #[test]
    fn checkpoint_replace_filesystem_fault_table() {
        use super::durable::{with_replace_fault, ReplaceFault};
        for (fault, published) in [
            (ReplaceFault::BeforeRename, false),
            (ReplaceFault::BeforeDirectorySync, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("state.json");
            std::fs::write(&path, b"{\"old\":true}").unwrap();
            let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
            let old = store.read_checkpoint().unwrap();
            let replacement = b"{\"new\":true}";
            let result = with_replace_fault(fault, || {
                store.replace_checkpoint(old.version(), replacement)
            });
            assert!(result.is_err(), "{fault:?}");
            let expected: &[u8] = if published { replacement } else { old.bytes() };
            let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
            assert_eq!(
                reopened.read_checkpoint().unwrap().bytes(),
                expected,
                "{fault:?}"
            );
            let visible = store.read_checkpoint().unwrap();
            assert_eq!(
                store
                    .replace_checkpoint(visible.version(), replacement)
                    .unwrap(),
                CheckpointWrite::Applied
            );
        }
    }
}

#[cfg(test)]
#[path = "state/replacement_tests.rs"]
mod replacement_tests;

#[cfg(test)]
mod native_storage_tests {
    use super::contracts::{CheckpointReplacement, ReservedBlob};
    use super::*;

    #[tokio::test]
    async fn accounting_cleanup_only_removes_owned_random_temps() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        std::fs::write(&state, b"{}").unwrap();
        std::fs::write(dir.path().join("usage_checkpoint.json"), b"checkpoint").unwrap();
        std::fs::write(dir.path().join("token_usage.jsonl"), b"old rows").unwrap();
        let orphans = ["state", "usage_checkpoint", "token_usage"].map(|stem| {
            let path = dir
                .path()
                .join(format!("{stem}.0123456789abcdef01234567.tmp"));
            std::fs::write(&path, b"orphan").unwrap();
            path
        });
        let lookalikes = [
            "state.manual.tmp",
            "state.0123456789abcdef0123456g.tmp",
            "state.extra.0123456789abcdef01234567.tmp",
            "token_usage.0123456789abcdef0123456.tmp",
            "notes.0123456789abcdef01234567.tmp",
        ];
        for name in lookalikes {
            std::fs::write(dir.path().join(name), b"keep").unwrap();
        }
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let stale = store.read_checkpoint().unwrap();
        std::fs::write(&state, br#"{"new":true}"#).unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_replacements(
                    stale.version().clone(),
                    b"{}".to_vec(),
                    vec![CheckpointReplacement::new(
                        ReservedBlob::USAGE_ROWS,
                        b"rows".to_vec()
                    )],
                )
                .await
                .unwrap(),
            contracts::CheckpointWrite::Conflict
        );
        assert_eq!(std::fs::read(&state).unwrap(), br#"{"new":true}"#);
        assert_eq!(
            store.read_blob("usage_checkpoint.json").unwrap(),
            b"checkpoint"
        );
        assert_eq!(store.read_blob("token_usage.jsonl").unwrap(), b"old rows");
        for orphan in &orphans {
            assert_eq!(std::fs::read(orphan).unwrap(), b"orphan");
        }
        let current = store.read_checkpoint().unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_replacements(
                    current.version().clone(),
                    b"{}".to_vec(),
                    vec![CheckpointReplacement::new(
                        ReservedBlob::USAGE_ROWS,
                        b"rows".to_vec()
                    )],
                )
                .await
                .unwrap(),
            contracts::CheckpointWrite::Applied
        );
        assert_eq!(std::fs::read(&state).unwrap(), b"{}");
        assert_eq!(store.read_blob("token_usage.jsonl").unwrap(), b"rows");
        assert_eq!(
            store.read_blob("usage_checkpoint.json").unwrap(),
            b"checkpoint"
        );
        assert!(orphans.iter().all(|path| !path.exists()));
        for name in lookalikes {
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), b"keep");
        }
    }
}
