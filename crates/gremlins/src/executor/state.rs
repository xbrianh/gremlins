//! Storage through an ownership-private Namespace and public StateStore.
//! Only Gremlin can acquire namespace handles. Gremlin owns attempt-key conventions
//! and selection; other executor modules acquire attempts only through Gremlin
//! under the run's ID lock.
//!
//! Consumers use the [`contracts`] types; filesystem roots, locks and file I/O stay
//! within state. State admits literal physical keys from a nonempty ASCII
//! alphanumeric, `_`, `-`, `.` allowlist, reserving leading dots for hidden
//! entries, and interprets no hierarchy. It enumerates physical observations and
//! creates stores; run selection and every checkpoint field's meaning belong to
//! Gremlin.
//!
//! `namespace` lists, opens, creates and deletes attempts. `filesystem`
//! implements [`contracts::StateStore`] over `durable` persistence primitives and
//! `artifacts` key-addressed payload operations. Domain owners supply ordinary
//! blob and stream names; state owns checkpoint and reserved history storage.

#[cfg(test)]
use std::path::{Path, PathBuf};

#[cfg(any(test, feature = "store-test-support"))]
use serde_json::{Map, Value};

mod namespace;
pub(in crate::executor::ownership) use namespace::{CreateError, Namespace};
mod blob_names;
mod uri;
pub(in crate::executor) use blob_names::checkpoint_entry_present;
#[cfg(test)]
pub(in crate::executor) use blob_names::delete_checkpoint;
pub use uri::{Uri, UriError};
pub mod contracts;
#[cfg(any(test, feature = "store-test-support"))]
mod marker_fixture;
#[cfg(any(test, feature = "store-test-support"))]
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
mod streams;
#[cfg(feature = "store-test-support")]
pub(crate) mod watch_fixture;
#[cfg(feature = "store-test-support")]
use durable::attempt_dir_path;
#[cfg(feature = "store-test-support")]
use durable::write_state;

#[cfg(test)]
pub(in crate::executor) use durable::{seed_checkpoint_attempt, seed_empty_attempt};
#[cfg(feature = "store-test-support")]
pub(crate) use durable::{write_first_entry_finished_marker, write_first_entry_record};
#[cfg(test)]
use filesystem::FileSystemStateStore;
#[cfg(test)]
pub(in crate::executor) async fn assert_definition_mirror_present(
    state: &dyn StateStore,
    name: &str,
    expected: bool,
) {
    assert_eq!(
        state
            .exists(name)
            .await
            .expect("look up editable definition mirror entry"),
        expected
    );
}

#[cfg(test)]
mod faults;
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
    copy_attempt, open_attempt, overwrite_checkpoint, seed_attempt,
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

/// Private temporary backing for tests, without exposing its concrete type.
#[cfg(test)]
pub(crate) fn temporary_store() -> impl StateStore + Clone + 'static {
    FileSystemStateStore::temporary()
}

#[cfg(test)]
pub(crate) fn shared_temporary_store() -> std::sync::Arc<dyn StateStore> {
    std::sync::Arc::new(FileSystemStateStore::temporary())
}

#[cfg(test)]
pub(crate) fn shared_store_from_path(
    directory: PathBuf,
    initial_checkpoint: Option<Map<String, Value>>,
) -> std::sync::Arc<dyn StateStore> {
    if let Some(checkpoint) = initial_checkpoint {
        let bytes = serde_json::to_vec(&checkpoint).expect("serialize initial fixture checkpoint");
        std::fs::write(directory.join("state.json"), bytes)
            .expect("seed initial fixture checkpoint");
    }
    std::sync::Arc::new(FileSystemStateStore::from_path(directory))
}

/// A persisted first attempt for `id`, selected by ID like a real run's.
#[cfg(any(test, feature = "store-test-support"))]
pub(in crate::executor) async fn persistent_fixture(
    id: &str,
    initial: &Map<String, Value>,
) -> Box<dyn StateStore + Send + Sync> {
    Namespace::new(crate::config::state_root())
        .create(&format!("{id}-0001"), initial)
        .await
        .unwrap()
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
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        Cleanup(root)
    }
}

#[cfg(test)]
mod tests {
    use super::contracts::{CheckpointWrite, StateError, StateStore};
    use super::*;

    async fn blob_mutation_scenario(store: &dyn StateStore) {
        let winner = b"complete\0\xff\n";
        for name in ["../escape", "/absolute", "bad\0name", "nested/../escape"] {
            assert!(store
                .publish_blob_if_absent(name, b"bad".to_vec())
                .await
                .is_err());
            assert!(store.delete_blob(name).await.is_err());
            assert!(matches!(
                store.read_blob(name).await,
                Err(StateError::Other(_))
            ));
        }
        store.delete_blob("missing/parent/data").await.unwrap();
        assert!(store
            .publish_blob_if_absent("nested/data", winner.to_vec())
            .await
            .unwrap());
        assert!(!store
            .publish_blob_if_absent("nested/data", b"loser".to_vec())
            .await
            .unwrap());
        assert_eq!(store.read_blob("nested/data").await.unwrap(), winner);
        store.delete_blob("nested/data").await.unwrap();
        store.delete_blob("nested/data").await.unwrap();
        assert!(
            matches!(store.read_blob("nested/data").await, Err(StateError::Io(error))
            if error.kind() == std::io::ErrorKind::NotFound)
        );
        assert!(store
            .publish_blob_if_absent("nested/data", b"replacement".to_vec())
            .await
            .unwrap());
        assert_eq!(
            store.read_blob("nested/data").await.unwrap(),
            b"replacement"
        );
    }

    #[tokio::test]
    async fn blob_mutation_contract() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        blob_mutation_scenario(&store).await;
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

    #[tokio::test]
    async fn blob_publication_filesystem_failures() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        std::fs::create_dir(dir.path().join("nested")).unwrap();
        std::fs::write(dir.path().join("nested/data"), b"seed").unwrap();
        assert!(store
            .publish_blob_if_absent("nested/data/child", b"bad".to_vec())
            .await
            .is_err());
        assert!(store
            .publish_blob_if_absent("nested/missing/", b"bad".to_vec())
            .await
            .is_err());
        assert_eq!(
            std::fs::read(dir.path().join("nested/data")).unwrap(),
            b"seed"
        );
        assert_eq!(blob_files(dir.path()), vec![PathBuf::from("nested/data")]);
        assert!(store.delete_blob("nested").await.is_err());
    }

    async fn checkpoint_replace_scenario(store: &dyn StateStore, sibling: &dyn StateStore) {
        let snapshot = store
            .read_checkpoint()
            .await
            .expect("read initial checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode initial checkpoint");
        candidate.insert("nested".into(), serde_json::json!({"left": 1, "right": 2}));
        candidate.insert("sibling".into(), Value::Bool(true));
        let bytes = serde_json::to_vec(&candidate).expect("encode initial checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version().clone(), bytes.clone())
                .await
                .expect("seed replacement scenario"),
            CheckpointWrite::Applied
        );
        let first = store.read_checkpoint().await.unwrap();
        let stale = store.read_checkpoint().await.unwrap();
        assert_eq!(first.bytes(), stale.bytes());
        assert!(store
            .replace_checkpoint(first.version().clone(), b"[]".to_vec())
            .await
            .is_err());
        assert_eq!(
            store.read_checkpoint().await.unwrap().bytes(),
            first.bytes()
        );
        let mut changed = first.decode_object().unwrap();
        changed.get_mut("nested").unwrap()["left"] = Value::from(3);
        let bytes = serde_json::to_vec(&changed).unwrap();
        assert_eq!(
            sibling
                .replace_checkpoint(first.version().clone(), bytes.clone())
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(
            store
                .replace_checkpoint(stale.version().clone(), (stale.bytes()).to_vec())
                .await
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(store.read_checkpoint().await.unwrap().bytes(), bytes);

        let fresh = store.read_checkpoint().await.unwrap();
        let mut merged = fresh.decode_object().unwrap();
        merged.get_mut("nested").unwrap()["third"] = Value::from(4);
        assert_eq!(
            store
                .replace_checkpoint(
                    fresh.version().clone(),
                    serde_json::to_vec(&merged).unwrap()
                )
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        let saved = store
            .read_checkpoint()
            .await
            .unwrap()
            .decode_object()
            .unwrap();
        assert_eq!(
            saved["nested"],
            serde_json::json!({"left": 3, "right": 2, "third": 4})
        );
        assert_eq!(saved["sibling"], Value::Bool(true));

        // Byte identity intentionally permits ABA when exactly the same bytes return.
        let current = store.read_checkpoint().await.unwrap();
        assert_eq!(
            store
                .replace_checkpoint(current.version().clone(), (stale.bytes()).to_vec())
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(
            store
                .replace_checkpoint(stale.version().clone(), (stale.bytes()).to_vec())
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
    }

    #[tokio::test]
    async fn checkpoint_replace_contract() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("state.json"), b"{}").unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let sibling = FileSystemStateStore::from_path(dir.path().to_path_buf());
        checkpoint_replace_scenario(&store, &sibling).await;
    }

    #[tokio::test]
    async fn checkpoint_replacement_filesystem_fault_table() {
        use super::durable::{with_replace_fault, ReplaceFault};
        for (fault, published) in [
            (ReplaceFault::BeforeRename, false),
            (ReplaceFault::BeforeDirectorySync, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("state.json");
            std::fs::write(&path, b"{\"old\":true}").unwrap();
            let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
            let old = store.read_checkpoint().await.unwrap();
            let replacement = b"{\"new\":true}";
            let result = with_replace_fault(dir.path(), fault, async {
                store
                    .replace_checkpoint(old.version().clone(), replacement.to_vec())
                    .await
            })
            .await;
            assert!(result.is_err(), "{fault:?}");
            let expected: &[u8] = if published { replacement } else { old.bytes() };
            let reopened = FileSystemStateStore::from_path(dir.path().to_path_buf());
            assert_eq!(
                reopened.read_checkpoint().await.unwrap().bytes(),
                expected,
                "{fault:?}"
            );
            let visible = store.read_checkpoint().await.unwrap();
            assert_eq!(
                store
                    .replace_checkpoint(visible.version().clone(), replacement.to_vec())
                    .await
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
    use super::contracts::CheckpointReplacement;
    use super::*;

    const SUMMARY: &str = "summary.json";
    const ROWS: &str = "rows.jsonl";

    #[tokio::test]
    async fn accounting_cleanup_only_removes_owned_random_temps() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state.json");
        std::fs::write(&state, b"{}").unwrap();
        std::fs::write(dir.path().join(SUMMARY), b"checkpoint").unwrap();
        std::fs::write(dir.path().join(ROWS), b"old rows").unwrap();
        let orphans = ["state.json", SUMMARY, ROWS].map(|name| {
            let path = dir.path().join(format!(
                ".blob_..replace.{name}.0123456789abcdef01234567.tmp"
            ));
            std::fs::write(&path, b"orphan").unwrap();
            path
        });
        let other_extension = dir
            .path()
            .join(".blob_..replace.state.jsonl.0123456789abcdef01234567.tmp");
        std::fs::write(&other_extension, b"keep private orphan").unwrap();
        let lookalikes = [
            "state.0123456789abcdef01234567.tmp",
            "state.manual.tmp",
            "state.0123456789abcdef0123456g.tmp",
            "state.extra.0123456789abcdef01234567.tmp",
            "rows.0123456789abcdef0123456.tmp",
            "notes.0123456789abcdef01234567.tmp",
        ];
        for name in lookalikes {
            std::fs::write(dir.path().join(name), b"keep").unwrap();
        }
        let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
        let stale = store.read_checkpoint().await.unwrap();
        std::fs::write(&state, br#"{"new":true}"#).unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_replacements(
                    stale.version().clone(),
                    b"{}".to_vec(),
                    vec![CheckpointReplacement::new(ROWS, b"rows".to_vec())],
                )
                .await
                .unwrap(),
            contracts::CheckpointWrite::Conflict
        );
        assert_eq!(std::fs::read(&state).unwrap(), br#"{"new":true}"#);
        assert_eq!(store.read_blob(SUMMARY).await.unwrap(), b"checkpoint");
        assert_eq!(store.read_blob(ROWS).await.unwrap(), b"old rows");
        for orphan in &orphans {
            assert_eq!(std::fs::read(orphan).unwrap(), b"orphan");
        }
        let current = store.read_checkpoint().await.unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_replacements(
                    current.version().clone(),
                    b"{}".to_vec(),
                    vec![CheckpointReplacement::new(ROWS, b"rows".to_vec())],
                )
                .await
                .unwrap(),
            contracts::CheckpointWrite::Applied
        );
        assert_eq!(std::fs::read(&state).unwrap(), b"{}");
        assert_eq!(store.read_blob(ROWS).await.unwrap(), b"rows");
        assert_eq!(store.read_blob(SUMMARY).await.unwrap(), b"checkpoint");
        assert!(!orphans[0].exists());
        assert_eq!(std::fs::read(&orphans[1]).unwrap(), b"orphan");
        assert!(!orphans[2].exists());
        assert_eq!(
            std::fs::read(other_extension).unwrap(),
            b"keep private orphan"
        );
        for name in lookalikes {
            assert_eq!(store.read_blob(name).await.unwrap(), b"keep");
        }
    }
}
