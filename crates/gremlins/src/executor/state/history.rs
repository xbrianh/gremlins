//! Physical allocation of opaque reserved stream slots.
use super::contracts::{ReservedStream, StateError};

const JOURNAL: &str = "progress-history.jsonl";

pub(super) const JOURNAL_SLOT: ReservedStream = ReservedStream::SLOT_0;

pub(super) fn journal_name(slot: ReservedStream) -> Result<&'static str, StateError> {
    if slot == JOURNAL_SLOT {
        Ok(JOURNAL)
    } else {
        Err(StateError::Other("unknown reserved stream".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::super::contracts::{PreparedNamespace, StateStore};
    use super::*;
    use crate::executor::gremlin::{prepare_history_append, read_planning_state};
    use serde_json::{json, Map};

    #[test]
    fn ignores_and_replaces_uncommitted_suffix() {
        use super::super::contracts::{CheckpointWrite, StateStore};
        use super::super::durable::{with_replace_fault, ReplaceFault};
        use super::super::filesystem::FileSystemStateStore;
        for fault in [
            ReplaceFault::DuringAppend,
            ReplaceFault::AfterAppendDirectorySync,
            ReplaceFault::BeforeRename,
            ReplaceFault::BeforeDirectorySync,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("state.json");
            std::fs::write(&path, b"{}").unwrap();
            let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
            let initial = store.read_checkpoint().unwrap();
            let mut candidate = Map::new();
            let first = json!({"cursor":{"name":"first"},"outputs":{}});
            let predecessor = prepare_history_append(&mut candidate, &first).unwrap();
            assert_eq!(
                store
                    .replace_checkpoint_with_append(
                        initial.version(),
                        &serde_json::to_vec(&candidate).unwrap(),
                        &predecessor,
                    )
                    .unwrap(),
                CheckpointWrite::Applied
            );
            let old = store.read_checkpoint().unwrap();
            let prefix = std::fs::read(path.with_file_name(JOURNAL)).unwrap();
            assert!(!prefix.is_empty());
            let entry = json!({"cursor":{"name":"failed-successor"},"outputs":{}});
            let append = prepare_history_append(&mut candidate, &entry).unwrap();
            let replacement = serde_json::to_vec(&candidate).unwrap();
            assert!(
                with_replace_fault(fault, || store.replace_checkpoint_with_append(
                    old.version(),
                    &replacement,
                    &append
                ))
                .is_err()
            );
            drop(store);
            let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
            let raw = store.read_blob(JOURNAL).unwrap();
            assert!(raw.starts_with(&prefix));
            let suffix = &raw[prefix.len()..];
            if fault == ReplaceFault::DuringAppend {
                assert!(!suffix.is_empty());
                assert!(suffix.len() < append.suffix().len());
                assert!(append.suffix().starts_with(suffix));
            } else {
                assert_eq!(suffix, append.suffix());
            }
            let visible = store.read_checkpoint().unwrap();
            let replayed = read_planning_state(&store).unwrap();
            if fault == ReplaceFault::BeforeDirectorySync {
                assert_eq!(visible.bytes(), replacement);
                let state = read_planning_state(&store).unwrap();
                assert_eq!(state["progress_history"], json!([first, entry]));
            } else {
                assert_eq!(visible.bytes(), old.bytes());
                assert_eq!(replayed["progress_history"], json!([first]));
                // Retry with different bytes, so neither partial nor full failed
                // suffix can accidentally satisfy the assertion.
                candidate = old.decode_object().unwrap();
                let retry = json!({"cursor":{"name":"retry"},"outputs":{}});
                let retry_append = prepare_history_append(&mut candidate, &retry).unwrap();
                let retry_replacement = serde_json::to_vec(&candidate).unwrap();
                assert_eq!(
                    store
                        .replace_checkpoint_with_append(
                            old.version(),
                            &retry_replacement,
                            &retry_append
                        )
                        .unwrap(),
                    CheckpointWrite::Applied
                );
                assert_eq!(
                    std::fs::read(path.with_file_name(JOURNAL)).unwrap(),
                    [prefix.as_slice(), retry_append.suffix()].concat()
                );
                let recovered = read_planning_state(&store).unwrap();
                assert_eq!(recovered["progress_history"], json!([first, retry]));
            }
            let before = std::fs::read(path.with_file_name(JOURNAL)).unwrap();
            assert_eq!(
                store
                    .replace_checkpoint_with_append(old.version(), &replacement, &append)
                    .unwrap(),
                CheckpointWrite::Conflict
            );
            assert_eq!(std::fs::read(path.with_file_name(JOURNAL)).unwrap(), before);
        }
    }

    #[test]
    fn publication_history_does_not_grow_state_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            super::super::filesystem::FileSystemStateStore::from_path(dir.path().to_path_buf());
        let mut state = Map::new();
        store
            .begin_initialization()
            .unwrap()
            .install(&serde_json::to_vec(&state).unwrap())
            .unwrap();
        for iteration in 0..1000 {
            let snapshot = store.read_checkpoint().unwrap();
            let append = prepare_history_append(&mut state, &json!({"cursor":{"name":"loop","iteration":iteration},"outputs":{format!("artifact://{iteration}"):"binding"}})).unwrap();
            assert_eq!(
                store
                    .replace_checkpoint_with_append(
                        snapshot.version(),
                        &serde_json::to_vec(&state).unwrap(),
                        &append,
                    )
                    .unwrap(),
                super::super::contracts::CheckpointWrite::Applied
            );
        }
        assert!(serde_json::to_vec(&state).unwrap().len() < 100);
        state = read_planning_state(&store).unwrap();
        assert_eq!(state["progress_history"].as_array().unwrap().len(), 1000);
    }
}
