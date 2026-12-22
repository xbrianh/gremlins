//! Append-only publication provenance with a rename-atomic state checkpoint.
//!
//! Writers hold the state lock, sync an entry, then publish its byte boundary in
//! state.json. A crash before the state rename leaves an ignored suffix, which
//! the next writer truncates. Readers only consume the committed prefix.
use std::io::Read;
use std::path::Path;

use serde_json::{Map, Value};

use super::contracts::{CheckpointAppend, LockedNamespace, ReservedStream, StateError, StateStore};

const CHECKPOINT: &str = "progress_history_bytes";
const JOURNAL: &str = "progress-history.jsonl";

pub(super) const JOURNAL_SLOT: ReservedStream = ReservedStream::SLOT_0;

pub(super) fn journal_name(slot: ReservedStream) -> Result<&'static str, StateError> {
    if slot == JOURNAL_SLOT {
        Ok(JOURNAL)
    } else {
        Err(StateError::Other("unknown reserved stream".into()))
    }
}

pub(in crate::executor) fn prepare(
    state: &mut Map<String, Value>,
    entry: &Value,
) -> Result<CheckpointAppend, StateError> {
    let committed = match state.get(CHECKPOINT) {
        None => 0,
        Some(value) => value
            .as_u64()
            .ok_or_else(|| StateError::Other("invalid progress history checkpoint".into()))?,
    };
    let mut bytes = serde_json::to_vec(entry)?;
    bytes.push(b'\n');
    let append = CheckpointAppend::new(JOURNAL_SLOT, committed, bytes);
    state.insert(CHECKPOINT.into(), append.checked_end()?.into());
    Ok(append)
}

#[cfg(test)]
std::thread_local! {
    pub(super) static REPLAYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn boundary(state: &Map<String, Value>) -> Result<Option<u64>, StateError> {
    state
        .get(CHECKPOINT)
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| StateError::Other("invalid progress history checkpoint".into()))
        })
        .transpose()
}

/// Read a full planning projection from one checkpoint's committed history.
pub(in crate::executor) fn read_planning_state(
    store: &dyn StateStore,
) -> Result<Map<String, Value>, StateError> {
    planning_projection(store, &store.read_checkpoint()?)
}

pub(in crate::executor) fn planning_projection(
    store: &dyn StateStore,
    snapshot: &super::contracts::CheckpointSnapshot,
) -> Result<Map<String, Value>, StateError> {
    let mut state = snapshot.decode_object()?;
    if let Some(committed) = boundary(&state)? {
        let bytes = if committed == 0 {
            Vec::new()
        } else {
            store.read_stream(JOURNAL, 0..committed)?.bytes
        };
        materialize_bytes(&mut state, &bytes)?;
    }
    Ok(state)
}

/// Materialize only the committed prefix of one protected source observation.
pub(in crate::executor) fn locked_planning_projection(
    namespace: &mut dyn LockedNamespace,
) -> Result<Map<String, Value>, StateError> {
    let snapshot = namespace.read_checkpoint()?;
    let mut state = snapshot.decode_object()?;
    if let Some(committed) = boundary(&state)? {
        let bytes = if committed == 0 {
            Vec::new()
        } else {
            namespace.read_prefix(JOURNAL_SLOT, committed)?
        };
        materialize_bytes(&mut state, &bytes)?;
    }
    Ok(state)
}

pub(super) fn materialize(
    state_file: &Path,
    state: &mut Map<String, Value>,
) -> Result<(), StateError> {
    let Some(committed) = boundary(state)? else {
        return Ok(());
    };
    #[cfg(test)]
    REPLAYS.set(REPLAYS.get() + 1);
    let mut bytes = Vec::new();
    if committed > 0 {
        std::fs::File::open(state_file.with_file_name(JOURNAL))?
            .take(committed)
            .read_to_end(&mut bytes)?;
    }
    materialize_bytes(state, &bytes)
}

pub(super) fn suppress_failed_replay(state: &mut Map<String, Value>) {
    state.remove(CHECKPOINT);
    state.remove("progress_history");
    state.remove("progress_history_complete");
}

pub(super) fn materialize_bytes(
    state: &mut Map<String, Value>,
    bytes: &[u8],
) -> Result<(), StateError> {
    let Some(committed) = boundary(state)? else {
        return Ok(());
    };
    let length = usize::try_from(committed)
        .map_err(|_| StateError::Other("progress history boundary overflow".into()))?;
    if bytes.len() < length {
        return Err(StateError::Other(
            "truncated progress history journal".into(),
        ));
    }
    let bytes = &bytes[..length];
    let mut candidate = state.clone();
    candidate.remove(CHECKPOINT);
    if !bytes.is_empty() {
        let records = bytes
            .strip_suffix(b"\n")
            .ok_or_else(|| StateError::Other("incomplete progress history entry".into()))?;
        for line in records.split(|byte| *byte == b'\n') {
            let entry: Value = serde_json::from_slice(line)?;
            if !entry.get("cursor").is_some_and(Value::is_object)
                || !entry.get("outputs").is_some_and(Value::is_object)
            {
                return Err(StateError::Other("invalid progress history entry".into()));
            }
            apply_history_entry(&mut candidate, entry)?;
        }
    }
    *state = candidate;
    Ok(())
}

fn occurrence_key(cursor: &Value) -> Vec<(String, Option<u64>)> {
    let mut key = Vec::new();
    let mut frame = cursor;
    while let Some(name) = frame.get("name").and_then(Value::as_str) {
        // The leaf's iteration supersedes earlier structural observations;
        // ancestor iterations identify the enclosing repeat occurrence.
        key.push((name.to_owned(), None));
        let Some(child) = frame.get("child") else {
            break;
        };
        key.last_mut().unwrap().1 = frame.get("iteration").and_then(Value::as_u64);
        frame = child;
    }
    key
}

fn apply_history_entry(state: &mut Map<String, Value>, entry: Value) -> Result<(), StateError> {
    let history = state
        .entry("progress_history")
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or_else(|| StateError::Other("invalid progress history".into()))?;
    let key = occurrence_key(&entry["cursor"]);
    if entry["outputs"].as_object().is_some_and(Map::is_empty) {
        history.retain(|previous| {
            !previous
                .get("outputs")
                .and_then(Value::as_object)
                .is_some_and(Map::is_empty)
                || occurrence_key(&previous["cursor"]) != key
        });
    }
    history.push(entry);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn repeated_admission_has_bounded_structural_history() {
        let mut state = Map::new();
        let mut journal = Vec::<u8>::new();
        for iteration in 1..=1000 {
            state.insert(
                "cursor".into(),
                json!({"name":"loop","type":"sequence",
                "iteration":iteration,"child_index":0}),
            );
            let entry = json!({"cursor": state["cursor"], "outputs": {}});
            for _ in 0..2 {
                let append = prepare(&mut state, &entry).unwrap();
                journal.extend_from_slice(append.suffix());
            }
        }
        materialize_bytes(&mut state, &journal).unwrap();
        let history = state["progress_history"].as_array().unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0]["cursor"]["iteration"], 1000);
    }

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
            let predecessor = prepare(&mut candidate, &first).unwrap();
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
            let append = prepare(&mut candidate, &entry).unwrap();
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
            let mut replayed = visible.decode_object().unwrap();
            materialize(&path, &mut replayed).unwrap();
            if fault == ReplaceFault::BeforeDirectorySync {
                assert_eq!(visible.bytes(), replacement);
                let mut state = visible.decode_object().unwrap();
                materialize(&path, &mut state).unwrap();
                assert_eq!(state["progress_history"], json!([first, entry]));
            } else {
                assert_eq!(visible.bytes(), old.bytes());
                assert_eq!(replayed["progress_history"], json!([first]));
                // Retry with different bytes, so neither partial nor full failed
                // suffix can accidentally satisfy the assertion.
                candidate = old.decode_object().unwrap();
                let retry = json!({"cursor":{"name":"retry"},"outputs":{}});
                let retry_append = prepare(&mut candidate, &retry).unwrap();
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
                let mut recovered = store.read_checkpoint().unwrap().decode_object().unwrap();
                materialize(&path, &mut recovered).unwrap();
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
        let path = dir.path().join("state.json");
        let store =
            super::super::filesystem::FileSystemStateStore::from_path(dir.path().to_path_buf());
        let mut state = Map::new();
        store.write_state(&state).unwrap();
        for iteration in 0..1000 {
            let snapshot = store.read_checkpoint().unwrap();
            let append = prepare(&mut state, &json!({"cursor":{"name":"loop","iteration":iteration},"outputs":{format!("artifact://{iteration}"):"binding"}})).unwrap();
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
        materialize(&path, &mut state).unwrap();
        assert_eq!(state["progress_history"].as_array().unwrap().len(), 1000);
    }
}
