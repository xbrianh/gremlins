//! Append-only publication provenance with a rename-atomic state checkpoint.
//!
//! Writers hold the state lock, sync an entry, then publish its byte boundary in
//! state.json. A crash before the state rename leaves an ignored suffix, which
//! the next writer truncates. Readers only consume the committed prefix.
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use serde_json::{Map, Value};

use super::contracts::StateError;

const CHECKPOINT: &str = "progress_history_bytes";
const JOURNAL: &str = "progress-history.jsonl";

pub(super) fn append(
    state_file: &Path,
    state: &mut Map<String, Value>,
    entry: &Value,
) -> Result<(), StateError> {
    let committed = state.get(CHECKPOINT).and_then(Value::as_u64).unwrap_or(0);
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(state_file.with_file_name(JOURNAL))?;
    if file.metadata()?.len() < committed {
        return Err(StateError::Other(
            "truncated progress history journal".into(),
        ));
    }
    file.set_len(committed)?;
    file.seek(SeekFrom::Start(committed))?;
    let mut bytes = serde_json::to_vec(entry)?;
    bytes.push(b'\n');
    file.write_all(&bytes)?;
    crate::core::durable::sync(&file)?;
    // Persist the new directory entry before the checkpoint can reference it.
    crate::core::durable::sync(&std::fs::File::open(state_file.parent().unwrap())?)?;
    state.insert(CHECKPOINT.into(), (committed + bytes.len() as u64).into());
    Ok(())
}

#[cfg(test)]
std::thread_local! {
    pub(super) static REPLAYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn materialize(
    state_file: &Path,
    state: &mut Map<String, Value>,
) -> Result<(), StateError> {
    let Some(committed) = state.remove(CHECKPOINT) else {
        return Ok(());
    };
    #[cfg(test)]
    REPLAYS.set(REPLAYS.get() + 1);
    let committed = committed
        .as_u64()
        .ok_or_else(|| StateError::Other("invalid progress history checkpoint".into()))?;
    let mut bytes = Vec::new();
    std::fs::File::open(state_file.with_file_name(JOURNAL))?
        .take(committed)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 != committed {
        return Err(StateError::Other(
            "truncated progress history journal".into(),
        ));
    }
    for line in bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        let entry = serde_json::from_slice(line)?;
        super::progress::apply_history_entry(state, entry)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ignores_and_replaces_uncommitted_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut state = Map::new();
        let first = json!({"cursor":{"name":"first"},"outputs":{"artifact://first":"binding"}});
        append(&path, &mut state, &first).unwrap();
        let checkpoint = state.clone();
        append(
            &path,
            &mut state,
            &json!({"cursor":{"name":"aborted"},"outputs":{}}),
        )
        .unwrap();
        let mut visible = checkpoint.clone();
        materialize(&path, &mut visible).unwrap();
        assert_eq!(visible["progress_history"], json!([first]));
        let mut recovered = checkpoint;
        let next = json!({"cursor":{"name":"next"},"outputs":{}});
        append(&path, &mut recovered, &next).unwrap();
        materialize(&path, &mut recovered).unwrap();
        assert_eq!(recovered["progress_history"], json!([first, next]));
    }

    #[test]
    fn publication_history_does_not_grow_state_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let mut state = Map::new();
        for iteration in 0..1000 {
            append(&path, &mut state, &json!({"cursor":{"name":"loop","iteration":iteration},"outputs":{format!("artifact://{iteration}"):"binding"}})).unwrap();
        }
        assert!(serde_json::to_vec(&state).unwrap().len() < 100);
        materialize(&path, &mut state).unwrap();
        assert_eq!(state["progress_history"].as_array().unwrap().len(), 1000);
    }
}
