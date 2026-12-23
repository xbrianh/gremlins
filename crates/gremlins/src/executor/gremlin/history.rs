//! Gremlin-owned progress encoding, checked planning and observer reconstruction.
use serde_json::{Map, Value};

use crate::executor::state::contracts::{
    CheckpointAppend, CheckpointObservation, CheckpointSnapshot, LockedNamespace, ReservedStream,
    StateError, StateStore,
};

const CHECKPOINT: &str = "progress_history_bytes";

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
    let append = CheckpointAppend::new(ReservedStream::SLOT_0, committed, bytes);
    state.insert(CHECKPOINT.into(), append.checked_end()?.into());
    Ok(append)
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

/// Keep the exact raw checkpoint together with its complete planning projection.
pub(in crate::executor) fn read_planning_pair(
    store: &dyn StateStore,
) -> Result<(CheckpointSnapshot, Map<String, Value>), StateError> {
    let (snapshot, mut state, bytes) = {
        let observation = store.observe_checkpoint()?;
        let snapshot = observation.checkpoint().clone();
        let state = snapshot.decode_object()?;
        let bytes = match replay_boundary(&state)? {
            Some(end) if end > 0 => observation.read_prefix(ReservedStream::SLOT_0, end)?,
            _ => Vec::new(),
        };
        (snapshot, state, bytes)
    };
    materialize_bytes(&mut state, &bytes)?;
    Ok((snapshot, state))
}

pub(in crate::executor) fn read_planning_state(
    store: &dyn StateStore,
) -> Result<Map<String, Value>, StateError> {
    read_planning_pair(store).map(|(_, state)| state)
}

/// Observe the same backing without allowing failed provenance to escape.
pub(in crate::executor) fn materialize(store: &dyn StateStore) -> Map<String, Value> {
    materialize_observation(store.observe_checkpoint())
}

pub(super) fn materialize_observation(
    observation: Result<Box<dyn CheckpointObservation + '_>, StateError>,
) -> Map<String, Value> {
    let (mut state, bytes) = {
        let Ok(observation) = observation else {
            return Map::new();
        };
        let Ok(state) = observation.checkpoint().decode_object() else {
            return Map::new();
        };
        let bytes = replay_boundary(&state).and_then(|boundary| match boundary {
            Some(end) if end > 0 => observation.read_prefix(ReservedStream::SLOT_0, end),
            _ => Ok(Vec::new()),
        });
        (state, bytes)
    };
    if bytes
        .and_then(|bytes| materialize_bytes(&mut state, &bytes))
        .is_err()
    {
        suppress_failed_replay(&mut state);
    }
    state
}

/// Protected planning retains the namespace authority for comparison and publication.
pub(in crate::executor) fn locked_planning_projection(
    namespace: &mut dyn LockedNamespace,
) -> Result<Map<String, Value>, StateError> {
    let snapshot = namespace.read_checkpoint()?;
    let mut state = snapshot.decode_object()?;
    let bytes = match replay_boundary(&state)? {
        Some(end) if end > 0 => namespace.read_prefix(ReservedStream::SLOT_0, end)?,
        _ => Vec::new(),
    };
    materialize_bytes(&mut state, &bytes)?;
    Ok(state)
}

#[cfg(test)]
std::thread_local! {
    pub(in crate::executor) static REPLAYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn replay_boundary(state: &Map<String, Value>) -> Result<Option<u64>, StateError> {
    let boundary = boundary(state)?;
    #[cfg(test)]
    if boundary.is_some() {
        REPLAYS.set(REPLAYS.get() + 1);
    }
    Ok(boundary)
}

fn suppress_failed_replay(state: &mut Map<String, Value>) {
    state.remove(CHECKPOINT);
    state.remove("progress_history");
    state.remove("progress_history_complete");
}

fn materialize_bytes(state: &mut Map<String, Value>, bytes: &[u8]) -> Result<(), StateError> {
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
}
