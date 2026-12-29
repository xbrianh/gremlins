use serde_json::{Map, Value};

use crate::executor::state;
use crate::executor::state::contracts::{StateError, StateStore};

fn current_suffix(store: &dyn StateStore) -> Option<String> {
    if !state::checkpoint_entry_present(store) {
        return None;
    }
    let checkpoint = store
        .read_checkpoint()
        .and_then(|snapshot| snapshot.decode_object())
        .ok()?;
    suffix(&checkpoint)
}

pub(super) fn suffix(checkpoint: &Map<String, Value>) -> Option<String> {
    match checkpoint.get("attempt") {
        Some(Value::String(suffix)) if !suffix.is_empty() => Some(suffix.clone()),
        Some(Value::Number(number)) => Some(number.to_string()),
        _ => None,
    }
}

pub(super) fn observe_detail<E>(
    checkpoint: &Map<String, Value>,
    diagnostic: impl FnOnce(&state::DiagnosticSlot) -> Result<Vec<u8>, E>,
) -> Option<String> {
    observe(checkpoint, diagnostic)?
        .get("detail")?
        .as_str()
        .map(str::to_owned)
}

pub(super) fn observe<E>(
    checkpoint: &Map<String, Value>,
    diagnostic: impl FnOnce(&state::DiagnosticSlot) -> Result<Vec<u8>, E>,
) -> Option<Map<String, Value>> {
    let suffix = suffix(checkpoint)?;
    let bytes = diagnostic(&state::DiagnosticSlot::new(&suffix)).ok()?;
    decode(&bytes).ok()
}

fn decode(bytes: &[u8]) -> Result<Map<String, Value>, String> {
    serde_json::from_slice(bytes).map_err(|error| error.to_string())
}

pub(in crate::executor) fn current(store: &dyn StateStore) -> Option<Map<String, Value>> {
    let suffix = current_suffix(store)?;
    read(store, &suffix).ok().flatten()
}

pub(in crate::executor) fn read(
    store: &dyn StateStore,
    suffix: &str,
) -> Result<Option<Map<String, Value>>, String> {
    let bytes = match state::DiagnosticSlot::new(suffix).read(store) {
        Ok(bytes) => bytes,
        Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(None);
        }
        Err(error) => return Err(error.to_string()),
    };
    decode(&bytes).map(Some)
}

pub(in crate::executor) fn record(store: &dyn StateStore, class: &str, detail: &str) {
    if class.is_empty() {
        return;
    }
    let Some(suffix) = current_suffix(store) else {
        return;
    };
    let payload =
        serde_json::json!({"class": class, "detail": detail, "ts": crate::core::clock::now_iso()});
    let _ = state::DiagnosticSlot::new(&suffix)
        .publish_if_absent(store, payload.to_string().as_bytes());
}

pub(in crate::executor) fn clear(store: &dyn StateStore, suffix: &str) -> Result<(), StateError> {
    state::DiagnosticSlot::new(suffix).delete(store)
}
