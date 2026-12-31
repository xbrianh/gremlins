use serde_json::{Map, Value};

use crate::executor::state::contracts::{StateError, StateStore};

fn current_suffix(store: &dyn StateStore) -> Result<Option<String>, StateError> {
    let checkpoint = store.read_checkpoint()?.decode_object()?;
    checked_suffix(&checkpoint)
}

fn checked_suffix(checkpoint: &Map<String, Value>) -> Result<Option<String>, StateError> {
    match checkpoint.get("attempt") {
        None | Some(Value::Null | Value::String(_) | Value::Number(_)) => Ok(suffix(checkpoint)),
        Some(_) => Err(StateError::Other(
            "stage error: attempt must be a string or number".into(),
        )),
    }
}

pub(super) fn suffix(checkpoint: &Map<String, Value>) -> Option<String> {
    match checkpoint.get("attempt") {
        Some(Value::String(suffix)) if !suffix.is_empty() => Some(suffix.clone()),
        Some(Value::Number(number)) => Some(number.to_string()),
        _ => None,
    }
}

pub(super) fn observe_detail(
    checkpoint: &Map<String, Value>,
    diagnostic: impl FnOnce(&str) -> Result<Vec<u8>, StateError>,
) -> Result<Option<String>, StateError> {
    Ok(observe(checkpoint, diagnostic)?.and_then(|record| {
        record
            .get("detail")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }))
}

pub(super) fn observe(
    checkpoint: &Map<String, Value>,
    diagnostic: impl FnOnce(&str) -> Result<Vec<u8>, StateError>,
) -> Result<Option<Map<String, Value>>, StateError> {
    let Some(suffix) = checked_suffix(checkpoint)? else {
        return Ok(None);
    };
    decode_record(diagnostic(&name(&suffix)))
}

fn decode_record(
    bytes: Result<Vec<u8>, StateError>,
) -> Result<Option<Map<String, Value>>, StateError> {
    match bytes {
        Ok(bytes) => decode(&bytes).map(Some),
        Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn decode(bytes: &[u8]) -> Result<Map<String, Value>, StateError> {
    serde_json::from_slice(bytes).map_err(StateError::from)
}

pub(in crate::executor) fn current(
    store: &dyn StateStore,
) -> Result<Option<Map<String, Value>>, StateError> {
    let Some(suffix) = current_suffix(store)? else {
        return Ok(None);
    };
    read(store, &suffix)
}

pub(in crate::executor) fn read(
    store: &dyn StateStore,
    suffix: &str,
) -> Result<Option<Map<String, Value>>, StateError> {
    decode_record(store.read_blob(&name(suffix)))
}

pub(in crate::executor) fn record(
    store: &dyn StateStore,
    class: &str,
    detail: &str,
) -> Result<(), StateError> {
    if class.is_empty() {
        return Ok(());
    }
    let Some(suffix) = current_suffix(store)? else {
        return Ok(());
    };
    let payload =
        serde_json::json!({"class": class, "detail": detail, "ts": crate::core::clock::now_iso()});
    store.publish_blob_if_absent(&name(&suffix), payload.to_string().as_bytes())?;
    Ok(())
}

pub(in crate::executor) fn clear(store: &dyn StateStore, suffix: &str) -> Result<(), StateError> {
    store.delete_blob(&name(suffix))
}

pub(in crate::executor) fn name(suffix: &str) -> String {
    format!("bail_{suffix}.json")
}
