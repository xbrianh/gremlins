use serde_json::{Map, Value};

use crate::executor::state::contracts::{StateError, StateStore};

async fn current_suffix(store: &dyn StateStore) -> Result<Option<String>, StateError> {
    let checkpoint = store.read_checkpoint().await?.decode_object()?;
    checked_suffix(&checkpoint)
}

pub(super) fn checked_suffix(
    checkpoint: &Map<String, Value>,
) -> Result<Option<String>, StateError> {
    match checkpoint.get("attempt") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(suffix)) if suffix.is_empty() => Ok(None),
        Some(Value::String(suffix)) => Ok(Some(suffix.clone())),
        Some(Value::Number(number)) => Ok(Some(number.to_string())),
        Some(_) => Err(StateError::Other(
            "stage error: attempt must be a string or number".into(),
        )),
    }
}

pub(super) async fn observe_detail(
    checkpoint: &Map<String, Value>,
    store: &dyn StateStore,
) -> Result<Option<String>, StateError> {
    Ok(observe(checkpoint, store).await?.and_then(|record| {
        record
            .get("detail")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }))
}

pub(super) async fn observe(
    checkpoint: &Map<String, Value>,
    store: &dyn StateStore,
) -> Result<Option<Map<String, Value>>, StateError> {
    let Some(suffix) = checked_suffix(checkpoint)? else {
        return Ok(None);
    };
    decode_record(store.read_blob(&name(&suffix)).await)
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

pub(in crate::executor) async fn current(
    store: &dyn StateStore,
) -> Result<Option<Map<String, Value>>, StateError> {
    let Some(suffix) = current_suffix(store).await? else {
        return Ok(None);
    };
    read(store, &suffix).await
}

pub(in crate::executor) async fn read(
    store: &dyn StateStore,
    suffix: &str,
) -> Result<Option<Map<String, Value>>, StateError> {
    decode_record(store.read_blob(&name(suffix)).await)
}

pub(in crate::executor) async fn record(
    store: &dyn StateStore,
    class: &str,
    detail: &str,
) -> Result<(), StateError> {
    if class.is_empty() {
        return Ok(());
    }
    let Some(suffix) = current_suffix(store).await? else {
        return Ok(());
    };
    let payload =
        serde_json::json!({"class": class, "detail": detail, "ts": crate::core::clock::now_iso()});
    store
        .publish_blob_if_absent(&name(&suffix), payload.to_string().as_bytes().to_vec())
        .await?;
    Ok(())
}

pub(in crate::executor) async fn clear(
    store: &dyn StateStore,
    suffix: &str,
) -> Result<(), StateError> {
    store.delete_blob(&name(suffix)).await
}

pub(in crate::executor) fn name(suffix: &str) -> String {
    format!("bail_{suffix}.json")
}
