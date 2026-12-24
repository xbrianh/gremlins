//! Binding publication policy over conditional registry and checkpoint writes.
use super::artifact_reads::{merge_outputs, OUTPUTS};
use crate::artifacts::uri::Uri;
use crate::executor::state;
use serde_json::{Map, Value};
use state::contracts::{
    place_captured_binding, CheckpointSnapshot, CheckpointWrite, DuplicateArtifact, StateError,
    StateStore,
};
use std::collections::HashMap;
use std::path::Path;

pub(crate) async fn publish_bytes(
    store: &dyn StateStore,
    uri: &Uri,
    bytes: &[u8],
) -> Result<String, Box<dyn std::error::Error>> {
    let placed = store.place_bytes(uri, bytes).await?;
    register_placed(store, uri.to_string(), placed.clone()).await?;
    Ok(placed)
}

pub(in crate::executor) async fn publish_file(
    store: &dyn StateStore,
    uri: &Uri,
    source: &Path,
) -> Result<String, Box<dyn std::error::Error>> {
    let placed = store.place_file(uri, source).await?;
    register_placed(store, uri.to_string(), placed.clone()).await?;
    Ok(placed)
}

pub(super) async fn publish_captured_binding(
    store: &dyn StateStore,
    uri: &Uri,
    binding: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let placed = place_captured_binding(store, uri, binding).await?;
    register_placed(store, uri.to_string(), placed.clone()).await?;
    Ok(placed)
}

async fn register_placed(
    store: &dyn StateStore,
    key: String,
    placed: String,
) -> Result<(), Box<dyn std::error::Error>> {
    Ok(edit_bindings(store, &key, &placed).await?)
}

/// Insert one binding, then bring the checkpoint's published outputs in line.
async fn edit_bindings(store: &dyn StateStore, key: &str, binding: &str) -> Result<(), StateError> {
    let base = loop {
        let (observed, checkpoint) = store.checked_binding_inputs().await?;
        let mut base = observed.clone();
        merge_outputs(&checkpoint, &mut base);
        insert(&mut base, key, binding.to_owned())?;
        if store.replace_registry(&observed, &base).await? == CheckpointWrite::Applied {
            break base;
        }
    };
    align_checkpoint(store, &base)
}

/// Point the checkpoint's published outputs at `base`, retrying on a concurrent change.
fn align_checkpoint(
    store: &dyn StateStore,
    base: &HashMap<String, String>,
) -> Result<(), StateError> {
    loop {
        let Some(snapshot) = optional_checkpoint(store)? else {
            return Ok(());
        };
        let mut checkpoint = snapshot.decode_object()?;
        if !align_outputs(&mut checkpoint, base) {
            return Ok(());
        }
        let bytes = serde_json::to_vec(&checkpoint)?;
        if store.replace_checkpoint(snapshot.version(), &bytes)? == CheckpointWrite::Applied {
            return Ok(());
        }
    }
}

fn optional_checkpoint(store: &dyn StateStore) -> Result<Option<CheckpointSnapshot>, StateError> {
    match store.read_checkpoint() {
        Ok(snapshot) => Ok(Some(snapshot)),
        Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub(in crate::executor) async fn prepare_binding_namespace(
    source: &dyn StateStore,
    name: &str,
) -> Result<Box<dyn StateStore>, Box<dyn std::error::Error>> {
    super::check_gremlin_id(name)?;
    let (mut bindings, checkpoint) = source.checked_binding_inputs().await?;
    merge_outputs(&checkpoint, &mut bindings);
    let staged = super::FINISHED_SLOT
        .stage_binding_namespace(source, name, bindings)
        .await?;
    let (base, _) = staged.checked_binding_inputs().await?;
    align_checkpoint(staged.as_ref(), &base)?;
    Ok(staged)
}

#[cfg(test)]
pub(in crate::executor) async fn bind(
    store: &dyn StateStore,
    key: &str,
    binding: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    Ok(edit_bindings(store, key, binding).await?)
}

fn insert(
    registry: &mut HashMap<String, String>,
    key: &str,
    incoming: String,
) -> Result<(), StateError> {
    if let Some(existing) = registry.get(key) {
        if existing == &incoming {
            log::debug!("binding: {key:?} already identical");
            return Ok(());
        }
        return Err(StateError::Other(
            DuplicateArtifact {
                key: key.to_owned(),
                existing: existing.clone(),
                incoming,
            }
            .to_string(),
        ));
    }
    registry.insert(key.to_owned(), incoming);
    log::debug!("binding: inserted {key:?}");
    Ok(())
}

/// Point each published output at its registry binding; report whether any changed.
fn align_outputs(checkpoint: &mut Map<String, Value>, base: &HashMap<String, String>) -> bool {
    let Some(outputs) = checkpoint.get_mut(OUTPUTS).and_then(Value::as_object_mut) else {
        return false;
    };
    let mut changed = false;
    for (key, value) in outputs {
        let aligned = base
            .get(key)
            .cloned()
            .map(Value::String)
            .unwrap_or(Value::Null);
        changed |= *value != aligned;
        *value = aligned;
    }
    changed
}
