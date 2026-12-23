//! Explicit binding publication policy over one protected destination observation.
use super::artifact_reads::{merge_outputs, OUTPUTS};
use crate::artifacts::uri::Uri;
use crate::executor::state;
use serde_json::{Map, Value};
use state::contracts::{
    place_captured_binding, DuplicateArtifact, LockedRegistry, PreparedNamespace, StateError,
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
    store
        .reserve_checkpoint_writer()
        .await?
        .submit(move |destination, lease| {
            let (mut base, checkpoint, guard) = destination.lock_registry(lease)?;
            merge_outputs(&checkpoint, &mut base);
            if let Some(existing) = base.get(&key) {
                if existing != &placed && guard.same_payload_slot(existing, &placed) {
                    base.remove(&key);
                }
            }
            insert(&mut base, &key, placed)?;
            install(base, checkpoint, guard)
        })
        .await?;
    Ok(())
}

pub(in crate::executor) async fn prepare_binding_namespace(
    source: &dyn StateStore,
    name: &str,
) -> Result<Box<dyn PreparedNamespace>, Box<dyn std::error::Error>> {
    super::check_gremlin_id(name)?;
    let (mut bindings, checkpoint, stage) = super::FINISHED_SLOT
        .observe_binding_source(source, name)
        .await?
        .into_parts();
    merge_outputs(&checkpoint, &mut bindings);
    let staged = stage.stage(bindings).await?;
    Ok(staged
        .submit(move |bindings, destination, lease| {
            let (_base, checkpoint, guard) = destination.lock_registry(lease)?;
            install(bindings, checkpoint, guard)
        })
        .await?)
}

#[cfg(test)]
pub(in crate::executor) async fn bind(
    store: &dyn StateStore,
    key: &str,
    binding: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let key = key.to_owned();
    let binding = binding.to_owned();
    store
        .reserve_checkpoint_writer()
        .await?
        .submit(move |destination, lease| {
            let (mut base, checkpoint, guard) = destination.lock_registry(lease)?;
            merge_outputs(&checkpoint, &mut base);
            insert(&mut base, &key, binding)?;
            install(base, checkpoint, guard)
        })
        .await?;
    Ok(())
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

fn install(
    base: HashMap<String, String>,
    mut checkpoint: Map<String, Value>,
    guard: Box<dyn LockedRegistry + '_>,
) -> Result<(), StateError> {
    let checkpoint =
        if let Some(outputs) = checkpoint.get_mut(OUTPUTS).and_then(Value::as_object_mut) {
            for (key, value) in outputs {
                *value = base
                    .get(key)
                    .cloned()
                    .map(Value::String)
                    .unwrap_or(Value::Null);
            }
            Some(checkpoint)
        } else {
            None
        };
    guard.install(base, checkpoint)
}
