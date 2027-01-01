//! Payload writes followed by conditional publication of their keys.
use super::artifact_reads::{listed_keys, set_listed_keys};
use super::checkpoint_edit::{edit_checkpoint, Change};
use gremlins_state::contracts::{ArtifactSource, StateError, StateStore};
use gremlins_state::Uri;
use std::path::Path;

pub(in crate::executor) async fn publish_bytes(
    store: &dyn StateStore,
    uri: &Uri,
    bytes: &[u8],
) -> Result<(), Box<dyn std::error::Error>> {
    publish(store, uri, ArtifactSource::Bytes(bytes.to_vec())).await
}

pub(in crate::executor) async fn publish_file(
    store: &dyn StateStore,
    uri: &Uri,
    source: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    publish(store, uri, ArtifactSource::File(source.to_owned())).await
}

async fn publish(
    store: &dyn StateStore,
    uri: &Uri,
    source: ArtifactSource,
) -> Result<(), Box<dyn std::error::Error>> {
    store.write_artifact(uri, source).await?;
    publish_key(store, uri).await?;
    Ok(())
}

pub(super) async fn publish_stage_input(
    store: &dyn StateStore,
    uri: &Uri,
    bytes: &[u8],
) -> Result<(), StateError> {
    if let Err(error) = store
        .write_artifact(uri, ArtifactSource::Bytes(bytes.to_vec()))
        .await
    {
        log::warn!("launch: could not register stage input {uri}: {error}");
        return Ok(());
    }
    publish_key(store, uri).await
}

async fn publish_key(store: &dyn StateStore, uri: &Uri) -> Result<(), StateError> {
    edit_checkpoint(store, |checkpoint| {
        let mut keys = listed_keys(checkpoint)?;
        keys.insert(uri.to_string());
        set_listed_keys(checkpoint, keys);
        Ok::<_, StateError>(Change::Write(()))
    })
    .await
}

pub(in crate::executor) async fn prepare_binding_namespace(
    source: &dyn StateStore,
    destination_key: &str,
) -> Result<Box<dyn StateStore>, Box<dyn std::error::Error>> {
    super::check_gremlin_id(destination_key)?;
    let labels = super::project_labels(source).await?;
    source
        .stage_binding_namespace(destination_key, &labels)
        .await
}
