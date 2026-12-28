//! Payload writes followed by conditional publication of their keys.
use super::artifact_reads::{listed_keys, set_listed_keys};
use super::checkpoint_edit::{edit_checkpoint, Change};
use crate::artifacts::uri::Uri;
use crate::executor::state::contracts::{ArtifactSource, StateError, StateStore};
use std::path::Path;

pub(crate) async fn publish_bytes(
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
    edit_checkpoint(store, |checkpoint| {
        let mut keys = listed_keys(checkpoint);
        keys.insert(uri.to_string());
        set_listed_keys(checkpoint, keys);
        Ok::<_, StateError>(Change::Write(()))
    })?;
    Ok(())
}

pub(in crate::executor) async fn prepare_binding_namespace(
    source: &dyn StateStore,
    name: &str,
) -> Result<Box<dyn StateStore>, Box<dyn std::error::Error>> {
    super::check_gremlin_id(name)?;
    super::MarkerSlot::FINISHED
        .stage_binding_namespace(source, name)
        .await
}
