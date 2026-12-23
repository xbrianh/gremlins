//! Live artifact selection on one retained physical backing.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use serde_json::{Map, Value};

use crate::executor::state::contracts::{
    decode_artifact_content, ArtifactRead, MissingArtifact, StateError, StateStore,
};

pub(in crate::executor) const OUTPUTS: &str = "published_outputs";

pub(in crate::executor) fn merge_outputs(
    state: &Map<String, Value>,
    registry: &mut HashMap<String, String>,
) {
    if let Some(outputs) = state.get(OUTPUTS).and_then(Value::as_object) {
        for (key, value) in outputs {
            if let Some(binding) = value.as_str() {
                registry.insert(key.clone(), binding.to_owned());
            } else if value.is_null() {
                registry.remove(key);
            }
        }
    }
}

pub(crate) struct ArtifactReader<'a> {
    store: &'a dyn StateStore,
}

impl<'a> ArtifactReader<'a> {
    #[cfg(not(test))]
    pub(in crate::executor) fn new(store: &'a dyn StateStore) -> Self {
        Self { store }
    }

    #[cfg(test)]
    pub(crate) fn new(store: &'a dyn StateStore) -> Self {
        Self { store }
    }

    pub(in crate::executor) async fn keys(&self) -> Vec<String> {
        let (mut base, checkpoint) = self.store.lookup_inputs().await;
        merge_outputs(&checkpoint, &mut base);
        base.into_keys().collect()
    }

    pub(in crate::executor) async fn read_bindings(
        &self,
    ) -> Result<HashMap<String, String>, StateError> {
        let (mut base, checkpoint) = self.store.checked_binding_inputs().await?;
        merge_outputs(&checkpoint, &mut base);
        Ok(base)
    }

    #[cfg(not(test))]
    pub(super) async fn read_bound_bytes(
        &self,
        key: &str,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        self.selected_bytes(key).await
    }

    #[cfg(test)]
    pub(in crate::executor) async fn read_bound_bytes(
        &self,
        key: &str,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        self.selected_bytes(key).await
    }

    async fn selected_bytes(&self, key: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let ((mut base, checkpoint), access) = self.store.observe_payload().await?.into_parts();
        merge_outputs(&checkpoint, &mut base);
        let binding = base.get(key).ok_or_else(|| MissingArtifact {
            key: key.to_owned(),
        })?;
        access.read_payload(key, binding).await
    }

    pub(in crate::executor) async fn copy_bound_to(
        &self,
        key: &str,
        destination: &Path,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let ((mut base, checkpoint), access) = self.store.observe_payload().await?.into_parts();
        merge_outputs(&checkpoint, &mut base);
        let Some(binding) = base.get(key) else {
            return Ok(false);
        };
        access.copy_payload(binding, destination).await?;
        Ok(true)
    }

    #[cfg(not(test))]
    pub(super) async fn bound_regular_files(
        &self,
        keys: &[String],
    ) -> Result<HashSet<String>, Box<dyn std::error::Error>> {
        self.selected_regular_files(keys).await
    }

    #[cfg(test)]
    pub(in crate::executor) async fn bound_regular_files(
        &self,
        keys: &[String],
    ) -> Result<HashSet<String>, Box<dyn std::error::Error>> {
        self.selected_regular_files(keys).await
    }

    async fn selected_regular_files(
        &self,
        keys: &[String],
    ) -> Result<HashSet<String>, Box<dyn std::error::Error>> {
        let ((mut base, checkpoint), access) =
            self.store.observe_file_metadata().await?.into_parts();
        merge_outputs(&checkpoint, &mut base);
        let selected = keys
            .iter()
            .filter_map(|key| base.get(key).map(|binding| (key.clone(), binding.clone())))
            .collect();
        access.regular_files(keys, &selected).await
    }
}

#[async_trait::async_trait]
impl ArtifactRead for ArtifactReader<'_> {
    async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        let (mut base, checkpoint) = self.store.lookup_inputs().await;
        merge_outputs(&checkpoint, &mut base);
        base.remove(key).ok_or_else(|| MissingArtifact {
            key: key.to_owned(),
        })
    }

    async fn content(
        &self,
        uri: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        decode_artifact_content(self.read_bound_bytes(uri).await?, uri, json_path)
    }
}

pub(in crate::executor) async fn optional_content(
    reader: &dyn ArtifactRead,
    uri: &str,
) -> Result<Option<String>, Box<dyn std::error::Error>> {
    match reader.content(uri, None).await {
        Ok(content) => Ok(Some(content)),
        Err(error) if error.is::<MissingArtifact>() => Ok(None),
        Err(error) => Err(error),
    }
}
