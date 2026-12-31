//! Published artifact selection on one retained backing.

use crate::executor::state::contracts::{ArtifactRead, MissingArtifact, StateError, StateStore};
use serde_json::{Map, Value};
use std::collections::{BTreeSet, HashSet};
use std::path::Path;

pub(in crate::executor) const ARTIFACTS: &str = "artifacts";

pub(in crate::executor) fn listed_keys(
    state: &Map<String, Value>,
) -> Result<BTreeSet<String>, StateError> {
    let Some(value) = state.get(ARTIFACTS) else {
        return Ok(BTreeSet::new());
    };
    let keys = value.as_array().ok_or_else(|| {
        StateError::Other("invalid artifacts field: expected an array of strings".into())
    })?;
    keys.iter()
        .map(|key| {
            key.as_str().map(str::to_owned).ok_or_else(|| {
                StateError::Other("invalid artifacts field: expected string entries".into())
            })
        })
        .collect()
}

pub(super) fn set_listed_keys(state: &mut Map<String, Value>, keys: BTreeSet<String>) {
    state.insert(
        ARTIFACTS.into(),
        Value::Array(keys.into_iter().map(Value::String).collect()),
    );
}

pub(in crate::executor) struct ArtifactReader<'a> {
    store: &'a dyn StateStore,
}

impl<'a> ArtifactReader<'a> {
    pub(in crate::executor) fn new(store: &'a dyn StateStore) -> Self {
        Self { store }
    }

    pub(in crate::executor) async fn keys(&self) -> Result<Vec<String>, StateError> {
        Ok(
            listed_keys(&self.store.read_checkpoint().await?.decode_object()?)?
                .into_iter()
                .collect(),
        )
    }

    pub(super) async fn snapshot(&self) -> Result<ArtifactSnapshot<'a>, StateError> {
        Ok(ArtifactSnapshot {
            store: self.store,
            keys: self.keys().await?,
        })
    }

    async fn has_listed_key(&self, key: &str) -> Result<bool, StateError> {
        Ok(self.keys().await?.iter().any(|listed| listed == key))
    }

    pub(super) async fn read_bound_bytes(
        &self,
        key: &str,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        if !self.has_listed_key(key).await? {
            return Err(Box::new(MissingArtifact { key: key.into() }));
        }
        self.store.read_artifact(key).await
    }

    pub(in crate::executor) async fn copy_bound_to(
        &self,
        key: &str,
        destination: &Path,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        if !self.has_listed_key(key).await? {
            return Ok(false);
        }
        self.store.copy_artifact_to(key, destination).await?;
        Ok(true)
    }

    pub(super) async fn bound_regular_files(
        &self,
        keys: &[String],
    ) -> Result<HashSet<String>, Box<dyn std::error::Error>> {
        let listed = self.keys().await?;
        let selected: Vec<_> = keys
            .iter()
            .filter(|key| listed.contains(key))
            .cloned()
            .collect();
        self.store.regular_artifacts(&selected).await
    }
}

pub(super) struct ArtifactSnapshot<'a> {
    store: &'a dyn StateStore,
    keys: Vec<String>,
}

impl ArtifactSnapshot<'_> {
    pub(super) fn keys(&self) -> &[String] {
        &self.keys
    }

    pub(super) async fn content(&self, uri: &str) -> Result<String, Box<dyn std::error::Error>> {
        if self
            .keys
            .binary_search_by(|key| key.as_str().cmp(uri))
            .is_err()
        {
            return Err(Box::new(MissingArtifact { key: uri.into() }));
        }
        decode_artifact_content(self.store.read_artifact(uri).await?, uri, None)
    }
}

#[async_trait::async_trait]
impl ArtifactRead for ArtifactReader<'_> {
    async fn contains(&self, key: &str) -> Result<bool, StateError> {
        self.has_listed_key(key).await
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

/// Decode artifact text and select optional dotted JSON content.
pub(in crate::executor) fn decode_artifact_content(
    bytes: Vec<u8>,
    uri: &str,
    json_path: Option<&str>,
) -> Result<String, Box<dyn std::error::Error>> {
    let text = String::from_utf8(bytes)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    log::debug!("content({:?}) read {} bytes", uri, text.len());
    if let Some(jp) = json_path {
        let mut data: serde_json::Value = serde_json::from_str(&text)?;
        for segment in jp.split('.') {
            data = data
                .get(segment)
                .ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!("json path segment {segment:?} not found"),
                    )
                })?
                .clone();
        }
        Ok(match data {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        })
    } else {
        Ok(text)
    }
}
