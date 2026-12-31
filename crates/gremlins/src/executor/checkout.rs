//! Executor-owned, isolated artifact workspace; never a storage backend.
use std::collections::HashMap;
use std::error::Error;
use std::io::{Error as IoError, ErrorKind};
use std::path::{Component, Path, PathBuf};

use super::gremlin::{decode_artifact_content, ArtifactReader};
use super::state::contracts::{ArtifactRead, MissingArtifact, StateError};
use crate::executor::state::Uri;

#[derive(Debug)]
pub(super) struct Checkout {
    _root: tempfile::TempDir,
    artifact_dir: PathBuf,
    slots: HashMap<String, String>,
    bindings: HashMap<String, String>,
}

impl Checkout {
    pub(super) async fn new(
        store: &ArtifactReader<'_>,
        keys: &[String],
    ) -> Result<Self, Box<dyn Error>> {
        // Validate the entire request before allocating files or exporting payloads.
        let mut names: Vec<(String, PathBuf)> = Vec::new();
        for key in keys {
            if names.iter().any(|(prior, _)| prior == key) {
                continue;
            }
            let uri = Uri::parse(key)?;
            let name = checked_name(&uri)?;
            for (prior_key, prior_name) in &names {
                if name.starts_with(prior_name) || prior_name.starts_with(&name) {
                    return Err(Box::new(IoError::new(
                        ErrorKind::InvalidInput,
                        format!(
                            "artifact keys {prior_key:?} and {key:?} have overlapping destinations"
                        ),
                    )));
                }
            }
            names.push((key.clone(), name));
        }
        let root = tempfile::tempdir()?;
        let directory = root.path().join("artifacts");
        tokio::fs::create_dir(&directory).await?;
        let base = tokio::fs::canonicalize(directory).await?;
        path_to_str(&base)?;
        let mut checkout = Self {
            _root: root,
            artifact_dir: base.clone(),
            slots: HashMap::new(),
            bindings: HashMap::new(),
        };
        for (key, name) in names {
            let path = base.join(name);
            let prepared = path_to_str(&path)?.to_owned();
            let parent = path.parent().ok_or_else(|| {
                IoError::new(ErrorKind::InvalidInput, "artifact path has no parent")
            })?;
            tokio::fs::create_dir_all(parent).await?;
            if store.copy_bound_to(&key, &path).await? {
                checkout.bindings.insert(key.clone(), prepared.clone());
            }
            checkout.slots.insert(key, prepared);
        }
        Ok(checkout)
    }

    pub(super) fn artifact_dir(&self) -> &Path {
        &self.artifact_dir
    }

    pub(super) async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn Error>> {
        Ok(self.slot(&uri.to_string())?.to_owned())
    }

    pub(super) async fn keys(&self) -> Vec<String> {
        self.bindings.keys().cloned().collect()
    }

    pub(super) fn local_paths(&self) -> &HashMap<String, String> {
        &self.bindings
    }

    /// Keep this checkout alive while using the returned local path.
    pub(super) async fn localized_file(&self, key: &str) -> Result<PathBuf, MissingArtifact> {
        self.bindings
            .get(key)
            .map(PathBuf::from)
            .ok_or_else(|| MissingArtifact { key: key.into() })
    }

    pub(super) async fn commit(&mut self, key: &str, path: &str) -> Result<(), Box<dyn Error>> {
        let prepared = self.slot(key)?;
        if prepared != path {
            return Err(Box::new(IoError::new(
                ErrorKind::PermissionDenied,
                format!("key {key:?} must be registered at its prepared path"),
            )));
        }
        let prepared = prepared.to_owned();
        self.bindings.insert(key.into(), prepared);
        Ok(())
    }

    fn slot(&self, key: &str) -> Result<&str, IoError> {
        self.slots.get(key).map(String::as_str).ok_or_else(|| {
            IoError::new(
                ErrorKind::PermissionDenied,
                format!("key {key:?} is not in the checked-out subset"),
            )
        })
    }
}

fn path_to_str(path: &Path) -> Result<&str, IoError> {
    path.to_str().ok_or_else(|| {
        IoError::new(
            ErrorKind::InvalidData,
            format!("artifact checkout path is not valid UTF-8: {path:?}"),
        )
    })
}

fn checked_name(uri: &Uri) -> Result<PathBuf, IoError> {
    let name = uri.path.trim_start_matches('/');
    let path = Path::new(name);
    let invalid = || {
        IoError::new(
            ErrorKind::InvalidInput,
            format!("unsafe artifact path: {uri}"),
        )
    };
    if name.is_empty() || name.ends_with('/') || name.contains('\0') || path.file_name().is_none() {
        return Err(invalid());
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => normalized.push(part),
            Component::CurDir => {}
            Component::ParentDir if normalized.pop() => {}
            _ => return Err(invalid()),
        }
    }
    Ok(normalized)
}

#[async_trait::async_trait]
impl ArtifactRead for Checkout {
    async fn contains(&self, key: &str) -> Result<bool, StateError> {
        Ok(self.bindings.contains_key(key))
    }

    async fn content(&self, key: &str, json_path: Option<&str>) -> Result<String, Box<dyn Error>> {
        let path = self.localized_file(key).await?;
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|error| -> Box<dyn Error> {
                if error.kind() == ErrorKind::NotFound {
                    Box::new(MissingArtifact { key: key.into() })
                } else {
                    Box::new(error)
                }
            })?;
        decode_artifact_content(bytes, key, json_path)
    }
}
