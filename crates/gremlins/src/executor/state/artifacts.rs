//! Artifact file probes and filesystem registry, localization, and fork seeding.
use super::bindings;
use super::contracts::check_writer;
use super::contracts::is_file_artifact;
use super::contracts::{BindingSelection, MissingArtifact, StateError, StateStore};
use super::durable::{acquire_lock, durable_replace, read_optional_bytes};
use super::filesystem::FileSystemStateStore;
use crate::artifacts::uri::Uri;
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::path::{Component, Path, PathBuf};

/// Decode the base bindings under the destination's registry writer lock.
pub(super) fn read_base_registry(path: &Path) -> Result<HashMap<String, String>, StateError> {
    decode_base_registry(read_optional_bytes(path)?.as_deref())
}

pub(super) fn decode_base_registry(
    bytes: Option<&[u8]>,
) -> Result<HashMap<String, String>, StateError> {
    Ok(bytes
        .map(serde_json::from_slice)
        .transpose()?
        .unwrap_or_default())
}

pub(super) fn decode_namespace_registry(
    mut registry: HashMap<String, String>,
    checkpoint: Option<&[u8]>,
) -> Result<HashMap<String, String>, StateError> {
    let checkpoint = checkpoint
        .map(serde_json::from_slice)
        .transpose()?
        .unwrap_or_default();
    bindings::merge_outputs(&checkpoint, &mut registry);
    Ok(registry)
}

fn read_optional_checkpoint(path: &Path) -> Result<Map<String, Value>, StateError> {
    match read_optional_bytes(path)? {
        Some(bytes) => Ok(serde_json::from_slice(&bytes)?),
        None => Ok(Map::new()),
    }
}

pub(super) async fn read_bound_path_bytes(
    key: &str,
    binding: &str,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let path = PathBuf::from(binding);
    if !path.exists() {
        return Err(Box::new(MissingArtifact {
            key: key.to_string(),
        }));
    }
    Ok(tokio::fs::read(&path).await?)
}

pub(super) fn regular_or_missing(result: std::io::Result<bool>) -> std::io::Result<bool> {
    match result {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        result => result,
    }
}

pub(super) async fn bound_regular_files(
    keys: &[String],
    registry: &HashMap<String, String>,
) -> Result<HashSet<String>, Box<dyn std::error::Error>> {
    let mut present = HashSet::new();
    for key in keys {
        let Some(path) = registry.get(key) else {
            continue;
        };
        if regular_or_missing(tokio::fs::metadata(path).await.map(|meta| meta.is_file()))? {
            present.insert(key.clone());
        }
    }
    Ok(present)
}

struct ArtifactSource {
    configured: PathBuf,
    canonical: Option<PathBuf>,
}

impl ArtifactSource {
    fn resolve(configured: PathBuf) -> std::io::Result<Self> {
        let canonical = match std::fs::canonicalize(&configured) {
            Ok(path) => Some(path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                match std::fs::symlink_metadata(&configured) {
                    Err(missing) if missing.kind() == std::io::ErrorKind::NotFound => None,
                    Err(other) => return Err(other),
                    Ok(_) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        };
        Ok(Self {
            configured,
            canonical,
        })
    }

    fn suffix(&self, binding: &str) -> std::io::Result<Option<PathBuf>> {
        if !is_file_artifact(binding) {
            return Ok(None);
        }
        let path = Path::new(binding);
        let suffix = path.strip_prefix(&self.configured).ok().or_else(|| {
            self.canonical
                .as_ref()
                .and_then(|base| path.strip_prefix(base).ok())
        });
        let Some(suffix) = suffix else {
            return Ok(None);
        };
        let mut checked = PathBuf::new();
        for part in suffix.components() {
            match part {
                Component::Normal(name) => checked.push(name),
                Component::CurDir => (),
                _ => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("path escapes artifact directory: {binding}"),
                    ))
                }
            }
        }
        Ok(Some(checked))
    }
}

impl FileSystemStateStore {
    // --- registry helpers ---

    /// The artifact storage directory, derived from `state_dir`.
    pub(super) fn artifact_dir(&self) -> PathBuf {
        self.root.path().join("artifacts")
    }

    /// Read and parse `registry.json`, returning an empty map when the file is
    /// absent or unparseable (logging the reason).
    pub(super) async fn read_registry_json(&self) -> HashMap<String, String> {
        let rp = self.registry_path();
        let contents = self.registry_text().await;
        let mut registry = match contents {
            Ok(content) => match serde_json::from_str::<HashMap<String, String>>(&content) {
                Ok(data) => data,
                Err(e) => {
                    log::error!(
                        "failed to parse registry.json at {}: {e} — starting with empty registry",
                        rp.display(),
                    );
                    HashMap::new()
                }
            },
            Err(e) => {
                if e.kind() != std::io::ErrorKind::NotFound {
                    log::error!(
                        "failed to read registry.json at {}: {e} — starting with empty registry",
                        rp.display(),
                    );
                }
                HashMap::new()
            }
        };
        bindings::merge_outputs(
            &self
                .read_checkpoint()
                .and_then(|snapshot| snapshot.decode_object())
                .unwrap_or_default(),
            &mut registry,
        );
        registry
    }

    /// Acquire the flock on `registry_path`, read the current map, apply
    /// `f`, and atomically write the result back.
    pub(super) async fn locked_write(
        &self,
        apply: impl FnOnce(&mut HashMap<String, String>) -> Result<(), StateError> + Send + 'static,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let rp = self.registry_path();
        let state_file = self.state_file();
        let root = self.root.clone();
        Ok(self
            .writers
            .run(move |lease| -> Result<(), StateError> {
                let _root = root;
                check_writer(lease)?;
                if let Some(parent) = rp.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                // Match publication's lock order; no awaits while holding locks.
                let _lock = acquire_lock(&rp)?;
                let _state_lock = acquire_lock(&state_file)?;
                check_writer(lease)?;
                let data = read_base_registry(&rp)?;
                let state = read_optional_checkpoint(&state_file)?;
                let (registry, checkpoint) = bindings::plan_edit(data, state, apply)?;
                let checkpoint = checkpoint
                    .map(|state| serde_json::to_vec(&state))
                    .transpose()?;
                check_writer(lease)?;
                durable_replace(&rp, &registry)?;
                if let Some(checkpoint) = checkpoint {
                    durable_replace(&state_file, &checkpoint)?;
                }
                Ok(())
            })
            .await?)
    }

    // --- artifact methods (inherent, also exposed via trait) ---

    pub async fn data_uri(&self, key: &str) -> Result<String, MissingArtifact> {
        self.read_registry_json()
            .await
            .get(key)
            .cloned()
            .ok_or_else(|| MissingArtifact {
                key: key.to_string(),
            })
    }

    /// Compute the canonical filesystem path for `uri` without touching the registry.
    async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn std::error::Error>> {
        let key = uri.to_string();
        if uri.scheme != "artifact" {
            log::warn!(
                "path_for_uri({:?}): unrecognized scheme {:?} — typo? (expected 'artifact')",
                key,
                uri.scheme,
            );
        }
        let name = uri.path.trim_start_matches('/').to_string();
        let ad = self.artifact_dir();
        let path = ad.join(&name);
        // Ensure artifact_dir exists before canonicalizing
        tokio::fs::create_dir_all(&ad).await?;
        let base = tokio::fs::canonicalize(&ad).await?;
        // Create parent dirs so parent-side canonicalization works
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        // Resolve parent to handle symlinks, then rejoin filename (file may not exist yet)
        let parent_resolved = path
            .parent()
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "no parent directory")
            })?
            .canonicalize()?;
        let resolved = parent_resolved.join(path.file_name().unwrap());
        if !resolved.starts_with(&base) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("path escapes artifact directory: {uri}"),
            )));
        }
        Ok(resolved.to_string_lossy().to_string())
    }

    /// Bind `key` to opaque `path` and persist without checking file existence;
    /// idempotent for an identical binding; a conflicting binding is a
    /// `DuplicateArtifact` error.
    pub async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        let key = key.to_owned();
        let path = path.to_owned();
        self.locked_write(move |data| {
            if bindings::bind(data, &key, &path)? {
                log::debug!("commit: {:?} -> {:?}", key, path);
            } else {
                log::debug!("commit: {:?} already bound to same path — idempotent", key);
            }
            Ok(())
        })
        .await
    }

    /// Write exact bytes to the canonical path, then commit its binding.
    pub(super) async fn write_bound_bytes(
        &self,
        uri: &Uri,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error>> {
        let path = self.path_for_uri(uri).await?;
        tokio::fs::write(&path, bytes).await?;
        self.commit(&uri.to_string(), &path).await?;
        Ok(path)
    }

    /// Copy `source` to the path for `uri`, then commit. For bootstrap ingestion.
    pub async fn copy_into_registry(
        &self,
        uri: &Uri,
        source: &Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let path = self.path_for_uri(uri).await?;
        tokio::fs::copy(source, &path).await?;
        self.commit(&uri.to_string(), &path).await?;
        Ok(path)
    }

    pub(super) async fn read_bound_bytes(
        &self,
        key: &str,
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let binding = self
            .payload_binding(key)
            .await?
            .ok_or_else(|| MissingArtifact {
                key: key.to_owned(),
            })?;
        let local = (|| -> std::io::Result<Option<Vec<u8>>> {
            let Some(mut file) = self.open_local_binding(Path::new(&binding))? else {
                return Ok(None);
            };
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            Ok(Some(bytes))
        })();
        match local {
            Ok(Some(bytes)) => return Ok(bytes),
            Ok(None) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(Box::new(MissingArtifact {
                    key: key.to_owned(),
                }));
            }
            Err(error) => return Err(error.into()),
        }
        read_bound_path_bytes(key, &binding).await
    }

    pub async fn keys(&self) -> Vec<String> {
        self.read_registry_json().await.into_keys().collect()
    }

    /// Ordinary existence queries require a readable, decodable base registry
    /// (absence is empty), but ignore checkpoint read or decode failures.
    /// Checked namespace reads require both inputs to be readable and decodable.
    pub(super) async fn read_registry_strict(&self) -> std::io::Result<HashMap<String, String>> {
        let mut registry = self.read_base_registry_strict().await?;
        let checkpoint = self
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
            .unwrap_or_default();
        bindings::merge_outputs(&checkpoint, &mut registry);
        Ok(registry)
    }

    pub(super) async fn read_namespace_registry(
        &self,
    ) -> Result<HashMap<String, String>, StateError> {
        decode_namespace_registry(
            self.read_base_registry_strict().await?,
            self.optional_checkpoint()?.as_deref(),
        )
    }

    async fn read_base_registry_strict(&self) -> std::io::Result<HashMap<String, String>> {
        if let Some(bytes) = self.pinned_registry_bytes() {
            return decode_base_registry(bytes?.as_deref()).map_err(std::io::Error::other);
        }
        Ok(self.optional_registry_by_path().await?.unwrap_or_default())
    }

    /// Seed relocated bindings through the destination's ordinary registry edit.
    pub(super) async fn seed_binding_registry(
        &self,
        child: &FileSystemStateStore,
        parent_registry: HashMap<String, String>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let source = ArtifactSource::resolve(self.artifact_dir())?;
        let child_ad = std::fs::canonicalize(child.artifact_dir())?;
        let mut data = HashMap::new();
        for (key, binding) in &parent_registry {
            let relocated = match source.suffix(binding)? {
                Some(suffix) if suffix.as_os_str().is_empty() => {
                    child_ad.to_string_lossy().into_owned()
                }
                Some(suffix) => child_ad.join(suffix).to_string_lossy().to_string(),
                None => binding.clone(),
            };
            data.insert(key.clone(), relocated);
        }
        child
            .locked_write(move |registry| {
                *registry = data;
                Ok(())
            })
            .await
    }

    /// Resolve ordered physical selections and relocate local payloads into the
    /// hidden child, with bindings pointing at its final artifact directory.
    pub(super) async fn seed_fork_registry_selections(
        &self,
        child: &FileSystemStateStore,
        final_ad: &Path,
        selections: &[BindingSelection],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let base = self.read_base_registry_strict().await?;
        let source = ArtifactSource::resolve(self.artifact_dir())?;
        let selected = selections
            .iter()
            .filter_map(|selection| selection.resolve(&base))
            .map(|(key, binding)| {
                source
                    .suffix(binding)
                    .map(|suffix| (key.to_owned(), binding.to_owned(), suffix))
            })
            .collect::<std::io::Result<Vec<_>>>()?;

        let root = child.root.clone();
        let child_ad = child.artifact_dir();
        let final_ad = final_ad.to_path_buf();
        let selected_registry = child
            .writers
            .run(move |lease| {
                let _root = root;
                check_writer(lease)?;
                let mut selected_registry = HashMap::new();
                let mut copied = HashSet::new();
                for (key, binding, suffix) in selected {
                    let relocated = if let Some(suffix) = suffix {
                        match std::fs::metadata(&binding) {
                            Ok(metadata) if metadata.is_file() => (),
                            Ok(_) => continue,
                            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                            Err(error) => return Err(error.into()),
                        }
                        if !copied.contains(&suffix) {
                            let destination = child_ad.join(&suffix);
                            check_writer(lease)?;
                            if let Some(parent) = destination.parent() {
                                std::fs::create_dir_all(parent)?;
                            }
                            check_writer(lease)?;
                            std::fs::copy(&binding, &destination)?;
                            copied.insert(suffix.clone());
                        }
                        final_ad.join(suffix).to_string_lossy().to_string()
                    } else {
                        binding
                    };
                    selected_registry.insert(key, relocated);
                }
                Ok(selected_registry)
            })
            .await?;
        child
            .locked_write(move |registry| {
                *registry = selected_registry;
                Ok(())
            })
            .await
    }
}
