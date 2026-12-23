//! Artifact file probes and filesystem registry, localization, and fork seeding.
use super::contracts::check_writer;
use super::contracts::{is_file_artifact, storage_work_scope, submit_blocking};
use super::contracts::{
    BindingSelection, LockedRegistry, MissingArtifact, RegistryObservation, StateError, StateStore,
    WriterLease,
};
use super::durable::{acquire_lock, durable_replace, read_optional_bytes};
use super::filesystem::FileSystemStateStore;
use crate::artifacts::uri::Uri;
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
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

struct RegistryGuard<'a> {
    store: &'a FileSystemStateStore,
    lease: &'a WriterLease,
    _registry_lock: std::fs::File,
    _checkpoint_lock: std::fs::File,
}

/// Acquire both metadata locks once, then transfer their checked raw inputs.
pub(super) fn lock_registry<'a>(
    store: &'a FileSystemStateStore,
    lease: &'a WriterLease,
) -> Result<RegistryObservation<'a>, StateError> {
    check_writer(lease)?;
    let registry = store.registry_path();
    if let Some(parent) = registry.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let registry_lock = acquire_lock(&registry)?;
    let checkpoint_lock = acquire_lock(&store.state_file())?;
    check_writer(lease)?;
    let base = read_base_registry(&registry)?;
    let checkpoint = read_optional_checkpoint(&store.state_file())?;
    Ok((
        base,
        checkpoint,
        Box::new(RegistryGuard {
            store,
            lease,
            _registry_lock: registry_lock,
            _checkpoint_lock: checkpoint_lock,
        }),
    ))
}

impl LockedRegistry for RegistryGuard<'_> {
    fn same_payload_slot(&self, existing: &str, placed: &str) -> bool {
        existing == placed
    }

    fn install(
        self: Box<Self>,
        base: HashMap<String, String>,
        checkpoint: Option<Map<String, Value>>,
    ) -> Result<(), StateError> {
        let registry = super::encode_registry(base)?;
        let checkpoint = checkpoint
            .map(|image| serde_json::to_vec(&image))
            .transpose()?;
        check_writer(self.lease)?;
        durable_replace(&self.store.registry_path(), &registry)?;
        if let Some(checkpoint) = checkpoint {
            durable_replace(&self.store.state_file(), &checkpoint)?;
        }
        Ok(())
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
    pub(super) async fn forgiving_base_registry(&self) -> HashMap<String, String> {
        let rp = self.registry_path();
        let contents = self.registry_text().await;
        match contents {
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
        }
    }

    /// Each physical submission retains its actual destination backing independently
    /// of writer drains, through disposal of an abandoned completion.
    async fn submit_artifact_write<R: Send + 'static>(
        &self,
        job: impl FnOnce() -> std::io::Result<R> + Send + 'static,
    ) -> std::io::Result<R> {
        storage_work_scope(std::sync::Arc::new(self.root.clone()), submit_blocking(job))
            .await
            .map_err(std::io::Error::other)?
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
        let directory = ad.clone();
        self.submit_artifact_write(move || std::fs::create_dir_all(directory))
            .await?;
        let base = tokio::fs::canonicalize(&ad).await?;
        // Create parent dirs so parent-side canonicalization works
        if let Some(parent) = path.parent() {
            let parent = parent.to_path_buf();
            self.submit_artifact_write(move || std::fs::create_dir_all(parent))
                .await?;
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

    /// Place exact bytes at the canonical path without observing registry metadata.
    pub(super) async fn place_bytes(
        &self,
        uri: &Uri,
        bytes: &[u8],
    ) -> Result<String, Box<dyn std::error::Error>> {
        let path = self.path_for_uri(uri).await?;
        let destination = path.clone();
        let bytes = bytes.to_vec();
        self.submit_artifact_write(move || std::fs::write(destination, bytes))
            .await?;
        Ok(path)
    }

    /// Copy directly to the canonical path, preserving source permissions.
    pub(super) async fn place_file(
        &self,
        uri: &Uri,
        source: &Path,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let path = self.path_for_uri(uri).await?;
        let source = source.to_path_buf();
        let destination = path.clone();
        self.submit_artifact_write(move || {
            #[cfg(test)]
            let observation = super::parallel_fixture::pause_retained_copy(Path::new(&destination));
            let copied = std::fs::copy(source, &destination)?;
            #[cfg(test)]
            if let Some(observation) = observation {
                observation.completed(Path::new(&destination))?;
            }
            Ok(copied)
        })
        .await?;
        Ok(path)
    }

    pub(super) async fn read_binding_source(
        &self,
    ) -> Result<(HashMap<String, String>, Map<String, Value>), StateError> {
        let base = self.read_base_registry_strict().await?;
        let checkpoint = self
            .optional_checkpoint()?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?
            .unwrap_or_default();
        Ok((base, checkpoint))
    }

    pub(super) async fn read_base_registry_strict(
        &self,
    ) -> std::io::Result<HashMap<String, String>> {
        if let Some(bytes) = self.pinned_registry_bytes() {
            return decode_base_registry(bytes?.as_deref()).map_err(std::io::Error::other);
        }
        Ok(self.optional_registry_by_path().await?.unwrap_or_default())
    }

    /// Relocate the checked source image without publishing destination metadata.
    pub(super) fn seed_binding_registry(
        &self,
        child: &FileSystemStateStore,
        parent_registry: HashMap<String, String>,
    ) -> Result<HashMap<String, String>, Box<dyn std::error::Error>> {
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
        Ok(data)
    }

    /// Publish only the selected registry into a fresh hidden destination.
    pub(super) async fn install_hidden_registry(
        &self,
        selected: HashMap<String, String>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let writer = self.reserve_checkpoint_writer().await?;
        writer
            .submit(move |destination, lease| {
                let (_, _, guard) = destination.lock_registry(lease)?;
                guard.install(selected, None)
            })
            .await?;
        Ok(())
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
        child.install_hidden_registry(selected_registry).await
    }
}
