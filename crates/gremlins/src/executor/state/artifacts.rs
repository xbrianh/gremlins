//! Filesystem artifact registry, localization, and fork seeding.
use super::contracts::join_state_via_content;
use super::contracts::{
    Checkout, Collision, DuplicateArtifact, MissingArtifact, StateError, StateStore,
};
use super::durable::read_state_json;
use super::durable::{acquire_lock, durable_replace};
use super::filesystem::{check_writer, is_file_artifact, FileSystemStateStore, StateRoot};
use super::progress;
use super::scoping::ScopedFileSystemStateStore;
use crate::artifacts::uri::Uri;
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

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
        let mut registry = match tokio::fs::read_to_string(&rp).await {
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
        progress::merge_outputs(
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
    pub(super) async fn locked_write<R>(
        &self,
        apply: impl FnOnce(&mut HashMap<String, String>) -> Result<R, Box<dyn std::error::Error>>
            + Send
            + 'static,
    ) -> Result<R, Box<dyn std::error::Error>>
    where
        R: Send + 'static,
    {
        let rp = self.registry_path();
        let state_file = self.state_file();
        let root = self.root.clone();
        Ok(self
            .writers
            .run(move |lease| -> Result<R, StateError> {
                let _root = root;
                if let Some(parent) = rp.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                // Match publication's lock order; no awaits while holding locks.
                let _lock = acquire_lock(&rp)?;
                let _state_lock = acquire_lock(&state_file)?;
                check_writer(lease)?;
                let mut data = match std::fs::read_to_string(&rp) {
                    Ok(content) => serde_json::from_str::<HashMap<String, String>>(&content)
                        .unwrap_or_else(|error| {
                            log::error!("failed to parse {}: {error}", rp.display());
                            HashMap::new()
                        }),
                    Err(error) => {
                        if error.kind() != std::io::ErrorKind::NotFound {
                            log::error!("failed to read {}: {error}", rp.display());
                        }
                        HashMap::new()
                    }
                };
                let mut state = read_state_json(Some(&state_file));
                progress::merge_outputs(&state, &mut data);
                // Non-Send errors must not escape the blocking worker.
                let result =
                    apply(&mut data).map_err(|error| StateError::Other(error.to_string()))?;
                let data_map: Map<String, Value> = data
                    .iter()
                    .map(|(key, value)| (key.clone(), Value::String(value.clone())))
                    .collect();
                check_writer(lease)?;
                durable_replace(&rp, &serde_json::to_vec(&data_map)?)?;
                if let Some(outputs) = state
                    .get_mut("published_outputs")
                    .and_then(Value::as_object_mut)
                {
                    for (key, value) in outputs.iter_mut() {
                        // Tombstones prevent readers of an older registry snapshot
                        // from resurrecting a deleted published key.
                        *value = data
                            .get(key)
                            .cloned()
                            .map(Value::String)
                            .unwrap_or(Value::Null);
                    }
                    durable_replace(&state_file, &serde_json::to_vec(&state)?)?;
                }
                Ok(result)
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
    pub async fn path_for_uri(&self, uri: &Uri) -> Result<String, Box<dyn std::error::Error>> {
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

    /// Bind `key` to `path` and persist. The file at `path` must already exist;
    /// idempotent for an identical binding; a conflicting binding is a
    /// `DuplicateArtifact` error.
    pub async fn commit(&self, key: &str, path: &str) -> Result<(), Box<dyn std::error::Error>> {
        let key = key.to_owned();
        let path = path.to_owned();
        self.locked_write(move |data| {
            if let Some(existing) = data.get(&key) {
                if existing == &path {
                    log::debug!("commit: {:?} already bound to same path — idempotent", key);
                    return Ok(());
                }
                return Err(Box::new(DuplicateArtifact {
                    key: key.to_string(),
                    existing: existing.clone(),
                    incoming: path.to_string(),
                }));
            }
            data.insert(key.to_string(), path.to_string());
            log::debug!("commit: {:?} -> {:?}", key, path);
            Ok(())
        })
        .await
    }

    /// Write `content` to the path for `uri`, then commit. For bootstrap ingestion.
    pub async fn write_into_registry(
        &self,
        uri: &Uri,
        content: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let path = self.path_for_uri(uri).await?;
        tokio::fs::write(&path, content).await?;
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

    pub async fn content(
        &self,
        uri_str: &str,
        json_path: Option<&str>,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let raw = self.data_uri(uri_str).await?;
        let p = PathBuf::from(&raw);
        if !p.exists() {
            return Err(Box::new(MissingArtifact {
                key: uri_str.to_string(),
            }));
        }
        let text = tokio::fs::read_to_string(&p).await?;
        log::debug!("content({:?}) read {} bytes", uri_str, text.len());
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

    pub async fn is_registered(&self, key: &str) -> bool {
        self.read_registry_json().await.contains_key(key)
    }

    pub async fn keys(&self) -> Vec<String> {
        self.read_registry_json().await.into_keys().collect()
    }

    /// Strict registry read for existence queries: an absent registry is
    /// empty, anything else unreadable is an error.
    pub(super) async fn read_registry_strict(&self) -> std::io::Result<HashMap<String, String>> {
        let mut registry = match tokio::fs::read_to_string(self.registry_path()).await {
            Ok(content) => serde_json::from_str(&content).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "artifact registry is corrupt",
                )
            }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Only a missing registry in an existing store is empty. A
                // dangling registry symlink or vanished store is a broken query.
                match tokio::fs::symlink_metadata(self.registry_path()).await {
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        tokio::fs::metadata(self.root_dir()).await?;
                        Ok(HashMap::new())
                    }
                    Err(err) => Err(err),
                    Ok(_) => Err(e),
                }
            }
            Err(e) => Err(e),
        }?;
        progress::merge_outputs(
            &self
                .read_checkpoint()
                .and_then(|snapshot| snapshot.decode_object())
                .unwrap_or_default(),
            &mut registry,
        );
        Ok(registry)
    }

    pub async fn missing_artifacts(
        &self,
        uris: &[String],
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let registry = self.read_registry_strict().await?;
        let mut missing = Vec::new();
        for uri in uris {
            let present = match registry.get(uri) {
                None => false,
                Some(path) => match tokio::fs::metadata(path).await {
                    Ok(meta) => meta.is_file(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                    Err(e) => return Err(Box::new(e)),
                },
            };
            if !present {
                missing.push(uri.clone());
            }
        }
        Ok(missing)
    }

    /// Merge that prefers a direct file copy when `other` is also a
    /// [`FileSystemStateStore`], falling back to the content-based
    /// path otherwise.
    pub async fn join(
        &self,
        other: &(dyn StateStore + Sync),
        collision: Collision,
        key_prefix: Option<&str>,
    ) -> Result<usize, Box<dyn std::error::Error>> {
        // Fast path: both sides are filesystem-backed — copy files directly.
        // Also try to unwrap a ScopedFileSystemStateStore (the checkout
        // wrapper) so that merging from a scoped store hits the fast path.
        let fs: Option<&FileSystemStateStore> = other.as_any().and_then(|a| {
            a.downcast_ref::<FileSystemStateStore>().or_else(|| {
                a.downcast_ref::<ScopedFileSystemStateStore>()
                    .map(|s| &s.inner)
            })
        });
        if let Some(other_fs) = fs {
            let mut merged = 0usize;
            for key in other_fs.keys().await {
                let data_uri = other_fs.data_uri(&key).await.unwrap_or_default();
                if data_uri.is_empty() {
                    continue;
                }

                let bare = key.strip_prefix("artifact://").unwrap_or(&key);
                let dest_key = if let Some(prefix) = key_prefix {
                    format!("artifact://{}/{}", prefix, bare)
                } else {
                    key.clone()
                };

                // Collision check on primary destination key.
                if self.is_registered(&dest_key).await {
                    match collision {
                        Collision::Error => {
                            let existing = self.data_uri(&dest_key).await.unwrap_or_default();
                            return Err(Box::new(DuplicateArtifact {
                                key: dest_key,
                                existing,
                                incoming: data_uri.clone(),
                            }));
                        }
                        Collision::Ignore => continue,
                    }
                }

                // Collision check on original key when prefix is in use.
                if key_prefix.is_some() && key != dest_key && self.is_registered(&key).await {
                    match collision {
                        Collision::Error => {
                            let existing = self.data_uri(&key).await.unwrap_or_default();
                            return Err(Box::new(DuplicateArtifact {
                                key,
                                existing,
                                incoming: data_uri.clone(),
                            }));
                        }
                        Collision::Ignore => {
                            // Fall through — skip the alias below.
                        }
                    }
                }

                // Resolve source path for file artifacts;
                // register non-file URIs directly.
                if is_file_artifact(&data_uri) {
                    let src_path = PathBuf::from(&data_uri);

                    let dest_uri = Uri::parse(&dest_key).map_err(|e| {
                        Box::new(std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            format!("invalid destination URI {dest_key:?}: {e}"),
                        ))
                    })?;
                    let dest_path_str = self.path_for_uri(&dest_uri).await?;
                    let dest_path = Path::new(&dest_path_str);
                    if let Some(parent) = dest_path.parent() {
                        tokio::fs::create_dir_all(parent).await?;
                    }
                    tokio::fs::copy(&src_path, dest_path).await?;
                    self.commit(&dest_key, &dest_path_str).await?;
                    merged += 1;

                    // Alias under original key.
                    if key_prefix.is_some() && key != dest_key && !self.is_registered(&key).await {
                        self.commit(&key, &dest_path_str).await?;
                        merged += 1;
                    }
                } else {
                    // Non-file artifact (e.g. http://, s3://): register the URI
                    // string directly without a file copy.
                    self.commit(&dest_key, &data_uri).await?;
                    merged += 1;

                    if key_prefix.is_some() && key != dest_key && !self.is_registered(&key).await {
                        self.commit(&key, &data_uri).await?;
                        merged += 1;
                    }
                }
            }
            return Ok(merged);
        }

        // Fallback: content-based merge.
        join_state_via_content(self, other, collision, key_prefix).await
    }

    /// Produce a localized store containing only the given keys.
    pub async fn checkout_registry(
        &self,
        keys: &[String],
    ) -> Result<Checkout, Box<dyn std::error::Error>> {
        let temp_dir = std::sync::Arc::new(tempfile::TempDir::new()?);
        let artifact_dir = temp_dir.path().join("artifacts");
        tokio::fs::create_dir_all(&artifact_dir).await?;
        let new_store = FileSystemStateStore {
            writers: self.writers.clone(),
            root: StateRoot::Checkout(temp_dir),
        };
        let mut allowed = HashSet::new();

        for key in keys {
            if self.is_registered(key).await {
                let data_uri = self.data_uri(key).await?;
                let uri = Uri::parse(key).map_err(|e| {
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("invalid key URI {key:?}: {e}"),
                    ))
                })?;

                if is_file_artifact(&data_uri) {
                    // Copy the file directly (handles binary artifacts).
                    let src_path = PathBuf::from(&data_uri);
                    new_store.copy_into_registry(&uri, &src_path).await?;
                } else {
                    // Non-file artifact: read content as string and write.
                    let content = self.content(key, None).await?;
                    new_store.write_into_registry(&uri, &content).await?;
                }
            } else {
                // Key is not yet registered — pre-create the path so that
                // path_for_uri works and the agent/exec can write to it.
                // Do NOT commit — the stage's commit_agent/commit_exec will
                // do that after the file is produced.
                let uri = Uri::parse(key).map_err(|e| {
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("invalid key URI {key:?}: {e}"),
                    ))
                })?;
                let path = new_store.path_for_uri(&uri).await?;
                // Create parent dirs so the agent/exec can write the file.
                if let Some(parent) = Path::new(&path).parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }
            }
            allowed.insert(key.clone());
        }

        Ok(Checkout {
            store: Box::new(ScopedFileSystemStateStore {
                inner: new_store,
                allowed_keys: allowed,
            }),
            artifact_dir,
        })
    }

    /// Seed a forked child's registry from this parent, remapping file paths
    /// that point inside `parent_ad` to point into `child_ad` instead.
    /// When `clear_first` the child registry is cleared before seeding.
    pub(super) async fn seed_fork_registry(
        &self,
        child: &FileSystemStateStore,
        child_ad: &Path,
        parent_ad: &Path,
        clear_first: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let parent_registry = self.read_registry_json().await;
        if parent_registry.is_empty() && !clear_first {
            return Ok(());
        }
        let parent_ad_str = parent_ad.to_string_lossy().to_string();
        let child_ad = child_ad.to_path_buf();
        child
            .locked_write(move |data| {
                if clear_first {
                    data.clear();
                }
                for (key, path) in &parent_registry {
                    if is_file_artifact(path) && path.starts_with(&parent_ad_str) {
                        let rel = path.strip_prefix(&parent_ad_str).unwrap_or(path);
                        let rel = rel.trim_start_matches('/');
                        data.insert(
                            key.clone(),
                            child_ad.join(rel).to_string_lossy().to_string(),
                        );
                    } else {
                        data.insert(key.clone(), path.clone());
                    }
                }
                Ok(())
            })
            .await
    }

    /// Seed a new attempt's registry with only the given keys, copying file
    /// artifacts from the parent attempt into the child attempt's artifact
    /// directory.
    pub(super) async fn seed_fork_registry_keys(
        &self,
        child: &FileSystemStateStore,
        child_ad: &Path,
        keys: &[String],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let parent_registry = self.read_registry_json().await;
        if parent_registry.is_empty() {
            return Ok(());
        }
        // Registry file paths are canonicalized by path_for_uri. Resolve the
        // parent directory the same way so symlink aliases (e.g. /var on macOS)
        // cannot leave a child bound to artifacts in its parent attempt.
        let parent_ad = tokio::fs::canonicalize(self.artifact_dir()).await?;
        let parent_ad_str = parent_ad.to_string_lossy().to_string();

        // Copy preserved files before writing registry bindings.
        // Track which file-artifact keys were successfully copied so the
        // registry-write loop below only inserts child paths for actual
        // copies — keys whose source files were missing are omitted so
        // that `skip_if_exists` will re-run the producing stage.
        let mut copied: HashSet<String> = HashSet::new();
        for key in keys {
            let Some(path) = parent_registry.get(key) else {
                continue;
            };
            if is_file_artifact(path) && path.starts_with(&parent_ad_str) {
                let src = Path::new(path);
                if src.is_file() {
                    let rel = path.strip_prefix(&parent_ad_str).unwrap_or(path);
                    let rel = rel.trim_start_matches('/');
                    let dest = child_ad.join(rel);
                    if let Some(parent) = dest.parent() {
                        tokio::fs::create_dir_all(parent).await?;
                    }
                    tokio::fs::copy(src, &dest).await?;
                    copied.insert(key.clone());
                }
            }
        }

        let keys = keys.to_vec();
        let child_ad = child_ad.to_path_buf();
        child
            .locked_write(move |data| {
                for key in &keys {
                    let Some(path) = parent_registry.get(key) else {
                        continue;
                    };
                    if is_file_artifact(path) && path.starts_with(&parent_ad_str) {
                        // Only insert a child-path binding when the file was
                        // actually copied; skip the key otherwise so the
                        // stage that produces it will re-run.
                        if !copied.contains(key.as_str()) {
                            continue;
                        }
                        let rel = path.strip_prefix(&parent_ad_str).unwrap_or(path);
                        let rel = rel.trim_start_matches('/');
                        data.insert(
                            key.clone(),
                            child_ad.join(rel).to_string_lossy().to_string(),
                        );
                    } else {
                        data.insert(key.clone(), path.clone());
                    }
                }
                Ok(())
            })
            .await
    }
}
