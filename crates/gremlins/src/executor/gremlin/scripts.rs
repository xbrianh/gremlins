use std::path::{Component, Path};
use std::sync::Arc;

use super::Gremlin;
use crate::config;
use crate::definition::StaticDefinition;
use crate::executor::RunError;
use gremlins_state::contracts::{StateError, StateStore};

const SAVED_PREFIX: &str = "bin/";

pub(super) async fn saved_script_names(store: &dyn StateStore) -> Result<Vec<String>, StateError> {
    store.list_blobs(SAVED_PREFIX).await
}

pub(super) async fn save_scripts(path: &Path, store: &dyn StateStore) -> Result<(), RunError> {
    let root = StaticDefinition::overlay_for(path).join("bin");
    match tokio::fs::symlink_metadata(&root).await {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(path_error(&root, error)),
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => return Err(path_error(&root, "not a directory")),
    }
    save_directory(&root, &root, store).await
}

fn path_error(path: &Path, error: impl std::fmt::Display) -> RunError {
    RunError::Message(format!("scripts {}: {error}", path.display()))
}

async fn save_directory(
    root: &Path,
    directory: &Path,
    store: &dyn StateStore,
) -> Result<(), RunError> {
    let mut entries = tokio::fs::read_dir(directory)
        .await
        .map_err(|e| path_error(directory, e))?;
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|e| path_error(directory, e))?
    {
        let path = entry.path();
        let file_type = entry.file_type().await.map_err(|e| path_error(&path, e))?;
        if file_type.is_dir() {
            Box::pin(save_directory(root, &path, store)).await?;
        } else if file_type.is_file()
            || (file_type.is_symlink()
                && tokio::fs::metadata(&path)
                    .await
                    .map_err(|e| path_error(&path, e))?
                    .is_file())
        {
            let bytes = tokio::fs::read(&path)
                .await
                .map_err(|e| path_error(&path, e))?;
            let relative = path.strip_prefix(root).unwrap();
            let relative = relative
                .to_str()
                .ok_or_else(|| path_error(&path, "non-UTF-8 path"))?;
            if !store
                .publish_blob_if_absent(&format!("{SAVED_PREFIX}{relative}"), bytes)
                .await
                .map_err(|e| path_error(&path, e))?
            {
                return Err(path_error(&path, "blob already exists"));
            }
        } else {
            return Err(path_error(&path, "not a file or directory"));
        }
    }
    Ok(())
}

impl Gremlin {
    /// Materialize this run's saved scripts, retaining them until the last owner drops.
    pub async fn materialize_scripts(&self) -> Result<Arc<tempfile::TempDir>, RunError> {
        if let Some(scripts) = &self.scripts {
            return Ok(scripts.clone());
        }
        Self::materialize_scripts_in(self.state.as_ref(), &self.location.0).await
    }
}

pub(super) async fn materialize_scripts(
    state: &dyn StateStore,
) -> Result<Arc<tempfile::TempDir>, RunError> {
    materialize_scripts_with(
        state,
        |id| async move { super::discovery::required(&id).await },
    )
    .await
}

pub(super) async fn materialize_scripts_with<F>(
    state: &dyn StateStore,
    open: impl Fn(String) -> F,
) -> Result<Arc<tempfile::TempDir>, RunError>
where
    F: std::future::Future<Output = Result<Box<dyn StateStore + Send + Sync>, RunError>>,
{
    let mut ancestor = None;
    let mut parent = super::recorded_parent_id(state).await?;
    let mut seen = std::collections::HashSet::new();
    while !parent.is_empty() {
        if !seen.insert(parent.clone()) {
            return Err(RunError::Message("cyclic script ancestry".into()));
        }
        let store = open(parent).await?;
        parent = super::recorded_parent_id(store.as_ref()).await?;
        ancestor = Some(store);
    }
    write_scripts(ancestor.as_ref().map_or(state, |store| store.as_ref())).await
}

async fn write_scripts(store: &dyn StateStore) -> Result<Arc<tempfile::TempDir>, RunError> {
    let directory = tokio::task::spawn_blocking(|| {
        let root = config::work_root();
        std::fs::create_dir_all(&root)?;
        tempfile::Builder::new()
            .prefix("gremlins-bin-")
            .tempdir_in(root)
            .map(Arc::new)
    })
    .await
    .map_err(|error| RunError::Message(format!("scripts: {error}")))??;
    for entry in saved_script_names(store).await? {
        let relative = relative_script(&entry)
            .map_err(|error| RunError::Message(format!("scripts {error}")))?;
        let path = directory.path().join(relative);
        let retained = directory.clone();
        let parent_path = path.clone();
        tokio::task::spawn_blocking(move || {
            let _directory = retained;
            std::fs::create_dir_all(parent_path.parent().unwrap())
                .map_err(|e| path_error(&parent_path, e))
        })
        .await
        .map_err(|error| RunError::Message(format!("scripts: {error}")))??;
        let bytes = store.read_blob(&entry).await?;
        let retained = directory.clone();
        tokio::task::spawn_blocking(move || {
            let _directory = retained;
            std::fs::write(&path, bytes).map_err(|e| path_error(&path, e))?;
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
                .map_err(|e| path_error(&path, e))
        })
        .await
        .map_err(|error| RunError::Message(format!("scripts: {error}")))??;
    }
    Ok(directory)
}

fn relative_script(name: &str) -> Result<&Path, String> {
    let original = Path::new(name);
    let relative = original
        .strip_prefix(SAVED_PREFIX.trim_end_matches('/'))
        .map_err(|error| format!("{}: {error}", original.display()))?;
    if relative
        .components()
        .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(format!("{}: invalid script path", original.display()));
    }
    Ok(relative)
}
