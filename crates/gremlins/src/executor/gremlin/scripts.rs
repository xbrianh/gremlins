use std::path::Path;
use std::sync::Arc;

use super::Gremlin;
use crate::config;
use crate::definition::StaticDefinition;
use crate::executor::state;
use crate::executor::state::contracts::StateStore;
use crate::executor::RunError;

pub(super) fn save_scripts(path: &Path, store: &dyn StateStore) -> Result<(), RunError> {
    let root = StaticDefinition::overlay_for(path).join("bin");
    match std::fs::symlink_metadata(&root) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(path_error(&root, error)),
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => return Err(path_error(&root, "not a directory")),
    }
    save_directory(&root, &root, store)
}

fn path_error(path: &Path, error: impl std::fmt::Display) -> RunError {
    RunError::Message(format!("scripts {}: {error}", path.display()))
}

fn save_directory(root: &Path, directory: &Path, store: &dyn StateStore) -> Result<(), RunError> {
    for entry in std::fs::read_dir(directory).map_err(|e| path_error(directory, e))? {
        let entry = entry.map_err(|e| path_error(directory, e))?;
        let path = entry.path();
        let file_type = entry.file_type().map_err(|e| path_error(&path, e))?;
        if file_type.is_dir() {
            save_directory(root, &path, store)?;
        } else if file_type.is_file()
            || (file_type.is_symlink()
                && std::fs::metadata(&path)
                    .map_err(|e| path_error(&path, e))?
                    .is_file())
        {
            let bytes = std::fs::read(&path).map_err(|e| path_error(&path, e))?;
            let relative = path.strip_prefix(root).unwrap();
            let name = format!(
                "bin/{}",
                relative
                    .to_str()
                    .ok_or_else(|| path_error(&path, "non-UTF-8 path"))?
            );
            if !store
                .publish_blob_if_absent(&name, &bytes)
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
    pub fn materialize_scripts(&self) -> Result<Arc<tempfile::TempDir>, RunError> {
        if let Some(scripts) = &self.scripts {
            return Ok(scripts.clone());
        }
        materialize_scripts(self.state.as_ref())
    }
}

pub(super) fn materialize_scripts(
    state: &dyn StateStore,
) -> Result<Arc<tempfile::TempDir>, RunError> {
    let mut ancestor = None;
    let mut parent = super::recorded_parent_id(state);
    let mut seen = std::collections::HashSet::new();
    while !parent.is_empty() {
        if !seen.insert(parent.clone()) {
            return Err(RunError::Message("cyclic script ancestry".into()));
        }
        let state = state::open(&parent)?;
        parent = super::recorded_parent_id(state.as_ref());
        ancestor = Some(state);
    }
    let store = ancestor.as_ref().map_or(state, |store| store.as_ref());
    write_scripts(store)
}

pub(super) fn materialize_confirmed_scripts(
    state: &dyn StateStore,
) -> Result<Arc<tempfile::TempDir>, RunError> {
    let mut ancestor = None;
    let mut parent = fresh_parent(state)?;
    let mut seen = std::collections::HashSet::new();
    while !parent.is_empty() {
        if !seen.insert(parent.clone()) {
            return Err(RunError::Message("cyclic script ancestry".into()));
        }
        let id = super::validate_gremlin_id(&parent).map_err(RunError::Message)?;
        let (store, _) = super::confirmed_store(&id)?;
        parent = fresh_parent(store.as_ref())?;
        ancestor = Some(store);
    }
    write_scripts(ancestor.as_ref().map_or(state, |store| store.as_ref()))
}

fn fresh_parent(state: &dyn StateStore) -> Result<String, RunError> {
    let raw = state.read_checkpoint()?.decode_object()?;
    Ok(super::scalar_string(raw.get("parent_id")))
}

fn write_scripts(store: &dyn StateStore) -> Result<Arc<tempfile::TempDir>, RunError> {
    let root = config::work_root();
    std::fs::create_dir_all(&root)?;
    let directory = tempfile::Builder::new()
        .prefix("gremlins-bin-")
        .tempdir_in(root)?;
    for name in store.list_blobs("bin/")? {
        let relative = Path::new(&name)
            .strip_prefix("bin")
            .map_err(|e| path_error(Path::new(&name), e))?;
        if relative
            .components()
            .any(|c| !matches!(c, std::path::Component::Normal(_)))
        {
            return Err(path_error(Path::new(&name), "invalid script path"));
        }
        let path = directory.path().join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).map_err(|e| path_error(&path, e))?;
        std::fs::write(&path, store.read_blob(&name)?).map_err(|e| path_error(&path, e))?;
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
            .map_err(|e| path_error(&path, e))?;
    }
    Ok(Arc::new(directory))
}
