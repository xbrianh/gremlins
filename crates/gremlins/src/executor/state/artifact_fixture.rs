//! Physical setup for artifact and owned conversation fixtures.

use super::{contracts::StateStore, filesystem::FileSystemStateStore};

pub(crate) fn seed_artifact_fixture(
    owner: &tempfile::TempDir,
) -> Box<dyn StateStore + Send + Sync> {
    let root = owner.path();
    std::fs::create_dir_all(root.join("artifacts")).unwrap();
    std::fs::write(root.join("state.json"), b"{}").unwrap();
    Box::new(FileSystemStateStore::from_path(root.to_path_buf()))
}

pub(in crate::executor) fn ephemeral_conversation_fixture(
    id: &str,
) -> Box<dyn StateStore + Send + Sync> {
    Box::new(FileSystemStateStore::create(id, &serde_json::Map::new(), true).unwrap())
}

#[cfg(test)]
pub(crate) fn disk_conversation_fixture() -> (tempfile::TempDir, Box<dyn StateStore + Send + Sync>)
{
    let owner = tempfile::tempdir().unwrap();
    let store = Box::new(FileSystemStateStore::from_path(owner.path().to_path_buf()));
    (owner, store)
}
