//! Physical setup for artifact and owned conversation fixtures.

use std::path::Path;

use super::{contracts::StateStore, filesystem::FileSystemStateStore, open_fixture_at};

pub(crate) fn seed_artifact_fixture(root: &Path) -> Box<dyn StateStore + Send + Sync> {
    std::fs::create_dir_all(root.join("artifacts")).unwrap();
    std::fs::write(root.join("state.json"), b"{}").unwrap();
    open_fixture_at(root.to_path_buf())
}

pub(in crate::executor) fn ephemeral_conversation_fixture(
    id: &str,
) -> Box<dyn StateStore + Send + Sync> {
    Box::new(FileSystemStateStore::create(id, &serde_json::Map::new(), true).unwrap())
}
