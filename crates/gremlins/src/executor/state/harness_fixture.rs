//! Shared exact-path fixture opens and worker-specific storage preparation.

use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use super::{contracts::StateStore, durable, filesystem::FileSystemStateStore};

pub(in crate::executor) fn persistent_fixture(
    id: &str,
    initial: &Map<String, Value>,
) -> Box<dyn StateStore + Send + Sync> {
    super::create(id, initial, false).unwrap()
}

pub(in crate::executor) struct CleanupFixture {
    directory: PathBuf,
}

impl CleanupFixture {
    pub(in crate::executor) fn new(root: &Path, id: &str) -> Self {
        let directory = root.join("state").join(id);
        std::fs::create_dir_all(directory.join("artifacts")).unwrap();
        seed_identity_checkpoint(&directory, id);
        Self { directory }
    }

    pub(in crate::executor) fn exists(&self) -> bool {
        self.directory.exists()
    }

    pub(in crate::executor) fn is_dir(&self) -> bool {
        self.directory.is_dir()
    }

    pub(in crate::executor) fn closed_is_file(&self) -> bool {
        super::marker_fixture::closed_is_file(&self.directory)
    }

    pub(in crate::executor) fn open(&self) -> Box<dyn StateStore + Send + Sync> {
        open_fixture_at(self.directory.clone())
    }
}

pub(in crate::executor) fn first_child_checkpoint_text(root: &Path, child_id: &str) -> String {
    std::fs::read_to_string(
        root.join("state")
            .join(format!("{child_id}-0001"))
            .join("state.json"),
    )
    .unwrap_or_else(|error| panic!("{child_id}: {error}"))
}

pub(in crate::executor) fn seeded_worker_store(
    id: &str,
    model: &str,
) -> Box<dyn StateStore + Send + Sync> {
    let directory = durable::attempt_dir_path(id, 1);
    std::fs::create_dir_all(directory.join("artifacts")).unwrap();
    let checkpoint = serde_json::json!({
        "id": id, "attempt": "test-0001", "stage": "starting", "model": model
    });
    durable::write_state(&directory, checkpoint.as_object().unwrap()).unwrap();
    open_fixture_at(directory)
}

pub(crate) fn open_fixture_at(directory: PathBuf) -> Box<dyn StateStore + Send + Sync> {
    Box::new(FileSystemStateStore::from_path(directory))
}

pub(in crate::executor) fn log_reader_directory(id: &str) -> PathBuf {
    let directory = durable::attempt_dir_path(id, 1);
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

pub(in crate::executor) fn seed_identity_checkpoint(directory: &Path, id: &str) {
    let checkpoint = serde_json::json!({"id": id});
    durable::write_state(directory, checkpoint.as_object().unwrap()).unwrap();
}
