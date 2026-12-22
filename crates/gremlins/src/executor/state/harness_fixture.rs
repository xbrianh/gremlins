//! Exact-path storage setup for the shared worker harness.

use std::path::{Path, PathBuf};

use super::{contracts::StateStore, durable, filesystem::FileSystemStateStore};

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
    exact_worker_store(directory)
}

pub(in crate::executor) fn exact_worker_store(
    directory: PathBuf,
) -> Box<dyn StateStore + Send + Sync> {
    Box::new(FileSystemStateStore::from_path(directory))
}

pub(in crate::executor) fn log_reader_directory(id: &str) -> PathBuf {
    let directory = durable::attempt_dir_path(id, 1);
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

pub(in crate::executor) fn seed_log_reader_checkpoint(directory: &Path, id: &str) {
    let checkpoint = serde_json::json!({"id": id});
    durable::write_state(directory, checkpoint.as_object().unwrap()).unwrap();
}
