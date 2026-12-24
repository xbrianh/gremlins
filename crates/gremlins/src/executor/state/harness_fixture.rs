//! Owner-bound physical preparation for named worker scenarios.

use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use super::{contracts::StateStore, durable, filesystem::FileSystemStateStore};
use crate::test_support::Sandbox;
use tempfile::TempDir;

pub(in crate::executor) fn persistent_fixture(
    id: &str,
    initial: &Map<String, Value>,
) -> Box<dyn StateStore + Send + Sync> {
    super::create(id, initial, false).unwrap()
}

pub(in crate::executor::ownership) struct CleanupFixture {
    directory: PathBuf,
}

impl CleanupFixture {
    pub(in crate::executor::ownership) fn new(
        owner: &TempDir,
        id: &str,
        initial: &Map<String, Value>,
    ) -> Self {
        super::validate_namespace_key(id).unwrap();
        let root = owner.path().join("state");
        std::fs::create_dir_all(&root).unwrap();
        let directory = root.join(id);
        std::fs::create_dir(&directory).unwrap();
        std::fs::create_dir(directory.join("artifacts")).unwrap();
        durable::write_state(&directory, initial).unwrap();
        Self { directory }
    }

    pub(in crate::executor::ownership) fn exists(&self) -> bool {
        self.directory.exists()
    }

    pub(in crate::executor::ownership) fn is_dir(&self) -> bool {
        self.directory.is_dir()
    }

    pub(in crate::executor::ownership) fn closed_is_file(&self) -> bool {
        super::marker_fixture::closed_is_file(&self.directory)
    }

    pub(in crate::executor::ownership) fn open(&self) -> Box<dyn StateStore + Send + Sync> {
        Box::new(FileSystemStateStore::from_path(self.directory.clone()))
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

pub(in crate::executor::ownership) fn seeded_worker_store(
    sandbox: &Sandbox,
    id: &str,
    initial: &Map<String, Value>,
) -> Box<dyn StateStore + Send + Sync> {
    let directory = fresh_first_attempt(sandbox, id);
    std::fs::create_dir(directory.join("artifacts")).unwrap();
    durable::write_state(&directory, initial).unwrap();
    Box::new(FileSystemStateStore::from_path(directory))
}

fn first_attempt(sandbox: &Sandbox, id: &str) -> PathBuf {
    super::validate_namespace_key(id).unwrap();
    let key = format!("{id}-0001");
    super::validate_namespace_key(&key).unwrap();
    sandbox.path().join("state").join(key)
}

pub(super) fn fresh_first_attempt(sandbox: &Sandbox, id: &str) -> PathBuf {
    let directory = first_attempt(sandbox, id);
    std::fs::create_dir_all(directory.parent().unwrap()).unwrap();
    std::fs::create_dir(&directory).unwrap();
    directory
}

pub(in crate::executor::ownership) struct LogReaderSeed(PathBuf);
impl LogReaderSeed {
    pub(in crate::executor::ownership) fn install(self, initial: &Map<String, Value>) {
        durable::write_state(&self.0, initial).unwrap();
    }
}

pub(in crate::executor::ownership) fn prepare_log_reader(
    sandbox: &Sandbox,
) -> (Box<dyn StateStore + Send + Sync>, LogReaderSeed) {
    let directory = fresh_first_attempt(sandbox, "gr-log-reader");
    (
        Box::new(FileSystemStateStore::from_path(directory.clone())),
        LogReaderSeed(directory),
    )
}

pub(in crate::executor::ownership) fn unseeded_other_reader(
    sandbox: &Sandbox,
) -> Box<dyn StateStore + Send + Sync> {
    Box::new(FileSystemStateStore::from_path(first_attempt(
        sandbox,
        "gr-other-reader",
    )))
}

pub(in crate::executor::ownership) struct PreparedLimits<'a> {
    sandbox: &'a Sandbox,
    directory: PathBuf,
}
impl PreparedLimits<'_> {
    pub(in crate::executor::ownership) fn open(self) -> Box<dyn StateStore + Send + Sync> {
        let _owner = self.sandbox;
        Box::new(FileSystemStateStore::from_path(self.directory))
    }
}
pub(in crate::executor::ownership) fn prepare_large_limits<'a>(
    sandbox: &'a Sandbox,
    initial: &Map<String, Value>,
) -> PreparedLimits<'a> {
    super::validate_namespace_key("large-state").unwrap();
    let directory = sandbox.path().join("large-state");
    std::fs::create_dir(&directory).unwrap();
    std::fs::create_dir(directory.join("artifacts")).unwrap();
    durable::write_state(&directory, initial).unwrap();
    PreparedLimits { sandbox, directory }
}

pub(in crate::executor::ownership) struct BoundaryEvidence<'a>(&'a TempDir);
impl BoundaryEvidence<'_> {
    pub(in crate::executor::ownership) fn checkpoint_text(&self) -> String {
        std::fs::read_to_string(self.0.path().join("state.json")).unwrap()
    }
}
pub(in crate::executor::ownership) fn prepare_failed_boundary<'a>(
    owner: &'a TempDir,
    initial: &str,
) -> (Box<dyn StateStore + Send + Sync>, BoundaryEvidence<'a>) {
    durable::obstruct_boundary_checkpoint(owner.path(), initial);
    (
        Box::new(FileSystemStateStore::from_path(owner.path().to_path_buf())),
        BoundaryEvidence(owner),
    )
}

pub(in crate::executor::ownership) fn unseeded_task_worker(
    owner: &TempDir,
) -> Box<dyn StateStore + Send + Sync> {
    Box::new(FileSystemStateStore::from_path(owner.path().to_path_buf()))
}
