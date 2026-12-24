use super::contracts::{
    live_test_lease, CheckpointDestination, PreparedNamespace, StateError, StateStore, WriterLease,
};
use super::durable::{acquire_lock, with_replace_probe, ReplaceFault};
use super::filesystem::FileSystemStateStore;
use std::path::PathBuf;
use std::sync::Arc;

pub(in crate::executor::ownership) struct TemporaryOwner {
    _directory: tempfile::TempDir,
}

pub(in crate::executor::ownership) struct PhysicalEvidence {
    root: PathBuf,
    source: PathBuf,
    registry: PathBuf,
    artifacts: PathBuf,
}

fn initialize(root: PathBuf, empty: &[u8]) -> Arc<FileSystemStateStore> {
    std::fs::create_dir_all(&root).unwrap();
    let store = Arc::new(FileSystemStateStore::from_path(root));
    store
        .begin_initialization()
        .unwrap()
        .install(empty)
        .unwrap();
    store
}

pub(in crate::executor::ownership) fn main_store(
    empty: &[u8],
) -> (TemporaryOwner, Arc<dyn StateStore>, PhysicalEvidence) {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("main");
    let source = directory.path().join("source");
    let store = initialize(root.clone(), empty);
    (
        TemporaryOwner {
            _directory: directory,
        },
        store.clone(),
        PhysicalEvidence {
            root,
            source,
            registry: store.registry_path(),
            artifacts: store.artifact_dir(),
        },
    )
}

pub(in crate::executor::ownership) fn root_store(
    empty: &[u8],
) -> (TemporaryOwner, Arc<dyn StateStore>, RootRegistryGuard) {
    let directory = tempfile::tempdir().unwrap();
    let store = initialize(directory.path().to_owned(), empty);
    let guard = RootRegistryGuard {
        _lock: acquire_lock(&store.registry_path()).unwrap(),
    };
    (
        TemporaryOwner {
            _directory: directory,
        },
        store,
        guard,
    )
}

pub(in crate::executor::ownership) struct RootRegistryGuard {
    _lock: std::fs::File,
}

pub(in crate::executor::ownership) struct RegistryGuard {
    _lock: std::fs::File,
    registry: PathBuf,
    artifacts: PathBuf,
}

impl PhysicalEvidence {
    pub(in crate::executor::ownership) fn lock_registry(&self) -> RegistryGuard {
        RegistryGuard {
            _lock: acquire_lock(&self.registry).unwrap(),
            registry: self.registry.clone(),
            artifacts: self.artifacts.clone(),
        }
    }

    pub(in crate::executor::ownership) fn staged_source(&self, bytes: &[u8]) -> ReopenTicket {
        std::fs::write(&self.source, bytes).unwrap();
        ReopenTicket {
            root: self.root.clone(),
            source: self.source.clone(),
        }
    }

    pub(in crate::executor::ownership) fn assert_empty_artifacts(&self) {
        assert_eq!(std::fs::read_dir(&self.artifacts).unwrap().count(), 0);
    }
}

impl RegistryGuard {
    pub(in crate::executor::ownership) fn witness_staged_bytes(&self, bytes: &[u8]) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let staged = std::fs::read_dir(&self.artifacts)
                .into_iter()
                .flatten()
                .filter_map(Result::ok)
                .any(|entry| {
                    std::fs::read(entry.path().join("0")).is_ok_and(|found| found == bytes)
                });
            if staged {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "staging waited for registry lock"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    pub(in crate::executor::ownership) fn write_winning_registry(&self, bytes: &[u8]) {
        std::fs::write(&self.registry, bytes).unwrap();
    }
}

pub(in crate::executor::ownership) struct ReopenTicket {
    root: PathBuf,
    source: PathBuf,
}

impl ReopenTicket {
    pub(in crate::executor::ownership) fn publish(
        self,
        operation: impl FnOnce(&WriterLease, &dyn CheckpointDestination, &str) -> Result<(), StateError>,
    ) -> Result<(), StateError> {
        let (lease, _owner) = live_test_lease();
        let source = self.source.to_string_lossy().into_owned();
        let destination = FileSystemStateStore::from_path(self.root);
        operation(&lease, &destination, &source)
    }
}

pub(in crate::executor::ownership) struct RenamedCheckpoint {
    creator: Arc<FileSystemStateStore>,
    source: PathBuf,
    moved: PathBuf,
}

pub(in crate::executor::ownership) fn renamed_checkpoint_store(
    empty: &[u8],
) -> (TemporaryOwner, Arc<dyn StateStore>, RenamedCheckpoint) {
    let directory = tempfile::tempdir().unwrap();
    let creator = initialize(directory.path().join("main"), empty);
    let evidence = RenamedCheckpoint {
        creator: creator.clone(),
        source: directory.path().join("source"),
        moved: directory.path().join("renamed-checkpoint"),
    };
    (
        TemporaryOwner {
            _directory: directory,
        },
        creator,
        evidence,
    )
}

impl RenamedCheckpoint {
    pub(in crate::executor::ownership) fn write_source(&self, bytes: &[u8]) {
        std::fs::write(&self.source, bytes).unwrap();
    }

    pub(in crate::executor::ownership) fn publish_with_rename_fault(
        &self,
        operation: impl FnOnce(&WriterLease, &dyn CheckpointDestination, &str) -> Result<(), StateError>,
    ) -> Result<(), StateError> {
        let checkpoint = self.creator.state_file();
        let moved = self.moved.clone();
        let (lease, _owner) = live_test_lease();
        let source = self.source.to_string_lossy().into_owned();
        with_replace_probe(
            Box::new(move |path, point| {
                if path == checkpoint && point == ReplaceFault::BeforeDirectorySync {
                    std::fs::rename(path, &moved)?;
                    return Err(StateError::Other(
                        "checkpoint unavailable after rename".into(),
                    ));
                }
                Ok(())
            }),
            || operation(&lease, self.creator.as_ref(), &source),
        )
    }

    pub(in crate::executor::ownership) fn restore_checkpoint(&self) {
        std::fs::rename(&self.moved, self.creator.state_file()).unwrap();
    }
}
