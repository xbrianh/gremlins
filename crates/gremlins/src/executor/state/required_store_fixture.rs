//! Physical preparations and independent evidence for required-store scenarios.

use super::backend::{self, Registration};
use super::contracts::{PreparedNamespace, StateStore};
use super::filesystem::FileSystemStateStore;
use super::memory_store::MemoryStore;
use crate::test_support::Sandbox;
use std::path::PathBuf;
use std::sync::Arc;

type Store = Box<dyn StateStore + Send + Sync>;

pub(in crate::executor::ownership) struct TestEvidence {
    directory: PathBuf,
}

pub(in crate::executor::ownership) fn seed_test(sandbox: &Sandbox, bytes: &[u8]) -> TestEvidence {
    let key = "gr-test";
    super::validate_namespace_key(key).unwrap();
    let directory = sandbox.path().join("state").join(format!("{key}-0001"));
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::create_dir_all(directory.join("artifacts")).unwrap();
    std::fs::write(directory.join("state.json"), bytes).unwrap();
    TestEvidence { directory }
}

impl TestEvidence {
    pub(in crate::executor::ownership) fn assert_no_bail_entries(&self) {
        assert!(std::fs::read_dir(&self.directory).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("bail_")
        }));
    }

    pub(in crate::executor::ownership) fn a1_exists(&self) -> bool {
        self.directory.join("bail_a1.json").exists()
    }

    pub(in crate::executor::ownership) fn assert_no_blob_leftovers(&self) {
        let leftovers: Vec<String> = std::fs::read_dir(&self.directory)
            .unwrap()
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().to_string())
            .filter(|name| name.starts_with(".blob_"))
            .collect();
        assert!(leftovers.is_empty(), "leftover temp files: {leftovers:?}");
    }

    pub(in crate::executor::ownership) fn damage_a1(&self, bytes: &[u8]) {
        super::marker_fixture::write_diagnostic_bytes(&self.directory, "a1", bytes).unwrap();
    }
}

pub(in crate::executor::ownership) struct ExistingEvidence {
    directory: PathBuf,
}

pub(in crate::executor::ownership) fn seed_existing(
    sandbox: &Sandbox,
    bytes: &[u8],
) -> ExistingEvidence {
    let key = "existing";
    super::validate_namespace_key(key).unwrap();
    let directory = sandbox.path().join("state").join(format!("{key}-0001"));
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("state.json"), bytes).unwrap();
    ExistingEvidence { directory }
}

impl ExistingEvidence {
    pub(in crate::executor::ownership) fn assert_display(&self, display: &str) {
        assert_eq!(display, self.directory.display().to_string());
    }
}

pub(in crate::executor::ownership) struct StrictEvidence {
    directory: tempfile::TempDir,
    creator: Arc<FileSystemStateStore>,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::executor::ownership) struct DirectoryImage(Vec<PathBuf>);

pub(in crate::executor::ownership) fn strict_store() -> (Arc<dyn PreparedNamespace>, StrictEvidence)
{
    let directory = tempfile::tempdir().unwrap();
    let creator = Arc::new(FileSystemStateStore::from_path(
        directory.path().to_path_buf(),
    ));
    (creator.clone(), StrictEvidence { directory, creator })
}

impl StrictEvidence {
    pub(in crate::executor::ownership) fn damage_b(&self, bytes: &[u8]) {
        super::marker_fixture::write_diagnostic_bytes(self.directory.path(), "B", bytes).unwrap();
    }

    pub(in crate::executor::ownership) fn replace_b_with_directory(&self) {
        super::marker_fixture::replace_diagnostic_with_directory(self.directory.path(), "B")
            .unwrap();
    }

    pub(in crate::executor::ownership) fn delete_checkpoint(&self) {
        self.creator.delete_blob("state.json").unwrap();
    }

    pub(in crate::executor::ownership) fn entries(&self) -> DirectoryImage {
        DirectoryImage(super::tests::directory_entries(self.directory.path()))
    }
}

pub(in crate::executor::ownership) struct PendingVirtualRegistration {
    memory: MemoryStore,
}

pub(in crate::executor::ownership) struct VirtualRegistration {
    _registration: Registration,
}

pub(in crate::executor::ownership) fn unregistered_memory() -> (Store, PendingVirtualRegistration) {
    let memory = MemoryStore::default();
    let pending = PendingVirtualRegistration {
        memory: memory.clone(),
    };
    (Box::new(memory), pending)
}

impl PendingVirtualRegistration {
    pub(in crate::executor::ownership) fn register(self) -> VirtualRegistration {
        VirtualRegistration {
            _registration: backend::register_memory("virtual:only", &self.memory),
        }
    }
}

pub(in crate::executor::ownership) struct RoutineEvidence {
    _directory: tempfile::TempDir,
}

pub(in crate::executor::ownership) fn routine_store(
    bytes: &[u8],
) -> (Box<dyn PreparedNamespace>, RoutineEvidence, String) {
    let (directory, _) = super::tests::setup_registry();
    let store = FileSystemStateStore::from_path(directory.path().to_owned());
    let output = directory.path().join("override.bin");
    std::fs::write(&output, bytes).unwrap();
    let binding = output.to_str().unwrap().to_owned();
    (
        Box::new(store),
        RoutineEvidence {
            _directory: directory,
        },
        binding,
    )
}
