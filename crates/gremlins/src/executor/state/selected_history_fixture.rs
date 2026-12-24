use super::backend::{self, Registration};
use super::contracts::{CheckpointWrite, StateStore};
use super::filesystem::FileSystemStateStore;
use super::memory_store::MemoryStore;
use super::FamilyLocation;
use serde_json::{Map, Value};
use std::path::PathBuf;

pub(in crate::executor::ownership) struct DiskEvidence {
    original: PathBuf,
    successor: PathBuf,
}

pub(in crate::executor::ownership) fn disk(
    key: &str,
    initial: &Map<String, Value>,
) -> (Box<dyn StateStore>, DiskEvidence) {
    super::validate_namespace_key(key).unwrap();
    let store = FileSystemStateStore::create(key, initial, false).unwrap();
    let evidence = DiskEvidence {
        original: store.root_dir().to_owned(),
        successor: super::durable::attempt_dir_path(key, 2),
    };
    assert_eq!(evidence.original, super::durable::attempt_dir_path(key, 1));
    (Box::new(store), evidence)
}

impl DiskEvidence {
    pub(in crate::executor::ownership) fn assert_selected_original(
        &self,
        location: FamilyLocation,
    ) {
        let selected = location.into_managed_store();
        assert_eq!(selected.root_dir(), self.original);
    }

    pub(in crate::executor::ownership) fn assert_selected_successor(
        &self,
        location: FamilyLocation,
    ) {
        let selected = location.into_managed_store();
        assert_eq!(selected.root_dir(), self.successor);
    }

    pub(in crate::executor::ownership) fn assert_successor_absent(&self) {
        assert!(!self.successor.exists());
    }
}

pub(in crate::executor::ownership) struct MemoryRegistration {
    _registration: Registration,
}

pub(in crate::executor::ownership) fn registered_memory(
    initial: &[u8],
) -> (Box<dyn StateStore>, MemoryRegistration) {
    let memory = MemoryStore::default();
    let predecessor = memory.read_checkpoint().unwrap();
    assert_eq!(
        memory
            .replace_checkpoint(predecessor.version(), initial)
            .unwrap(),
        CheckpointWrite::Applied
    );
    let registration = MemoryRegistration {
        _registration: backend::register_memory("publication-stale-fork", &memory),
    };
    (Box::new(memory), registration)
}
