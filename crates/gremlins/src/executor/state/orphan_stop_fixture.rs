//! Physical setup for the persisted-stop handler contract.
use super::backend::{self, Registration};
use super::contracts::StateStore;
use super::filesystem::FileSystemStateStore;
use super::memory_store::MemoryStore;
use crate::core::entropy::secure_token_hex;
use serde_json::{Map, Value};
use std::path::PathBuf;
use std::sync::Arc;

type Store = Arc<dyn StateStore>;

pub(in crate::executor::ownership) struct StopEvidence {
    root: PathBuf,
    disk_before: Vec<u8>,
    _registration: Option<Registration>,
}

struct Preparation {
    key: String,
    root: PathBuf,
    disk: Store,
    memory: MemoryStore,
    disk_before: Vec<u8>,
}

fn prepare(recipe: impl FnOnce(&str) -> Map<String, Value>) -> Preparation {
    let key = format!("orphan-stop-{}", secure_token_hex(8).unwrap());
    super::validate_namespace_key(&key).unwrap();
    let initial = recipe(&key);
    let disk = FileSystemStateStore::create(&key, &initial, false).unwrap();
    let disk_before = disk.read_checkpoint().unwrap().bytes().to_vec();
    let root = disk.root_dir().to_owned();
    let memory = MemoryStore::default();
    super::assert_checkpoint_replaced(
        &memory,
        memory.read_checkpoint().unwrap().version(),
        &initial,
    );
    Preparation {
        key,
        root,
        disk: Arc::new(disk),
        memory,
        disk_before,
    }
}

pub(in crate::executor::ownership) fn registered_memory(
    recipe: impl FnOnce(&str) -> Map<String, Value>,
) -> (String, Store, Store, StopEvidence) {
    let preparation = prepare(recipe);
    let registration = backend::register_memory(&preparation.key, &preparation.memory);
    (
        preparation.key,
        preparation.disk,
        Arc::new(preparation.memory),
        StopEvidence {
            root: preparation.root,
            disk_before: preparation.disk_before,
            _registration: Some(registration),
        },
    )
}

pub(in crate::executor::ownership) fn ordinary_disk(
    recipe: impl FnOnce(&str) -> Map<String, Value>,
) -> (String, Store, Store, StopEvidence) {
    let preparation = prepare(recipe);
    (
        preparation.key,
        preparation.disk,
        Arc::new(preparation.memory),
        StopEvidence {
            root: preparation.root,
            disk_before: preparation.disk_before,
            _registration: None,
        },
    )
}

impl StopEvidence {
    pub(in crate::executor::ownership) fn assert_disk_untouched(&self) {
        assert_eq!(
            std::fs::read(self.root.join("state.json")).unwrap(),
            self.disk_before
        );
    }
}
