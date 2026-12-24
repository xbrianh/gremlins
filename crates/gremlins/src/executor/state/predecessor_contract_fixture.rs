//! Fixed physical evidence for predecessor and publication-order contracts.
use super::contracts::StateStore;
use super::filesystem::FileSystemStateStore;
use super::memory_store::MemoryStore;
use serde_json::{Map, Value};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;

pub(in crate::executor::ownership) struct OrderEvidence {
    root: PathBuf,
    second: PathBuf,
}

fn order(
    key: &str,
    recipe: impl FnOnce(&str) -> Map<String, Value>,
    sibling: &[u8],
) -> (Arc<dyn StateStore>, OrderEvidence) {
    assert!(matches!(
        key,
        "publication-order-false" | "publication-order-true"
    ));
    super::validate_namespace_key(key).unwrap();
    let store = FileSystemStateStore::create(key, &recipe(key), false).unwrap();
    let ninth = super::attempt_dir_path(key, 9);
    std::fs::create_dir_all(&ninth).unwrap();
    std::fs::write(ninth.join("state.json"), sibling).unwrap();
    let evidence = OrderEvidence {
        root: store.root_dir().to_owned(),
        second: super::attempt_dir_path(key, 2),
    };
    (Arc::new(store), evidence)
}

pub(in crate::executor::ownership) fn resume_first(
    recipe: impl FnOnce(&str) -> Map<String, Value>,
    sibling: &[u8],
) -> (Arc<dyn StateStore>, OrderEvidence) {
    order("publication-order-false", recipe, sibling)
}

pub(in crate::executor::ownership) fn rewind_first(
    recipe: impl FnOnce(&str) -> Map<String, Value>,
    sibling: &[u8],
) -> (Arc<dyn StateStore>, OrderEvidence) {
    order("publication-order-true", recipe, sibling)
}

impl OrderEvidence {
    pub(in crate::executor::ownership) fn remove_original_alias(&self) {
        std::fs::remove_file(self.root.join("definition.json")).unwrap();
    }

    pub(in crate::executor::ownership) fn assert_second_private(&self) {
        for name in ["definition.json", "state.json"] {
            let metadata = std::fs::metadata(self.second.join(name)).unwrap();
            assert_eq!(metadata.permissions().mode() & 0o077, 0, "{name}");
        }
    }

    pub(in crate::executor::ownership) fn assert_second_absent(&self) {
        assert!(!self.second.exists());
    }
}

pub(in crate::executor::ownership) struct AliasEvidence {
    root: PathBuf,
    memory: MemoryStore,
}

pub(in crate::executor::ownership) fn alias_only(
    fields: &Map<String, Value>,
    alias: &[u8],
) -> (Arc<dyn StateStore>, Arc<dyn StateStore>, AliasEvidence) {
    const KEY: &str = "gr-uncommitted";
    super::validate_namespace_key(KEY).unwrap();
    let disk = FileSystemStateStore::create(KEY, fields, false).unwrap();
    std::fs::write(disk.root_dir().join("definition.json"), alias).unwrap();
    let memory = MemoryStore::default();
    super::assert_checkpoint_replaced(&memory, memory.read_checkpoint().unwrap().version(), fields);
    memory
        .publish_blob_if_absent("definition.json", alias)
        .unwrap();
    let evidence = AliasEvidence {
        root: disk.root_dir().to_owned(),
        memory: memory.clone(),
    };
    (Arc::new(disk), Arc::new(memory), evidence)
}

impl AliasEvidence {
    pub(in crate::executor::ownership) fn parent_entries(&self) -> usize {
        std::fs::read_dir(self.root.parent().unwrap())
            .unwrap()
            .count()
    }

    pub(in crate::executor::ownership) fn fresh_memory(&self) -> Box<dyn StateStore> {
        Box::new(self.memory.fresh_opener()().unwrap())
    }

    pub(in crate::executor::ownership) fn remove_alias(&self) {
        std::fs::remove_file(self.root.join("definition.json")).unwrap();
    }

    pub(in crate::executor::ownership) fn checkpoint_bytes(&self) -> Vec<u8> {
        std::fs::read(self.root.join("state.json")).unwrap()
    }

    pub(in crate::executor::ownership) fn assert_disk_bytes(
        &self,
        checkpoint: &[u8],
        alias: &[u8],
    ) {
        assert_eq!(
            std::fs::read(self.root.join("state.json")).unwrap(),
            checkpoint
        );
        assert_eq!(
            std::fs::read(self.root.join("definition.json")).unwrap(),
            alias
        );
    }
}
