//! Fixed physical preparations for Gremlin's binding and rewind contracts.
use super::backend::{self, Registration};
use super::contracts::StateStore;
use super::filesystem::FileSystemStateStore;
use super::memory_store::MemoryStore;
use crate::core::entropy::secure_token_hex;
use serde_json::{Map, Value};
use std::path::PathBuf;
use std::sync::Arc;

type Store = Arc<dyn StateStore>;

pub(in crate::executor::ownership) fn binding_sources(
    recipe: impl FnOnce(&str) -> Map<String, Value>,
) -> (String, Store, Store) {
    let key = format!("rewind-bindings-{}", secure_token_hex(8).unwrap());
    super::validate_namespace_key(&key).unwrap();
    let initial = recipe(&key);
    let disk: Box<dyn StateStore> = super::persistent_fixture(&key, &initial);
    let memory = super::directoryless_store();
    super::assert_checkpoint_replaced(
        &memory,
        memory.read_checkpoint().unwrap().version(),
        &initial,
    );
    (key, Arc::from(disk), Arc::new(memory))
}

pub(in crate::executor::ownership) struct PendingChildRegistration {
    key: String,
    child: MemoryStore,
}

pub(in crate::executor::ownership) struct ChildRegistration {
    _registration: Registration,
}

pub(in crate::executor::ownership) fn unregistered_child(
) -> (String, Store, PendingChildRegistration) {
    let key = format!("rewind-memory-{}", secure_token_hex(8).unwrap());
    let child = MemoryStore::default();
    let pending = PendingChildRegistration {
        key: key.clone(),
        child: child.clone(),
    };
    (key, Arc::new(child), pending)
}

impl PendingChildRegistration {
    pub(in crate::executor::ownership) fn register(self) -> ChildRegistration {
        ChildRegistration {
            _registration: backend::register_memory(&self.key, &self.child),
        }
    }
}

pub(in crate::executor::ownership) struct AliasedForkEvidence {
    root: PathBuf,
}

pub(in crate::executor::ownership) fn aliased_fork(
    initial: &Map<String, Value>,
) -> (Store, AliasedForkEvidence) {
    let key = "publication-aliased-fork";
    super::validate_namespace_key(key).unwrap();
    let creator = FileSystemStateStore::create(key, initial, false).unwrap();
    let evidence = AliasedForkEvidence {
        root: creator.root_dir().to_owned(),
    };
    (Arc::new(creator), evidence)
}

impl AliasedForkEvidence {
    pub(in crate::executor::ownership) fn local_alias(&self, published: &str) -> String {
        let root = std::fs::canonicalize(&self.root).unwrap();
        let alias = format!("{}/./artifacts/nested/payload.bin", root.display());
        assert_eq!(
            std::fs::canonicalize(&alias).unwrap(),
            std::fs::canonicalize(published).unwrap()
        );
        alias
    }

    pub(in crate::executor::ownership) fn create_external_sibling(&self, bytes: &[u8]) -> String {
        let root = std::fs::canonicalize(&self.root).unwrap();
        let external = root.join("artifacts-sibling/external.bin");
        std::fs::create_dir_all(external.parent().unwrap()).unwrap();
        std::fs::write(&external, bytes).unwrap();
        std::fs::canonicalize(external)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned()
    }
}
