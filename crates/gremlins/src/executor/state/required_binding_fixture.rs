//! Fixed physical preparations and observations for required binding scenarios.

use super::contracts::StateStore;
use super::filesystem::FileSystemStateStore;
use super::memory_store::MemoryStore;
use crate::test_support::Sandbox;
use std::path::PathBuf;

type Store = Box<dyn StateStore + Send + Sync>;

fn seed(sandbox: &Sandbox, key: &str, bytes: &[u8]) -> PathBuf {
    assert!(matches!(
        key,
        "gr-seed-parent" | "gr-seed-child" | "gr-binding-parent" | "gr-aliased-parent"
    ));
    super::validate_namespace_key(key).unwrap();
    let directory = sandbox.path().join("state").join(format!("{key}-0001"));
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::create_dir_all(directory.join("artifacts")).unwrap();
    std::fs::write(directory.join("state.json"), bytes).unwrap();
    directory
}

pub(in crate::executor::ownership) fn seed_parent(sandbox: &Sandbox, bytes: &[u8]) {
    seed(sandbox, "gr-seed-parent", bytes);
}

pub(in crate::executor::ownership) fn seed_child(sandbox: &Sandbox, bytes: &[u8]) {
    seed(sandbox, "gr-seed-child", bytes);
}

pub(in crate::executor::ownership) fn binding_sources(
    sandbox: &Sandbox,
    bytes: &[u8],
) -> (Store, Store) {
    let directory = seed(sandbox, "gr-binding-parent", bytes);
    (
        Box::new(FileSystemStateStore::from_path(directory)),
        Box::new(MemoryStore::default()),
    )
}

pub(in crate::executor::ownership) fn raw_registry(store: &dyn StateStore) -> Vec<u8> {
    store.read_blob(super::blob_names::REGISTRY).unwrap()
}

pub(in crate::executor::ownership) async fn observe_raw_binding_admission(store: &dyn StateStore) {
    for name in ["a..b", "a."] {
        drop(
            store
                .observe_binding_source(name, "discard-me")
                .await
                .unwrap(),
        );
    }
}

pub(in crate::executor::ownership) struct AliasEvidence {
    alias: PathBuf,
}

pub(in crate::executor::ownership) fn aliased_parent(
    sandbox: &Sandbox,
    bytes: &[u8],
) -> (Store, AliasEvidence) {
    let directory = seed(sandbox, "gr-aliased-parent", bytes);
    let alias = sandbox.path().join("parent-alias");
    std::os::unix::fs::symlink(directory, &alias).unwrap();
    let store = FileSystemStateStore::from_path(alias.clone());
    (Box::new(store), AliasEvidence { alias })
}

impl AliasEvidence {
    pub(in crate::executor::ownership) fn nested_binding(&self) -> String {
        self.alias
            .join("artifacts/nested/.//payload.bin")
            .to_str()
            .unwrap()
            .to_owned()
    }

    pub(in crate::executor::ownership) fn create_external_sibling(&self, bytes: &[u8]) -> String {
        let external = self.alias.join("artifacts-sibling/external.bin");
        std::fs::create_dir_all(external.parent().unwrap()).unwrap();
        std::fs::write(&external, bytes).unwrap();
        external.to_str().unwrap().to_owned()
    }
}
