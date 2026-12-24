//! Physical evidence and interventions for selected successor scenarios.
use std::path::PathBuf;

use serde_json::{Map, Value};

use super::contracts::{PreparedNamespace, StateStore};
use super::durable::{self, with_replace_probe, ReplaceFault};
use super::filesystem::FileSystemStateStore;
use super::FamilyLocation;

type Store = Box<dyn StateStore + Send + Sync>;

pub(in crate::executor::ownership) struct Creator {
    root: PathBuf,
}

pub(in crate::executor::ownership) struct Siblings(Vec<PathBuf>);
pub(in crate::executor::ownership) struct CheckpointAndRegistry {
    checkpoint: Vec<u8>,
    registry: Vec<u8>,
}
pub(in crate::executor::ownership) struct BlobImage(Vec<(String, Vec<u8>)>);

impl Creator {
    pub(in crate::executor::ownership) fn create(
        id: &str,
        initial: &Map<String, Value>,
    ) -> (Store, Self) {
        super::validate_namespace_key(id).unwrap();
        let store = FileSystemStateStore::create(id, initial, false).unwrap();
        let evidence = Self {
            root: store.root_dir().to_owned(),
        };
        (Box::new(store), evidence)
    }

    pub(in crate::executor::ownership) fn exhausted(id: &str, initial: &[u8]) -> (Store, Self) {
        super::validate_namespace_key(id).unwrap();
        let root = durable::attempt_dir_path(id, 9999);
        std::fs::create_dir_all(&root).unwrap();
        let store = FileSystemStateStore::from_path(root.clone());
        store
            .begin_initialization()
            .unwrap()
            .install(initial)
            .unwrap();
        (Box::new(store), Self { root })
    }

    pub(in crate::executor::ownership) fn selected_original(
        &self,
        location: FamilyLocation,
    ) -> Store {
        let store = location.into_managed_store();
        assert_eq!(store.root_dir(), self.root);
        Box::new(store)
    }

    pub(in crate::executor::ownership) fn assert_selected_original(
        &self,
        location: FamilyLocation,
    ) {
        let store = location.into_managed_store();
        assert_eq!(store.root_dir(), self.root);
    }

    pub(in crate::executor::ownership) fn assert_selected_second(
        &self,
        location: FamilyLocation,
        id: &str,
    ) {
        super::validate_namespace_key(id).unwrap();
        let store = location.into_managed_store();
        assert_eq!(
            store.root_dir(),
            self.root.parent().unwrap().join(format!("{id}-0002"))
        );
    }

    pub(in crate::executor::ownership) fn assert_second_display(&self, display: &str, id: &str) {
        assert!(display.ends_with(&format!("{id}-0002")), "next attempt");
    }

    pub(in crate::executor::ownership) fn siblings(&self) -> Siblings {
        let mut entries = std::fs::read_dir(self.root.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<Vec<_>>();
        entries.sort();
        Siblings(entries)
    }

    pub(in crate::executor::ownership) fn assert_siblings(&self, expected: &Siblings) {
        assert_eq!(
            self.siblings().0,
            expected.0,
            "no attempt or staging entry leaked"
        );
    }

    pub(in crate::executor::ownership) fn assert_second_absent(&self, id: &str) {
        super::validate_namespace_key(id).unwrap();
        assert!(!durable::attempt_dir_path(id, 2).exists());
    }

    pub(in crate::executor::ownership) fn assert_exhausted_successor_absent(&self, id: &str) {
        super::validate_namespace_key(id).unwrap();
        assert!(!durable::attempt_dir_path(id, 10000).exists());
    }

    pub(in crate::executor::ownership) fn checkpoint_and_registry(&self) -> CheckpointAndRegistry {
        CheckpointAndRegistry {
            checkpoint: std::fs::read(self.root.join("state.json")).unwrap(),
            registry: std::fs::read(self.root.join(super::blob_names::REGISTRY)).unwrap(),
        }
    }

    pub(in crate::executor::ownership) fn assert_checkpoint_and_registry(
        &self,
        expected: &CheckpointAndRegistry,
    ) {
        let actual = self.checkpoint_and_registry();
        assert_eq!(actual.checkpoint, expected.checkpoint);
        assert_eq!(actual.registry, expected.registry);
    }

    pub(in crate::executor::ownership) fn selected_preserved(
        &self,
        location: FamilyLocation,
        expected: &CheckpointAndRegistry,
        alias: &[u8],
    ) -> (Store, Self) {
        let store = location.into_managed_store();
        assert_eq!(store.root_dir(), self.root);
        assert_eq!(
            std::fs::read(store.state_file()).unwrap(),
            expected.checkpoint
        );
        assert_eq!(
            std::fs::read(store.registry_path()).unwrap(),
            expected.registry
        );
        assert_eq!(
            std::fs::read(store.root_dir().join("definition.json")).unwrap(),
            alias
        );
        let evidence = Self {
            root: store.root_dir().to_owned(),
        };
        (Box::new(store), evidence)
    }

    pub(in crate::executor::ownership) fn assert_alias(&self, bytes: &[u8]) {
        assert_eq!(
            std::fs::read(self.root.join("definition.json")).unwrap(),
            bytes
        );
    }

    pub(in crate::executor::ownership) fn assert_raw_checkpoint(
        &self,
        expected: &Map<String, Value>,
    ) {
        assert_eq!(
            durable::read_state_json(Some(&self.root.join("state.json"))),
            *expected
        );
    }

    pub(in crate::executor::ownership) fn obstruct_log(&self) {
        std::fs::create_dir(self.root.join("log")).unwrap();
    }

    pub(in crate::executor::ownership) fn assert_alias_absent(&self) {
        assert!(!self.root.join("definition.json").exists());
    }

    pub(in crate::executor::ownership) fn staging(&self, bytes: &[u8]) -> impl Drop {
        let staging = tempfile::Builder::new()
            .prefix(".fork-to-stage-")
            .tempdir_in(self.root.parent().unwrap())
            .unwrap();
        let store = FileSystemStateStore::from_path(staging.path().to_owned());
        store
            .begin_initialization()
            .unwrap()
            .install(bytes)
            .unwrap();
        assert!(staging.path().file_name() > self.root.file_name());
        staging
    }
}

pub(in crate::executor::ownership) fn blob_image(store: &dyn StateStore) -> BlobImage {
    let mut names = store.list_blobs("").unwrap();
    names.sort();
    BlobImage(
        names
            .into_iter()
            .map(|name| {
                let bytes = store.read_blob(&name).unwrap();
                (name, bytes)
            })
            .collect(),
    )
}

pub(in crate::executor::ownership) fn assert_blob_image(
    store: &dyn StateStore,
    expected: &BlobImage,
) {
    assert_eq!(blob_image(store).0, expected.0);
}

pub(in crate::executor::ownership) fn seed_companions(
    store: &dyn StateStore,
    log: &[u8],
    usage: &[u8],
) {
    for (name, bytes) in [
        (super::contracts::RUN_LOG_BLOB, log),
        (super::contracts::TOKEN_USAGE_JSONL, usage),
    ] {
        assert!(store.publish_blob_if_absent(name, bytes).unwrap());
    }
}

pub(in crate::executor::ownership) fn assert_companions(
    store: &dyn StateStore,
    log: &[u8],
    usage: &[u8],
) {
    for (name, bytes) in [
        (super::contracts::RUN_LOG_BLOB, log),
        (super::contracts::TOKEN_USAGE_JSONL, usage),
    ] {
        assert_eq!(store.read_blob(name).unwrap(), bytes);
    }
}

pub(in crate::executor::ownership) fn fail_hidden_checkpoint_sync<T>(
    expected: &[u8],
    operation: impl FnOnce() -> T,
) -> T {
    let checkpoint = expected.to_owned();
    with_replace_probe(
        Box::new(move |path, point| {
            let hidden = path.parent().unwrap().file_name().unwrap();
            if path.file_name().unwrap() == "state.json"
                && hidden.to_string_lossy().starts_with(".fork-to-stage-")
                && point == ReplaceFault::BeforeDirectorySync
            {
                assert_eq!(std::fs::read(path).unwrap(), checkpoint);
                return Err(super::contracts::StateError::Other(
                    "injected hidden checkpoint directory sync failure".into(),
                ));
            }
            Ok(())
        }),
        operation,
    )
}
