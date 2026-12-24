//! Physical preparations for the publication and definition metadata contracts.
use super::backend::{self, Registration};
use super::contracts::{MarkerSlot, StateStore};
use super::filesystem::FileSystemStateStore;
use super::memory_store::MemoryStore;
use crate::core::entropy::secure_token_hex;
use tempfile::TempDir;

pub(in crate::executor::ownership) struct MemoryPublication {
    _directory: TempDir,
    creator: MemoryStore,
    _registration: Registration,
}

pub(in crate::executor::ownership) struct DiskPublication {
    directory: TempDir,
    _creator: MemoryStore,
    _registration: Registration,
}

pub(in crate::executor::ownership) fn publication_memory() -> (String, MemoryPublication) {
    let directory = tempfile::tempdir().unwrap();
    let key = format!("publication-contract-{}", secure_token_hex(8).unwrap());
    let creator = MemoryStore::default();
    let registration = backend::register_memory(&key, &creator);
    (
        key,
        MemoryPublication {
            _directory: directory,
            creator,
            _registration: registration,
        },
    )
}

pub(in crate::executor::ownership) fn publication_disk(
    initial: &[u8],
) -> (String, DiskPublication) {
    let directory = tempfile::tempdir().unwrap();
    let key = format!("publication-contract-{}", secure_token_hex(8).unwrap());
    super::validate_namespace_key(&key).unwrap();
    let resolver_key = key.clone();
    let creator = MemoryStore::default();
    std::fs::write(directory.path().join("state.json"), initial).unwrap();
    let root = directory.path().to_path_buf();
    let registration = backend::register(&key, move |candidate| {
        (candidate == resolver_key).then(|| {
            Ok(Some(backend::RegisteredStore::Filesystem(
                FileSystemStateStore::from_path(root.clone()),
            )))
        })
    });
    (
        key,
        DiskPublication {
            directory,
            _creator: creator,
            _registration: registration,
        },
    )
}

impl MemoryPublication {
    pub(in crate::executor::ownership) fn seed_marker(&self, slot: MarkerSlot, bytes: &[u8]) {
        slot.publish_if_absent(&self.creator, bytes).unwrap();
    }

    pub(in crate::executor::ownership) fn stale_alias(&self, bytes: &[u8]) {
        self.creator.delete_blob("definition.json").unwrap();
        self.creator
            .publish_blob_if_absent("definition.json", bytes)
            .unwrap();
    }
}

impl DiskPublication {
    pub(in crate::executor::ownership) fn seed_marker(&self, bytes: &[u8]) {
        super::marker_fixture::write_finished_bytes(self.directory.path(), bytes).unwrap();
    }

    pub(in crate::executor::ownership) fn stale_alias(&self, bytes: &[u8]) {
        std::fs::write(self.directory.path().join("definition.json"), bytes).unwrap();
    }
}

pub(in crate::executor::ownership) struct MetadataDirectory {
    directory: TempDir,
}

pub(in crate::executor::ownership) fn metadata_directory() -> MetadataDirectory {
    MetadataDirectory {
        directory: tempfile::tempdir().unwrap(),
    }
}

impl MetadataDirectory {
    pub(in crate::executor::ownership) fn open_disk(
        &self,
        initial: &[u8],
    ) -> Box<dyn StateStore + Send + Sync> {
        std::fs::write(self.directory.path().join("state.json"), initial).unwrap();
        Box::new(FileSystemStateStore::from_path(
            self.directory.path().to_path_buf(),
        ))
    }
}
