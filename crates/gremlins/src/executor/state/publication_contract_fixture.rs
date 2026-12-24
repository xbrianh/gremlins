//! Physical preparations for the publication and definition metadata contracts.
use super::backend::{self, Registration};
use super::contracts::StateStore;
use super::filesystem::FileSystemStateStore;
use crate::core::entropy::secure_token_hex;
use tempfile::TempDir;

pub(in crate::executor::ownership) struct DiskPublication {
    directory: TempDir,
    _registration: Registration,
}

pub(in crate::executor::ownership) fn publication_disk(
    initial: &[u8],
) -> (String, DiskPublication) {
    let directory = tempfile::tempdir().unwrap();
    let key = format!("publication-contract-{}", secure_token_hex(8).unwrap());
    super::validate_namespace_key(&key).unwrap();
    let resolver_key = key.clone();
    std::fs::write(directory.path().join("state.json"), initial).unwrap();
    let root = directory.path().to_path_buf();
    let registration = backend::register(&key, move |candidate| {
        (candidate == resolver_key).then(|| Ok(Some(FileSystemStateStore::from_path(root.clone()))))
    });
    (
        key,
        DiskPublication {
            directory,
            _registration: registration,
        },
    )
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
