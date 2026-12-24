//! Physical setup and independent evidence for Gremlin progress scenarios.

use super::contracts::{PreparedNamespace, StateStore};
use super::filesystem::FileSystemStateStore;
use std::path::{Path, PathBuf};

type Store = Box<dyn StateStore>;

pub(in crate::executor::ownership) struct Owner(tempfile::TempDir);

pub(in crate::executor::ownership) struct LocalEvidence(PathBuf);

pub(in crate::executor::ownership) struct Evidence {
    root: PathBuf,
    artifacts: PathBuf,
}

fn initialize(root: &Path, empty: &[u8]) -> (Store, Evidence) {
    std::fs::create_dir_all(root).unwrap();
    let store = FileSystemStateStore::from_path(root.to_owned());
    store
        .begin_initialization()
        .unwrap()
        .install(empty)
        .unwrap();
    let evidence = Evidence {
        root: root.to_owned(),
        artifacts: store.artifact_dir(),
    };
    (Box::new(store), evidence)
}

impl Owner {
    pub(in crate::executor::ownership) fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    pub(in crate::executor::ownership) fn root(&self, empty: &[u8]) -> (Store, Evidence) {
        initialize(self.0.path(), empty)
    }

    pub(in crate::executor::ownership) fn main(&self, empty: &[u8]) -> (Store, Evidence) {
        initialize(&self.0.path().join("main"), empty)
    }

    pub(in crate::executor::ownership) fn main_and_local(
        &self,
        empty: &[u8],
    ) -> (Store, Evidence, Store, LocalEvidence) {
        let (main, main_evidence) = self.main(empty);
        let (local, local_evidence) = initialize(&self.0.path().join("local"), empty);
        (
            main,
            main_evidence,
            local,
            LocalEvidence(local_evidence.root),
        )
    }

    pub(in crate::executor::ownership) fn absent_binding(&self) -> String {
        self.0.path().join("absent").to_str().unwrap().to_owned()
    }
}

impl LocalEvidence {
    pub(in crate::executor::ownership) fn remove_local(&self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

impl Evidence {
    pub(in crate::executor::ownership) fn reopen(&self) -> Store {
        Box::new(FileSystemStateStore::from_path(self.root.clone()))
    }

    pub(in crate::executor::ownership) fn assert_artifacts_empty(&self) {
        assert_eq!(std::fs::read_dir(&self.artifacts).unwrap().count(), 0);
    }

    fn assert_indexed_payload(&self, index: &str, binding: &str, expected: &str) {
        let publication = std::fs::read_dir(&self.artifacts)
            .unwrap()
            .map(Result::unwrap)
            .find(|entry| {
                entry.file_type().unwrap().is_dir()
                    && entry
                        .file_name()
                        .to_string_lossy()
                        .starts_with("publication-")
            })
            .unwrap();
        let file = publication.path().join(index);
        assert_eq!(binding, file.to_string_lossy());
        assert_eq!(std::fs::read_to_string(file).unwrap(), expected);
    }

    pub(in crate::executor::ownership) fn assert_first_payload(
        &self,
        binding: &str,
        expected: &str,
    ) {
        self.assert_indexed_payload("0", binding, expected);
    }

    pub(in crate::executor::ownership) fn assert_second_payload(
        &self,
        binding: &str,
        expected: &str,
    ) {
        self.assert_indexed_payload("1", binding, expected);
    }
}
