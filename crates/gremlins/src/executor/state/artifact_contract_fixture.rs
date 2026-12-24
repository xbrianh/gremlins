//! Fixed physical preparations and independent evidence for artifact contracts.

use super::contracts::{PreparedNamespace, StateStore};
use super::filesystem::FileSystemStateStore;
use std::path::{Path, PathBuf};

type Store = Box<dyn StateStore + Send + Sync>;

pub(in crate::executor::ownership) struct Evidence {
    directory: tempfile::TempDir,
    artifacts: PathBuf,
    registry: PathBuf,
    checkpoint: PathBuf,
}

fn setup() -> (FileSystemStateStore, Evidence) {
    let (directory, artifacts) = super::tests::setup_registry();
    let store = FileSystemStateStore::from_path(directory.path().to_owned());
    let registry = store.registry_path();
    let checkpoint = store.state_file();
    (
        store,
        Evidence {
            directory,
            artifacts,
            registry,
            checkpoint,
        },
    )
}

pub(in crate::executor::ownership) fn fresh() -> (Store, Evidence) {
    let (store, evidence) = setup();
    (Box::new(store), evidence)
}

pub(in crate::executor::ownership) fn prepared() -> (Box<dyn PreparedNamespace>, Evidence) {
    let (store, evidence) = setup();
    (Box::new(store), evidence)
}

pub(in crate::executor::ownership) fn fresh_roundtrip() -> (Store, RoundtripEvidence) {
    let (store, evidence) = fresh();
    (store, RoundtripEvidence(evidence))
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::executor::ownership) struct RegistryImage(Vec<u8>);

#[derive(Debug, PartialEq, Eq)]
pub(in crate::executor::ownership) struct BindingImage {
    registry: Option<Vec<u8>>,
    link: Option<PathBuf>,
    checkpoint: Vec<u8>,
}

impl Evidence {
    pub(in crate::executor::ownership) fn assert_registry_absent(&self) {
        assert!(!self.registry.exists());
    }

    pub(in crate::executor::ownership) fn metadata_bindings(&self) -> [String; 3] {
        let marker = self.directory.path().join("non-default-marker");
        std::fs::write(&marker, []).unwrap();
        std::fs::write(self.artifacts.join("unbound"), []).unwrap();
        let deleted = self.directory.path().join("deleted");
        std::fs::write(&deleted, []).unwrap();
        [marker, deleted, self.artifacts.clone()].map(|path| path.to_str().unwrap().to_owned())
    }

    pub(in crate::executor::ownership) fn remove_deleted(&self) {
        std::fs::remove_file(self.directory.path().join("deleted")).unwrap();
    }

    pub(in crate::executor::ownership) fn registry_image(&self) -> RegistryImage {
        RegistryImage(std::fs::read(&self.registry).unwrap())
    }

    pub(in crate::executor::ownership) fn assert_no_nested(&self) {
        assert!(!self.artifacts.join("nested").exists());
    }

    pub(in crate::executor::ownership) fn cycle_binding(&self) -> String {
        let cycle = self.directory.path().join("cycle");
        std::os::unix::fs::symlink(&cycle, &cycle).unwrap();
        cycle.to_str().unwrap().to_owned()
    }

    pub(in crate::executor::ownership) fn damage_registry(&self, bytes: &[u8]) {
        std::fs::write(&self.registry, bytes).unwrap();
    }

    pub(in crate::executor::ownership) fn registry_to_absent_link(&self) {
        std::fs::remove_file(&self.registry).unwrap();
        std::os::unix::fs::symlink("absent", &self.registry).unwrap();
    }

    pub(in crate::executor::ownership) fn missing_binding(&self) -> String {
        self.directory
            .path()
            .join("does-not-exist.txt")
            .to_str()
            .unwrap()
            .to_owned()
    }

    pub(in crate::executor::ownership) fn source_json_binding(&self, bytes: &[u8]) -> String {
        use std::io::Write;

        let source = self.directory.path().join("source.json");
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&source)
            .unwrap()
            .write_all(bytes)
            .unwrap();
        source.to_str().unwrap().to_owned()
    }

    pub(in crate::executor::ownership) fn assert_dst_payload(&self, binding: &str, bytes: &[u8]) {
        let target = std::fs::canonicalize(&self.artifacts)
            .unwrap()
            .join("dst.bin");
        assert_eq!(binding, target.to_str().unwrap());
        assert!(binding.contains("dst.bin"));
        assert_eq!(std::fs::read(target).unwrap(), bytes);
    }

    pub(in crate::executor::ownership) fn remove_dead_payload(&self, binding: &str) {
        let target = std::fs::canonicalize(&self.artifacts)
            .unwrap()
            .join("dead.txt");
        assert_eq!(binding, target.to_str().unwrap());
        std::fs::remove_file(target).unwrap();
    }

    pub(in crate::executor::ownership) fn assert_checkout_isolated(&self, path: &Path) {
        assert_ne!(path, self.artifacts, "different directory");
        assert!(!path.starts_with(&self.artifacts), "isolated directory");
    }

    pub(in crate::executor::ownership) fn seed_binding_snapshots(
        &self,
        base: &[u8],
        checkpoint: &[u8],
    ) {
        std::fs::write(&self.registry, base).unwrap();
        std::fs::write(&self.checkpoint, checkpoint).unwrap();
    }

    pub(in crate::executor::ownership) fn damage_checkpoint(&self, bytes: &[u8]) {
        std::fs::write(&self.checkpoint, bytes).unwrap();
    }

    pub(in crate::executor::ownership) fn registry_to_missing_link(&self) {
        std::fs::remove_file(&self.registry).unwrap();
        std::os::unix::fs::symlink("missing-registry", &self.registry).unwrap();
    }

    pub(in crate::executor::ownership) fn binding_image(&self) -> BindingImage {
        BindingImage {
            registry: Some(std::fs::read(&self.registry).unwrap()),
            link: self.registry_link(),
            checkpoint: std::fs::read(&self.checkpoint).unwrap(),
        }
    }

    pub(in crate::executor::ownership) fn dangling_binding_image(&self) -> BindingImage {
        let error = std::fs::read(&self.registry).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        let link = self.registry_link();
        assert_eq!(link.as_deref(), Some(Path::new("missing-registry")));
        BindingImage {
            registry: None,
            link,
            checkpoint: std::fs::read(&self.checkpoint).unwrap(),
        }
    }

    fn registry_link(&self) -> Option<PathBuf> {
        if std::fs::symlink_metadata(&self.registry)
            .unwrap()
            .file_type()
            .is_symlink()
        {
            Some(std::fs::read_link(&self.registry).unwrap())
        } else {
            None
        }
    }
}

pub(in crate::executor::ownership) struct RoundtripEvidence(Evidence);

impl RoundtripEvidence {
    pub(in crate::executor::ownership) fn assert_foo_payload(&self, binding: &str, bytes: &[u8]) {
        let target = std::fs::canonicalize(&self.0.artifacts)
            .unwrap()
            .join("foo.bin");
        assert_eq!(binding, target.to_str().unwrap());
        assert!(binding.contains("foo.bin"));
        assert_eq!(std::fs::read(target).unwrap(), bytes);
    }

    pub(in crate::executor::ownership) fn reopen(&self) -> Store {
        Box::new(FileSystemStateStore::from_path(
            self.0.directory.path().to_owned(),
        ))
    }
}
