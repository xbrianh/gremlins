//! Physical lifetimes and drain evidence for queued progress writers.
use super::contracts::{BlockingWriters, StateStore};
use super::filesystem::FileSystemStateStore;
use serde_json::{Map, Value};
use std::path::PathBuf;

type Store = Box<dyn StateStore>;

pub(in crate::executor::ownership) struct ParentOwner {
    directory: tempfile::TempDir,
}

pub(in crate::executor::ownership) struct QueuedEvidence {
    checkpoint_root: PathBuf,
    registry_root: PathBuf,
    publication_root: PathBuf,
    checkpoint_writers: BlockingWriters,
    registry_writers: BlockingWriters,
    publication_writers: BlockingWriters,
}

pub(in crate::executor::ownership) fn prepare(
    parent_bytes: &[u8],
    empty: &Map<String, Value>,
) -> (ParentOwner, Store, Store, Store, Store, QueuedEvidence) {
    let directory = tempfile::tempdir().unwrap();
    let parent = FileSystemStateStore::from_path(directory.path().to_path_buf());
    std::fs::write(directory.path().join("state.json"), parent_bytes).unwrap();
    let checkpoint = FileSystemStateStore::create("queued-checkpoint", empty, true).unwrap();
    let registry = FileSystemStateStore::create("queued-registry", empty, true).unwrap();
    let publication = FileSystemStateStore::create("queued-publication", empty, true).unwrap();
    let evidence = QueuedEvidence {
        checkpoint_root: checkpoint.root_dir().to_owned(),
        registry_root: registry.root_dir().to_owned(),
        publication_root: publication.root_dir().to_owned(),
        checkpoint_writers: checkpoint.writers.clone(),
        registry_writers: registry.writers.clone(),
        publication_writers: publication.writers.clone(),
    };
    (
        ParentOwner { directory },
        Box::new(parent),
        Box::new(checkpoint),
        Box::new(registry),
        Box::new(publication),
        evidence,
    )
}

impl ParentOwner {
    pub(in crate::executor::ownership) fn assert_unchanged(&self, expected: &[u8]) {
        assert_eq!(
            std::fs::read(self.directory.path().join("state.json")).unwrap(),
            expected
        );
        assert!(!self.directory.path().join("usage_checkpoint.json").exists());
        assert!(!self.directory.path().join("token_usage.jsonl").exists());
    }
}

impl QueuedEvidence {
    pub(in crate::executor::ownership) async fn drain_checkpoint(&self) {
        self.checkpoint_writers.drain().await;
    }

    pub(in crate::executor::ownership) async fn drain_registry(&self) {
        self.registry_writers.drain().await;
    }

    pub(in crate::executor::ownership) async fn drain_publication(&self) {
        self.publication_writers.drain().await;
    }

    pub(in crate::executor::ownership) fn assert_pending_roots(&self) {
        assert!(self.checkpoint_root.join("state.json").is_file());
        assert!(self.registry_root.is_dir());
        assert!(self.publication_root.is_dir());
    }

    pub(in crate::executor::ownership) fn assert_roots_removed(&self) {
        assert!(!self.checkpoint_root.exists());
        assert!(!self.registry_root.exists());
        assert!(!self.publication_root.exists());
    }
}

pub(in crate::executor::ownership) struct MemoryEvidence {
    sibling: Store,
}

pub(in crate::executor::ownership) fn prepare_memory() -> (impl StateStore, MemoryEvidence) {
    let memory = super::directoryless_store();
    let evidence = MemoryEvidence {
        sibling: Box::new(memory.clone()),
    };
    (memory, evidence)
}

impl MemoryEvidence {
    pub(in crate::executor::ownership) async fn drain_writers(&self) {
        self.sibling.drain_writers().await;
    }

    pub(in crate::executor::ownership) fn assert_companion_absent(&self) {
        assert!(!self.sibling.try_exists("usage_checkpoint.json").unwrap());
    }
}
