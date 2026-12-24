//! Physical preparations and lineage probes for deletion contracts.
use super::backend::{self, Registration};
use super::contracts::{StateError, StateStore};
use super::filesystem::FileSystemStateStore;
use super::memory_store::{MemoryStore, OpeningCandidate};
use crate::core::entropy::secure_token_hex;
use serde_json::{Map, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

type Store = Arc<dyn StateStore>;

fn sources(
    recipe: impl FnOnce(&str) -> Map<String, Value>,
) -> (String, FileSystemStateStore, MemoryStore) {
    let key = format!("deletion-contract-{}", secure_token_hex(8).unwrap());
    super::validate_namespace_key(&key).unwrap();
    let initial = recipe(&key);
    let disk = FileSystemStateStore::create(&key, &initial, false).unwrap();
    let memory = MemoryStore::default();
    super::assert_checkpoint_replaced(
        &memory,
        memory.read_checkpoint().unwrap().version(),
        &initial,
    );
    (key, disk, memory)
}

pub(in crate::executor::ownership) fn disk_deletion_sources(
    recipe: impl FnOnce(&str) -> Map<String, Value>,
) -> (String, Store, Store) {
    let (key, disk, memory) = sources(recipe);
    (key, Arc::new(disk), Arc::new(memory))
}

pub(in crate::executor::ownership) struct MemoryDeletionRegistration {
    key: String,
    registration: Registration,
    disk_checkpoint: PathBuf,
}

pub(in crate::executor::ownership) fn memory_deletion_sources(
    recipe: impl FnOnce(&str) -> Map<String, Value>,
) -> (String, Store, Store, MemoryDeletionRegistration) {
    let (key, disk, memory) = sources(recipe);
    let evidence = MemoryDeletionRegistration {
        key: key.clone(),
        registration: backend::register_memory(&key, &memory),
        disk_checkpoint: disk.state_file().to_owned(),
    };
    (key, Arc::new(disk), Arc::new(memory), evidence)
}

impl MemoryDeletionRegistration {
    pub(in crate::executor::ownership) fn assert_decoy_present(&self) {
        assert!(
            self.disk_checkpoint.is_file(),
            "owned absence must not fall back to disk"
        );
    }

    pub(in crate::executor::ownership) fn install_owned_failure(self) -> OwnedFailureEvidence {
        let Self {
            key,
            registration,
            disk_checkpoint,
        } = self;
        drop(registration);
        let requested = key.clone();
        let invocations = Arc::new(AtomicUsize::new(0));
        let observed = invocations.clone();
        let registration = backend::register(&key, move |candidate| {
            (candidate == requested).then(|| {
                observed.fetch_add(1, Ordering::Relaxed);
                Err(StateError::Other("owned backing unavailable".into()))
            })
        });
        OwnedFailureEvidence {
            _registration: registration,
            invocations,
            disk_checkpoint,
        }
    }
}

pub(in crate::executor::ownership) struct OwnedFailureEvidence {
    _registration: Registration,
    invocations: Arc<AtomicUsize>,
    disk_checkpoint: PathBuf,
}

impl OwnedFailureEvidence {
    pub(in crate::executor::ownership) fn assert_three_calls_and_surviving_decoy(&self) {
        assert_eq!(self.invocations.load(Ordering::Relaxed), 3);
        assert!(self.disk_checkpoint.is_file());
    }
}

pub(in crate::executor::ownership) struct PromotionEvidence {
    original: MemoryStore,
}

pub(in crate::executor::ownership) struct PendingMemoryOpening {
    opening: OpeningCandidate,
}

pub(in crate::executor::ownership) struct ReopenedMemoryEvidence {
    reopened: MemoryStore,
}

pub(in crate::executor::ownership) fn promotion_source() -> (Store, PromotionEvidence) {
    let memory = MemoryStore::default();
    let evidence = PromotionEvidence {
        original: memory.clone(),
    };
    (Arc::new(memory), evidence)
}

impl PromotionEvidence {
    pub(in crate::executor::ownership) fn capture_opening(&self) -> PendingMemoryOpening {
        PendingMemoryOpening {
            opening: self.original.opening_candidate().unwrap(),
        }
    }

    pub(in crate::executor::ownership) fn assert_original_opening_rejected(&self) {
        assert!(self.original.opening_candidate().is_err());
    }

    pub(in crate::executor::ownership) fn reopen(&self) -> (Store, ReopenedMemoryEvidence) {
        let reopened = self.original.fresh_opener()().unwrap();
        let evidence = ReopenedMemoryEvidence {
            reopened: reopened.clone(),
        };
        (Arc::new(reopened), evidence)
    }

    pub(in crate::executor::ownership) fn assert_fresh_open_absent(&self) {
        assert!(self.original.fresh_opener()().is_none());
    }
}

impl PendingMemoryOpening {
    pub(in crate::executor::ownership) fn assert_empty_and_consumable(self) {
        assert_eq!(self.opening.checkpoint().bytes(), b"{}");
        assert!(self.opening.into_store().is_ok());
    }

    pub(in crate::executor::ownership) fn assert_successor_rejected(self) {
        assert!(
            self.opening.into_store().is_err(),
            "equal bytes cannot authorize a successor"
        );
    }
}

impl ReopenedMemoryEvidence {
    pub(in crate::executor::ownership) fn assert_opening_rejected(&self) {
        assert!(self.reopened.opening_candidate().is_err());
    }
}
