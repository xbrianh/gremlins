//! Physical setup and evidence for publication-boundary scenarios.
use super::backend::{self, Registration};
use super::contracts::{CheckpointWrite, StateStore};
use super::filesystem::FileSystemStateStore;
use crate::core::entropy::secure_token_hex;
use serde_json::{Map, Value};
use std::path::PathBuf;
use std::sync::Arc;

pub(in crate::executor::ownership) struct StoreRegistration {
    _registration: Registration,
}

pub(in crate::executor::ownership) fn registered_store(
    recipe: impl FnOnce(&str) -> Vec<u8>,
) -> (String, Arc<dyn StateStore>, StoreRegistration) {
    let key = format!("gr-boundary-{}", secure_token_hex(8).unwrap());
    let store = FileSystemStateStore::temporary();
    let predecessor = store.read_checkpoint().unwrap();
    let initial = recipe(&key);
    assert_eq!(
        store
            .replace_checkpoint(predecessor.version(), &initial)
            .unwrap(),
        CheckpointWrite::Applied
    );
    let registration = StoreRegistration {
        _registration: backend::register_store(&key, &store),
    };
    (key, Arc::new(store), registration)
}

pub(in crate::executor::ownership) struct DiskEvidence {
    root: PathBuf,
}

pub(in crate::executor::ownership) fn disk(
    key: &str,
    initial: &Map<String, Value>,
) -> (Arc<dyn StateStore>, DiskEvidence) {
    let suffix = key
        .strip_prefix("gr-commit-sync-")
        .expect("boundary disk namespace");
    assert_eq!(suffix.len(), 16);
    assert!(suffix
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
    super::validate_namespace_key(key).unwrap();
    let store = FileSystemStateStore::create(key, initial, false).unwrap();
    let evidence = DiskEvidence {
        root: store.root_dir().to_owned(),
    };
    (Arc::new(store), evidence)
}

impl DiskEvidence {
    pub(in crate::executor::ownership) fn seed_original_marker(&self) {
        super::marker_fixture::write_finished_bytes(&self.root, b"original").unwrap();
    }

    pub(in crate::executor::ownership) fn assert_pending_journal(&self) {
        assert!(super::resume::journal_exists(&self.root));
    }
}

pub(in crate::executor) fn scoped_resume_write_failure(point: Option<&'static str>) -> impl Drop {
    struct ResetFailure(std::marker::PhantomData<std::rc::Rc<()>>);
    impl Drop for ResetFailure {
        fn drop(&mut self) {
            super::set_resume_write_failure(None);
        }
    }
    super::set_resume_write_failure(point);
    ResetFailure(std::marker::PhantomData)
}
