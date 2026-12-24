//! Physical setup and evidence for publication-boundary scenarios.
use super::backend::{self, Registration};
use super::contracts::{CheckpointWrite, StateStore, RUN_LOG_BLOB, TOKEN_USAGE_JSONL};
use super::filesystem::FileSystemStateStore;
use super::memory_store::MemoryStore;
use crate::core::entropy::secure_token_hex;
use serde_json::{Map, Value};
use std::path::PathBuf;
use std::sync::Arc;

pub(in crate::executor::ownership) struct MemoryRegistration {
    _registration: Registration,
}

pub(in crate::executor::ownership) fn registered_memory(
    recipe: impl FnOnce(&str) -> Vec<u8>,
) -> (String, Arc<dyn StateStore>, MemoryRegistration) {
    let key = format!("gr-boundary-{}", secure_token_hex(8).unwrap());
    let memory = MemoryStore::default();
    let predecessor = memory.read_checkpoint().unwrap();
    let initial = recipe(&key);
    assert_eq!(
        memory
            .replace_checkpoint(predecessor.version(), &initial)
            .unwrap(),
        CheckpointWrite::Applied
    );
    let registration = MemoryRegistration {
        _registration: backend::register_memory(&key, &memory),
    };
    (key, Arc::new(memory), registration)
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

pub(in crate::executor::ownership) fn assert_live_directoryless(
    key: &str,
    creator: &dyn StateStore,
    selected: &dyn StateStore,
    payload: &[u8],
) {
    let probe = format!("backing-probe-{}", secure_token_hex(8).unwrap());
    assert!(creator.publish_blob_if_absent(&probe, payload).unwrap());
    let read = selected.read_blob(&probe);
    creator.delete_blob(&probe).unwrap();
    assert_eq!(read.expect("read live memory backing probe"), payload);

    match std::fs::read_dir(crate::config::state_root()) {
        Ok(entries) => {
            for entry in entries {
                let name = entry.expect("read state root entry").file_name();
                let name = name.as_encoded_bytes();
                let padded_attempt = name.strip_prefix(key.as_bytes()).is_some_and(|suffix| {
                    suffix.len() == 5
                        && suffix[0] == b'-'
                        && suffix[1..].iter().all(u8::is_ascii_digit)
                });
                assert!(
                    name != key.as_bytes() && !padded_attempt,
                    "directoryless run has a physical state entry"
                );
            }
        }
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound),
    }
}

pub(in crate::executor::ownership) fn seed_companions(
    store: &dyn StateStore,
    log: &[u8],
    usage: &[u8],
    helper: &[u8],
    unrelated: &[u8],
) {
    for (name, bytes) in [
        (RUN_LOG_BLOB, log),
        (TOKEN_USAGE_JSONL, usage),
        ("bin/helper", helper),
        ("unrelated", unrelated),
    ] {
        assert!(store.publish_blob_if_absent(name, bytes).unwrap());
    }
}

pub(in crate::executor::ownership) fn assert_inherited_companions(
    store: &dyn StateStore,
    log: &[u8],
    usage: &[u8],
    helper: &[u8],
) {
    for (name, bytes) in [
        (RUN_LOG_BLOB, log),
        (TOKEN_USAGE_JSONL, usage),
        ("bin/helper", helper),
    ] {
        assert_eq!(store.read_blob(name).unwrap(), bytes);
    }
}

pub(in crate::executor::ownership) fn assert_rewind_exclusions(store: &dyn StateStore) {
    let journal = super::history::journal_name(super::history::JOURNAL_SLOT).unwrap();
    assert!(!store.try_exists(journal).unwrap());
    assert!(!store.try_exists("unrelated").unwrap());
}

const SUCCESSOR_PROBE: &str = "successor-only";

pub(in crate::executor::ownership) fn publish_successor_probe(
    store: &dyn StateStore,
    bytes: &[u8],
) {
    assert!(store
        .publish_blob_if_absent(SUCCESSOR_PROBE, bytes)
        .unwrap());
}

pub(in crate::executor::ownership) fn assert_successor_probe(store: &dyn StateStore, bytes: &[u8]) {
    assert_eq!(store.read_blob(SUCCESSOR_PROBE).unwrap(), bytes);
}

pub(in crate::executor::ownership) fn assert_successor_probe_absent(store: &dyn StateStore) {
    assert!(!store.try_exists(SUCCESSOR_PROBE).unwrap());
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
