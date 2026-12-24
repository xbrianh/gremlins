//! Physical evidence for Gremlin's checkpoint history contracts.
use super::contracts::{
    CheckpointAppend, CheckpointVersion, CheckpointWrite, PreparedNamespace, StateError, StateStore,
};
use super::durable::{with_replace_fault, ReplaceFault};
use super::filesystem::FileSystemStateStore;
use super::history::{journal_name, JOURNAL_SLOT};
use tempfile::TempDir;

pub(in crate::executor::ownership) struct DiskEvidence {
    directory: TempDir,
}

impl DiskEvidence {
    pub(in crate::executor::ownership) fn direct_journal(&self) -> Vec<u8> {
        std::fs::read(
            self.directory
                .path()
                .join(journal_name(JOURNAL_SLOT).unwrap()),
        )
        .unwrap()
    }
}

pub(in crate::executor::ownership) fn initialized(
    initial: &[u8],
) -> (Box<dyn StateStore>, DiskEvidence) {
    let directory = tempfile::tempdir().unwrap();
    let creator = FileSystemStateStore::from_path(directory.path().to_path_buf());
    creator
        .begin_initialization()
        .unwrap()
        .install(initial)
        .unwrap();
    (Box::new(creator), DiskEvidence { directory })
}

pub(in crate::executor::ownership) fn shared(
    initial: &[u8],
) -> (Box<dyn StateStore>, Box<dyn StateStore>, DiskEvidence) {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("state.json"), initial).unwrap();
    let creator = FileSystemStateStore::from_path(directory.path().to_path_buf());
    let sibling = FileSystemStateStore::from_path(directory.path().to_path_buf());
    (
        Box::new(creator),
        Box::new(sibling),
        DiskEvidence { directory },
    )
}

pub(in crate::executor::ownership) async fn assert_reservations(store: &dyn StateStore) {
    for name in [
        "progress-history.jsonl",
        "./progress-history.jsonl",
        "PROGRESS-HISTORY.JSONL",
        "././progress-history.jsonl",
        ".//progress-history.jsonl",
        "progress-history.jsonl/",
        "progress-history.jsonl/part",
        "registry.json",
        "./REGISTRY.JSON",
        "registry.json/part",
    ] {
        assert!(
            store.publish_blob_if_absent(name, b"bypass").is_err(),
            "{name}"
        );
        assert!(store.delete_blob(name).is_err(), "{name}");
        assert!(store.append_stream(name).await.is_err(), "{name}");
    }
    assert_journal_absent(store);
}

pub(in crate::executor::ownership) fn journal_bytes(store: &dyn StateStore) -> Vec<u8> {
    store
        .read_blob(journal_name(JOURNAL_SLOT).unwrap())
        .unwrap()
}

pub(in crate::executor::ownership) fn assert_journal_missing(store: &dyn StateStore) {
    assert!(matches!(
        store.read_blob(journal_name(JOURNAL_SLOT).unwrap()),
        Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound
    ));
}

pub(in crate::executor::ownership) fn assert_journal_absent(store: &dyn StateStore) {
    assert!(!store
        .try_exists(journal_name(JOURNAL_SLOT).unwrap())
        .unwrap());
}

pub(in crate::executor::ownership) fn assert_full_stream(store: &dyn StateStore, expected: &[u8]) {
    let stream = store
        .read_stream(journal_name(JOURNAL_SLOT).unwrap(), 0..u64::MAX)
        .unwrap();
    assert_eq!(stream.bytes, expected);
    assert_eq!(stream.len, expected.len() as u64);
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::executor::ownership) enum FaultCase {
    DuringAppend,
    AfterAppendDirectorySync,
    BeforeRename,
    BeforeDirectorySync,
}

pub(in crate::executor::ownership) struct FaultFixture {
    creator: FileSystemStateStore,
    evidence: DiskEvidence,
}

impl FaultFixture {
    pub(in crate::executor::ownership) fn new(initial: &[u8]) -> Self {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("state.json"), initial).unwrap();
        let creator = FileSystemStateStore::from_path(directory.path().to_path_buf());
        Self {
            creator,
            evidence: DiskEvidence { directory },
        }
    }

    pub(in crate::executor::ownership) fn store(&self) -> &dyn StateStore {
        &self.creator
    }

    pub(in crate::executor::ownership) fn direct_journal(&self) -> Vec<u8> {
        self.evidence.direct_journal()
    }

    pub(in crate::executor::ownership) fn fail_append(
        &self,
        case: FaultCase,
        version: &CheckpointVersion,
        replacement: &[u8],
        append: &CheckpointAppend,
    ) -> Result<CheckpointWrite, StateError> {
        let fault = match case {
            FaultCase::DuringAppend => ReplaceFault::DuringAppend,
            FaultCase::AfterAppendDirectorySync => ReplaceFault::AfterAppendDirectorySync,
            FaultCase::BeforeRename => ReplaceFault::BeforeRename,
            FaultCase::BeforeDirectorySync => ReplaceFault::BeforeDirectorySync,
        };
        with_replace_fault(fault, || {
            self.creator
                .replace_checkpoint_with_append(version, replacement, append)
        })
    }

    pub(in crate::executor::ownership) fn reopen(self) -> (Box<dyn StateStore>, DiskEvidence) {
        let Self { creator, evidence } = self;
        drop(creator);
        let reopened = FileSystemStateStore::from_path(evidence.directory.path().to_path_buf());
        (Box::new(reopened), evidence)
    }
}
