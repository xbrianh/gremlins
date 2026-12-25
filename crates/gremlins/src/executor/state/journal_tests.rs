//! Checkpoint replacement with a reserved journal append.
use super::contracts::ReservedStream;
use super::contracts::{CheckpointAppend, CheckpointWrite, StateStore};
use super::durable::{with_replace_fault, ReplaceFault};
use super::filesystem::FileSystemStateStore;
use super::history::journal_name;

fn journal(store: &dyn StateStore) -> Vec<u8> {
    store
        .read_blob(journal_name(ReservedStream::JOURNAL).unwrap())
        .unwrap()
}

fn append(committed: &[u8], suffix: &[u8]) -> CheckpointAppend {
    CheckpointAppend::new(
        ReservedStream::JOURNAL,
        committed.len() as u64,
        suffix.to_vec(),
    )
}

fn seeded() -> (tempfile::TempDir, FileSystemStateStore) {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("state.json"), b"{}").unwrap();
    let store = FileSystemStateStore::from_path(directory.path().to_owned());
    (directory, store)
}

#[tokio::test]
async fn reserved_entries_reject_generic_mutation() {
    let (_directory, store) = seeded();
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
        "state.json",
        "usage_checkpoint.json",
        "token_usage.jsonl",
    ] {
        assert!(
            store.publish_blob_if_absent(name, b"bypass").is_err(),
            "{name}"
        );
        assert!(store.delete_blob(name).is_err(), "{name}");
        assert!(store.append_stream(name).await.is_err(), "{name}");
    }
    assert!(!store
        .try_exists(journal_name(ReservedStream::JOURNAL).unwrap())
        .unwrap());
}

#[test]
fn append_lands_only_with_its_checkpoint() {
    let (directory, store) = seeded();
    let sibling = FileSystemStateStore::from_path(directory.path().to_owned());
    let first = store.read_checkpoint().unwrap();
    let stale = sibling.read_checkpoint().unwrap();
    let winner = append(b"", b"winner\n");
    assert_eq!(
        store
            .replace_checkpoint_with_append(first.version(), br#"{"n":1}"#, &winner)
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(journal(&sibling), b"winner\n");
    assert_eq!(
        sibling
            .replace_checkpoint_with_append(
                stale.version(),
                br#"{"n":0}"#,
                &append(b"", b"loser\n")
            )
            .unwrap(),
        CheckpointWrite::Conflict
    );
    assert_eq!(store.read_checkpoint().unwrap().bytes(), br#"{"n":1}"#);
    assert_eq!(journal(&store), b"winner\n");

    let fresh = sibling.read_checkpoint().unwrap();
    let next = append(b"winner\n", b"next\n");
    assert_eq!(
        sibling
            .replace_checkpoint_with_append(fresh.version(), br#"{"n":2}"#, &next)
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(sibling.read_checkpoint().unwrap().bytes(), br#"{"n":2}"#);
    assert_eq!(
        ReservedStream::JOURNAL.read_prefix(&sibling, 7).unwrap(),
        b"winner\n"
    );
    let stream = store
        .read_stream(journal_name(ReservedStream::JOURNAL).unwrap(), 0..u64::MAX)
        .unwrap();
    assert_eq!(stream.bytes, b"winner\nnext\n");
    assert_eq!(stream.len, 12);

    let before = store.read_checkpoint().unwrap();
    let beyond = CheckpointAppend::new(ReservedStream::JOURNAL, 13, b"loser\n".to_vec());
    assert!(store
        .replace_checkpoint_with_append(before.version(), br#"{"n":3}"#, &beyond)
        .is_err());
    assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
    assert_eq!(journal(&store), b"winner\nnext\n");
}

#[test]
fn failed_append_leaves_a_replaceable_uncommitted_suffix() {
    for fault in [
        ReplaceFault::DuringAppend,
        ReplaceFault::AfterAppendDirectorySync,
        ReplaceFault::BeforeRename,
        ReplaceFault::BeforeDirectorySync,
    ] {
        let (directory, store) = seeded();
        let initial = store.read_checkpoint().unwrap();
        let first = append(b"", b"first\n");
        assert_eq!(
            store
                .replace_checkpoint_with_append(initial.version(), br#"{"n":1}"#, &first)
                .unwrap(),
            CheckpointWrite::Applied
        );
        let old = store.read_checkpoint().unwrap();
        let failed = append(b"first\n", b"failed-successor\n");
        assert!(with_replace_fault(fault, || {
            store.replace_checkpoint_with_append(old.version(), br#"{"n":2}"#, &failed)
        })
        .is_err());
        drop(store);
        let store = FileSystemStateStore::from_path(directory.path().to_owned());
        let raw = journal(&store);
        let suffix = raw.strip_prefix(b"first\n".as_slice()).unwrap();
        if fault == ReplaceFault::DuringAppend {
            assert!(!suffix.is_empty() && suffix.len() < failed.suffix().len());
            assert!(failed.suffix().starts_with(suffix));
        } else {
            assert_eq!(suffix, failed.suffix());
        }
        if fault == ReplaceFault::BeforeDirectorySync {
            assert_eq!(store.read_checkpoint().unwrap().bytes(), br#"{"n":2}"#);
        } else {
            assert_eq!(store.read_checkpoint().unwrap().bytes(), old.bytes());
            let retry = append(b"first\n", b"retry\n");
            assert_eq!(
                store
                    .replace_checkpoint_with_append(old.version(), br#"{"n":3}"#, &retry)
                    .unwrap(),
                CheckpointWrite::Applied
            );
            assert_eq!(journal(&store), b"first\nretry\n");
        }
        let before = journal(&store);
        assert_eq!(
            store
                .replace_checkpoint_with_append(old.version(), br#"{"n":2}"#, &failed)
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(journal(&store), before);
    }
}
