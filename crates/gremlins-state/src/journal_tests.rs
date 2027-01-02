//! Checkpoint replacement with a reserved journal append.
use super::contracts::HISTORY_STREAM;
use super::contracts::{CheckpointAppend, CheckpointWrite, StateStore};
use super::durable::{with_replace_fault, ReplaceFault};
use super::filesystem::FileSystemStateStore;
use crate::test_backends::{test_backends, Backend};

test_backends!(
    reserved_entries_reject_generic_mutation,
    append_lands_only_with_its_checkpoint
);

async fn journal(store: &dyn StateStore) -> Vec<u8> {
    store.read_blob(HISTORY_STREAM).await.unwrap()
}

fn append(committed: &[u8], suffix: &[u8]) -> CheckpointAppend {
    CheckpointAppend::new(committed.len() as u64, suffix.to_vec())
}

fn seeded() -> (tempfile::TempDir, FileSystemStateStore) {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("state.json"), b"{}").unwrap();
    let store = FileSystemStateStore::from_path(directory.path().to_owned());
    (directory, store)
}

async fn reserved_entries_reject_generic_mutation(backend: Backend) {
    let fixture = backend.fixture();
    let store = fixture.seeded().await;
    for name in [
        "progress-history.jsonl",
        "./progress-history.jsonl",
        "PROGRESS-HISTORY.JSONL",
        "././progress-history.jsonl",
        ".//progress-history.jsonl",
        "progress-history.jsonl/",
        "progress-history.jsonl/part",
        "state.json",
    ] {
        assert!(
            store
                .publish_blob_if_absent(name, b"bypass".to_vec())
                .await
                .is_err(),
            "{name}"
        );
        assert!(store.delete_blob(name).await.is_err(), "{name}");
        assert!(store.append_stream(name).await.is_err(), "{name}");
    }
    assert!(!store.exists(HISTORY_STREAM).await.unwrap());
}

async fn append_lands_only_with_its_checkpoint(backend: Backend) {
    let fixture = backend.fixture();
    let (store, sibling) = fixture.seeded_pair().await;
    let first = store.read_checkpoint().await.unwrap();
    let stale = sibling.read_checkpoint().await.unwrap();
    let winner = append(b"", b"winner\n");
    assert_eq!(
        store
            .replace_checkpoint_with_append(
                first.version().clone(),
                br#"{"n":1}"#.to_vec(),
                &serde_json::Map::new(),
                winner.clone()
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(journal(sibling.as_ref()).await, b"winner\n");
    assert_eq!(
        sibling
            .replace_checkpoint_with_append(
                stale.version().clone(),
                br#"{"n":0}"#.to_vec(),
                &serde_json::Map::new(),
                append(b"", b"loser\n").clone()
            )
            .await
            .unwrap(),
        CheckpointWrite::Conflict
    );
    assert_eq!(
        store.read_checkpoint().await.unwrap().bytes(),
        br#"{"n":1}"#
    );
    assert_eq!(journal(store.as_ref()).await, b"winner\n");

    let fresh = sibling.read_checkpoint().await.unwrap();
    let next = append(b"winner\n", b"next\n");
    assert_eq!(
        sibling
            .replace_checkpoint_with_append(
                fresh.version().clone(),
                br#"{"n":2}"#.to_vec(),
                &serde_json::Map::new(),
                next.clone()
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(
        sibling.read_checkpoint().await.unwrap().bytes(),
        br#"{"n":2}"#
    );
    assert_eq!(
        sibling
            .read_stream(HISTORY_STREAM, 0..7)
            .await
            .unwrap()
            .bytes,
        b"winner\n"
    );
    let stream = store
        .read_stream(HISTORY_STREAM, 0..u64::MAX)
        .await
        .unwrap();
    assert_eq!(stream.bytes, b"winner\nnext\n");
    assert_eq!(stream.len, 12);

    let before = store.read_checkpoint().await.unwrap();
    let beyond = CheckpointAppend::new(13, b"loser\n".to_vec());
    assert!(store
        .replace_checkpoint_with_append(
            before.version().clone(),
            br#"{"n":3}"#.to_vec(),
            &serde_json::Map::new(),
            beyond.clone()
        )
        .await
        .is_err());
    assert_eq!(
        store.read_checkpoint().await.unwrap().bytes(),
        before.bytes()
    );
    assert_eq!(journal(store.as_ref()).await, b"winner\nnext\n");
}

#[tokio::test]
async fn failed_append_leaves_a_replaceable_uncommitted_suffix() {
    for fault in [
        ReplaceFault::DuringAppend,
        ReplaceFault::AfterAppendDirectorySync,
        ReplaceFault::BeforeRename,
        ReplaceFault::BeforeDirectorySync,
    ] {
        let (directory, store) = seeded();
        let initial = store.read_checkpoint().await.unwrap();
        let first = append(b"", b"first\n");
        assert_eq!(
            store
                .replace_checkpoint_with_append(
                    initial.version().clone(),
                    br#"{"n":1}"#.to_vec(),
                    &serde_json::Map::new(),
                    first.clone()
                )
                .await
                .unwrap(),
            CheckpointWrite::Applied
        );
        let old = store.read_checkpoint().await.unwrap();
        let failed = append(b"first\n", b"failed-successor\n");
        let target = directory.path().join(match fault {
            ReplaceFault::DuringAppend | ReplaceFault::AfterAppendDirectorySync => HISTORY_STREAM,
            _ => super::blob_names::CHECKPOINT,
        });
        assert!(with_replace_fault(&target, fault, async {
            store
                .replace_checkpoint_with_append(
                    old.version().clone(),
                    br#"{"n":2}"#.to_vec(),
                    &serde_json::Map::new(),
                    failed.clone(),
                )
                .await
        })
        .await
        .is_err());
        drop(store);
        let store = FileSystemStateStore::from_path(directory.path().to_owned());
        let raw = journal(&store).await;
        let suffix = raw.strip_prefix(b"first\n".as_slice()).unwrap();
        if fault == ReplaceFault::DuringAppend {
            assert!(!suffix.is_empty() && suffix.len() < failed.suffix().len());
            assert!(failed.suffix().starts_with(suffix));
        } else {
            assert_eq!(suffix, failed.suffix());
        }
        if fault == ReplaceFault::BeforeDirectorySync {
            assert_eq!(
                store.read_checkpoint().await.unwrap().bytes(),
                br#"{"n":2}"#
            );
        } else {
            assert_eq!(store.read_checkpoint().await.unwrap().bytes(), old.bytes());
            let retry = append(b"first\n", b"retry\n");
            assert_eq!(
                store
                    .replace_checkpoint_with_append(
                        old.version().clone(),
                        br#"{"n":3}"#.to_vec(),
                        &serde_json::Map::new(),
                        retry.clone()
                    )
                    .await
                    .unwrap(),
                CheckpointWrite::Applied
            );
            assert_eq!(journal(&store).await, b"first\nretry\n");
        }
        let before = journal(&store).await;
        assert_eq!(
            store
                .replace_checkpoint_with_append(
                    old.version().clone(),
                    br#"{"n":2}"#.to_vec(),
                    &serde_json::Map::new(),
                    failed.clone()
                )
                .await
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(journal(&store).await, before);
    }
}
