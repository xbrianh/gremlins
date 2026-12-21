use super::contracts::{CheckpointReplacement, CheckpointWrite, ReservedBlob, StateStore};
use super::{memory_store::MemoryStore, FileSystemStateStore};

fn item(slot: ReservedBlob, bytes: &[u8]) -> CheckpointReplacement {
    CheckpointReplacement::new(slot, bytes.to_vec())
}

async fn contract(store: &dyn StateStore) {
    let original = store.read_checkpoint().unwrap();
    assert_eq!(
        store
            .replace_checkpoint_with_replacements(
                original.version().clone(),
                br#"{"opaque": [null, 3]}"#.to_vec(),
                vec![
                    item(ReservedBlob::SLOT_1, b"rows\0\xff"),
                    item(ReservedBlob::SLOT_0, b"checkpoint\xff")
                ],
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(
        store.read_blob("usage_checkpoint.json").unwrap(),
        b"checkpoint\xff"
    );
    assert_eq!(store.read_blob("token_usage.jsonl").unwrap(), b"rows\0\xff");
    let current = store.read_checkpoint().unwrap();
    for replacements in [Vec::new(), vec![item(ReservedBlob::SLOT_0, b"loser")]] {
        assert_eq!(
            store
                .replace_checkpoint_with_replacements(
                    original.version().clone(),
                    b"{}".to_vec(),
                    replacements,
                )
                .await
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(store.read_checkpoint().unwrap().bytes(), current.bytes());
        assert_eq!(
            store.read_blob("usage_checkpoint.json").unwrap(),
            b"checkpoint\xff"
        );
        assert_eq!(store.read_blob("token_usage.jsonl").unwrap(), b"rows\0\xff");
    }
    assert!(store
        .replace_checkpoint_with_replacements(
            current.version().clone(),
            b"{}".to_vec(),
            vec![
                item(ReservedBlob::SLOT_0, b"first"),
                item(ReservedBlob::SLOT_0, b"second")
            ],
        )
        .await
        .is_err());
    assert_eq!(store.read_checkpoint().unwrap().bytes(), current.bytes());
    assert_eq!(
        store.read_blob("usage_checkpoint.json").unwrap(),
        b"checkpoint\xff"
    );
    assert_eq!(
        store
            .replace_checkpoint_with_replacements(
                current.version().clone(),
                b"{}".to_vec(),
                vec![item(ReservedBlob::SLOT_1, b"")],
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(
        store.read_blob("usage_checkpoint.json").unwrap(),
        b"checkpoint\xff"
    );
    assert_eq!(store.read_blob("token_usage.jsonl").unwrap(), b"");
    let current = store.read_checkpoint().unwrap();
    assert_eq!(
        store
            .replace_checkpoint_with_replacements(
                current.version().clone(),
                br#"{"only":"checkpoint"}"#.to_vec(),
                Vec::new(),
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(
        store.read_blob("usage_checkpoint.json").unwrap(),
        b"checkpoint\xff"
    );
    assert_eq!(store.read_blob("token_usage.jsonl").unwrap(), b"");
}

#[tokio::test]
async fn replacement_contract_filesystem_and_memory() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("state.json"), b"{}").unwrap();
    contract(&FileSystemStateStore::from_path(dir.path().to_owned())).await;
    contract(&MemoryStore::default()).await;
}

#[tokio::test]
async fn missing_filesystem_checkpoint_is_not_an_empty_object() {
    let dir = tempfile::tempdir().unwrap();
    let store = FileSystemStateStore::from_path(dir.path().to_owned());
    let memory = MemoryStore::default();
    let empty = memory.read_checkpoint().unwrap();
    assert!(store
        .replace_checkpoint_with_replacements(
            empty.version().clone(),
            b"{}".to_vec(),
            vec![item(ReservedBlob::SLOT_0, b"bad")],
        )
        .await
        .is_err());
    assert!(!dir.path().join("state.json").exists());
    assert!(!dir.path().join("usage_checkpoint.json").exists());
}
