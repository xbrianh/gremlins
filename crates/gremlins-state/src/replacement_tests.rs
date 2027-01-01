use super::contracts::{CheckpointReplacement, CheckpointWrite, StateError, StateStore};
use super::FileSystemStateStore;

fn item(name: &str, bytes: &[u8]) -> CheckpointReplacement {
    CheckpointReplacement::new(name, bytes.to_vec())
}

async fn contract(store: &dyn StateStore) {
    let original = store.read_checkpoint().await.unwrap();
    assert_eq!(
        store
            .replace_checkpoint_with_replacements(
                original.version().clone(),
                br#"{"opaque": [null, 3]}"#.to_vec(),
                &serde_json::Map::new(),
                vec![
                    item("companion-rows", b"rows\0\xff"),
                    item("companion-checkpoint", b"checkpoint\xff")
                ],
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(
        store.read_blob("companion-checkpoint").await.unwrap(),
        b"checkpoint\xff"
    );
    assert_eq!(
        store.read_blob("companion-rows").await.unwrap(),
        b"rows\0\xff"
    );
    let current = store.read_checkpoint().await.unwrap();
    assert_eq!(current.bytes(), br#"{"opaque": [null, 3]}"#);
    assert_eq!(
        store.read_blob("state.json").await.unwrap(),
        current.bytes()
    );
    for replacements in [Vec::new(), vec![item("companion-checkpoint", b"loser")]] {
        assert_eq!(
            store
                .replace_checkpoint_with_replacements(
                    original.version().clone(),
                    b"{}".to_vec(),
                    &serde_json::Map::new(),
                    replacements,
                )
                .await
                .unwrap(),
            CheckpointWrite::Conflict
        );
        assert_eq!(
            store.read_checkpoint().await.unwrap().bytes(),
            current.bytes()
        );
        assert_eq!(
            store.read_blob("companion-checkpoint").await.unwrap(),
            b"checkpoint\xff"
        );
        assert_eq!(
            store.read_blob("companion-rows").await.unwrap(),
            b"rows\0\xff"
        );
    }
    assert!(store
        .replace_checkpoint_with_replacements(
            current.version().clone(),
            b"{}".to_vec(),
            &serde_json::Map::new(),
            vec![
                item("companion-checkpoint", b"first"),
                item("companion-checkpoint", b"second")
            ],
        )
        .await
        .is_err());
    assert_eq!(
        store.read_checkpoint().await.unwrap().bytes(),
        current.bytes()
    );
    assert_eq!(
        store.read_blob("companion-checkpoint").await.unwrap(),
        b"checkpoint\xff"
    );
    assert_eq!(
        store
            .replace_checkpoint_with_replacements(
                current.version().clone(),
                b"{}".to_vec(),
                &serde_json::Map::new(),
                vec![item("companion-rows", b"")],
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(
        store.read_blob("companion-checkpoint").await.unwrap(),
        b"checkpoint\xff"
    );
    assert_eq!(store.read_blob("companion-rows").await.unwrap(), b"");
    let current = store.read_checkpoint().await.unwrap();
    assert_eq!(
        store
            .replace_checkpoint_with_replacements(
                current.version().clone(),
                br#"{"only":"checkpoint"}"#.to_vec(),
                &serde_json::Map::new(),
                Vec::new(),
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(
        store.read_blob("companion-checkpoint").await.unwrap(),
        b"checkpoint\xff"
    );
    assert_eq!(store.read_blob("companion-rows").await.unwrap(), b"");

    let before = store.read_checkpoint().await.unwrap();
    let spaced = b" { \"only\" : \"checkpoint\" } \n";
    assert_eq!(
        store
            .replace_checkpoint(
                before.version().clone(),
                spaced.to_vec(),
                &serde_json::Map::new()
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    let after = store.read_checkpoint().await.unwrap();
    assert_eq!(after.bytes(), spaced);
    assert_eq!(store.read_blob("state.json").await.unwrap(), spaced);
    assert_eq!(before.bytes(), br#"{"only":"checkpoint"}"#);
    assert_eq!(
        before.decode_object().unwrap(),
        after.decode_object().unwrap()
    );
    assert_eq!(
        store
            .replace_checkpoint_with_replacements(
                before.version().clone(),
                b"{}".to_vec(),
                &serde_json::Map::new(),
                vec![item("companion-checkpoint", b"whitespace loser")],
            )
            .await
            .unwrap(),
        CheckpointWrite::Conflict
    );
    assert_eq!(store.read_checkpoint().await.unwrap().bytes(), spaced);
    assert_eq!(
        store.read_blob("companion-checkpoint").await.unwrap(),
        b"checkpoint\xff"
    );
    assert_eq!(store.read_blob("companion-rows").await.unwrap(), b"");
}

#[tokio::test]
async fn replacement_contract() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("state.json"), b"{}").unwrap();
    contract(&FileSystemStateStore::from_path(dir.path().to_owned())).await;
}

#[tokio::test]
async fn missing_checkpoint_is_not_an_empty_object() {
    let dir = tempfile::tempdir().unwrap();
    let filesystem = FileSystemStateStore::from_path(dir.path().to_owned());
    let empty = super::contracts::CheckpointSnapshot::from_bytes(b"{}".to_vec());
    {
        let store = &filesystem as &dyn StateStore;
        assert!(!store.exists("state.json").await.unwrap());
        assert!(store.list_blobs("").await.unwrap().is_empty());
        assert!(
            matches!(store.read_checkpoint().await, Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound)
        );
        assert!(store.read_blob("state.json").await.is_err());
        assert!(store.read_stream("state.json", 0..u64::MAX).await.is_err());
        assert!(store
            .replace_checkpoint_with_replacements(
                empty.version().clone(),
                b"{}".to_vec(),
                &serde_json::Map::new(),
                vec![item("companion-checkpoint", b"bad")],
            )
            .await
            .is_err());
        assert!(!store.exists("state.json").await.unwrap());
        assert!(!store.exists("companion-checkpoint").await.unwrap());
    }
}

#[tokio::test]
async fn concurrent_blob_publication_has_one_winner_and_no_leftovers() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("state.json"), b"{}").unwrap();
    let mut writers = Vec::new();
    for index in 0..16 {
        let store = FileSystemStateStore::from_path(dir.path().to_owned());
        writers.push(tokio::spawn(async move {
            store
                .publish_blob_if_absent("bail_a1.json", format!("writer-{index}").into_bytes())
                .await
                .unwrap()
        }));
    }
    let mut winners = 0;
    for writer in writers {
        winners += usize::from(writer.await.unwrap());
    }
    assert_eq!(winners, 1);
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names.iter().all(|name| !name.starts_with(".blob_")),
        "{names:?}"
    );
}
