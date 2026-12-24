use super::contracts::{
    CheckpointReplacement, CheckpointWrite, ReservedBlob, StateError, StateStore,
};
use super::FileSystemStateStore;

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
    assert_eq!(current.bytes(), br#"{"opaque": [null, 3]}"#);
    assert_eq!(store.read_blob("state.json").unwrap(), current.bytes());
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

    let before = store.read_checkpoint().unwrap();
    let spaced = b" { \"only\" : \"checkpoint\" } \n";
    assert_eq!(
        store.replace_checkpoint(before.version(), spaced).unwrap(),
        CheckpointWrite::Applied
    );
    let after = store.read_checkpoint().unwrap();
    assert_eq!(after.bytes(), spaced);
    assert_eq!(store.read_blob("state.json").unwrap(), spaced);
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
                vec![item(ReservedBlob::SLOT_0, b"whitespace loser")],
            )
            .await
            .unwrap(),
        CheckpointWrite::Conflict
    );
    assert_eq!(store.read_checkpoint().unwrap().bytes(), spaced);
    assert_eq!(
        store.read_blob("usage_checkpoint.json").unwrap(),
        b"checkpoint\xff"
    );
    assert_eq!(store.read_blob("token_usage.jsonl").unwrap(), b"");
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
        assert!(!store.try_exists("state.json").unwrap());
        assert!(store.list_blobs("").unwrap().is_empty());
        assert!(
            matches!(store.read_checkpoint(), Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound)
        );
        assert!(store.read_blob("state.json").is_err());
        assert!(store.read_stream("state.json", 0..u64::MAX).is_err());
        let (base, checkpoint) = store.checked_binding_inputs().await.unwrap();
        assert!(base.is_empty());
        assert!(checkpoint.is_empty());
        assert_eq!(store.lookup_inputs().await, (base, checkpoint));
        assert!(store
            .replace_checkpoint_with_replacements(
                empty.version().clone(),
                b"{}".to_vec(),
                vec![item(ReservedBlob::SLOT_0, b"bad")],
            )
            .await
            .is_err());
        assert!(!store.exists("state.json"));
        assert!(!store.exists("usage_checkpoint.json"));

        assert!(!dir.path().join("state.json").exists());
        assert!(!dir.path().join("usage_checkpoint.json").exists());
        let raw = b" { \"opaque\" : [null, 3]";
        assert!(store.publish_blob_if_absent("state.json", raw).unwrap());
        assert!(!store.publish_blob_if_absent("state.json", b"{}").unwrap());
        let original = store.read_checkpoint().unwrap();
        assert_eq!(original.bytes(), raw);
        assert_eq!(store.read_blob("state.json").unwrap(), raw);
        assert!(store.try_exists("state.json").unwrap());
        assert!(store
            .list_blobs("state.json")
            .unwrap()
            .iter()
            .any(|name| name == "state.json"));
        assert!(original.decode_object().is_err());
        assert!(store.replace_checkpoint(empty.version(), b"{}").is_err());
        assert_eq!(store.read_checkpoint().unwrap().bytes(), raw);
        assert!(store.lookup_inputs().await.1.is_empty());
        assert!(store.checked_binding_inputs().await.is_err());

        let mut writer = store.append_stream("state.json").await.unwrap();
        writer.write(b" } \n").await.unwrap();
        assert_eq!(store.read_blob("state.json").unwrap(), raw);
        let chunk = store.read_stream("state.json", 0..u64::MAX).unwrap();
        assert_eq!(chunk.bytes, raw);
        assert_eq!(chunk.len, raw.len() as u64);
        writer.flush().await.unwrap();
        let appended = b" { \"opaque\" : [null, 3] } \n";
        assert_eq!(store.read_checkpoint().unwrap().bytes(), appended);
        assert_eq!(store.read_blob("state.json").unwrap(), appended);
        let chunk = store.read_stream("state.json", 0..u64::MAX).unwrap();
        assert_eq!(chunk.bytes, appended);
        assert_eq!(chunk.len, appended.len() as u64);
        assert_eq!(original.bytes(), raw);
        writer.close().await.unwrap();
        let bindings = store.checked_binding_inputs().await.unwrap();
        assert_eq!(bindings.1["opaque"], serde_json::json!([null, 3]));
        assert_eq!(store.lookup_inputs().await, bindings);
        assert_eq!(
            store.replace_checkpoint(original.version(), b"{}").unwrap(),
            CheckpointWrite::Conflict
        );

        let current = store.read_checkpoint().unwrap();

        store.delete_blob("state.json").unwrap();
        assert!(!store.exists("state.json"));
        assert!(
            matches!(store.read_checkpoint(), Err(StateError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound)
        );
        assert!(store.read_blob("state.json").is_err());
        assert!(store.read_stream("state.json", 0..100).is_err());
        assert!(store.checked_binding_inputs().await.unwrap().1.is_empty());
        assert!(store.lookup_inputs().await.1.is_empty());
        assert_eq!(original.bytes(), raw);
        assert_eq!(current.bytes(), appended);

        let republished = b"{\"new\":true}\n";
        assert!(store
            .publish_blob_if_absent("state.json", republished)
            .unwrap());
        let snapshot = store.read_checkpoint().unwrap();
        assert_eq!(snapshot.bytes(), republished);
        assert_eq!(store.read_blob("state.json").unwrap(), republished);
        assert_eq!(snapshot.decode_object().unwrap()["new"], true);
    }
}

#[tokio::test]
async fn strict_binding_inputs_reject_damaged_registry() {
    for damage in ["malformed", "dangling"] {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("state.json"), b"{}").unwrap();
        let store = FileSystemStateStore::from_path(dir.path().to_owned());
        let registry = store.registry_path();
        match damage {
            "malformed" => std::fs::write(&registry, b"{").unwrap(),
            _ => std::os::unix::fs::symlink("missing-registry", &registry).unwrap(),
        }
        assert!(store.checked_binding_inputs().await.is_err(), "{damage}");
        assert!(store.lookup_inputs().await.0.is_empty(), "{damage}");
    }
}

#[test]
fn concurrent_blob_publication_has_one_winner_and_no_leftovers() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("state.json"), b"{}").unwrap();
    let winners: usize = (0..16)
        .map(|index| {
            let root = dir.path().to_owned();
            std::thread::spawn(move || {
                let store = FileSystemStateStore::from_path(root);
                store
                    .publish_blob_if_absent("bail_a1.json", format!("writer-{index}").as_bytes())
                    .unwrap()
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|writer| usize::from(writer.join().unwrap()))
        .sum();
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
