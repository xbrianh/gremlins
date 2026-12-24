//! Live artifact contracts on a temporary backing.

use super::artifact_reads::OUTPUTS;
use super::{bind, publish_bytes, publish_file, ArtifactReader};
use crate::artifacts::uri::Uri;
use crate::executor::checkout::Checkout;
use crate::executor::state::contracts::{
    ArtifactRead, CheckpointVersion, CheckpointWrite, StateStore,
};
use crate::executor::state::temporary_store;
use serde_json::{Map, Value};
use std::collections::HashSet;

fn assert_checkpoint_replaced(
    store: &dyn StateStore,
    predecessor: &CheckpointVersion,
    checkpoint: &Map<String, Value>,
) {
    assert_eq!(
        store
            .replace_checkpoint(predecessor, &serde_json::to_vec(checkpoint).unwrap())
            .unwrap(),
        CheckpointWrite::Applied
    );
}

async fn write_file(store: &dyn StateStore, name: &str, content: &str) -> String {
    let uri = Uri::parse(&format!("artifact://{name}")).unwrap();
    publish_bytes(store, &uri, content.as_bytes())
        .await
        .unwrap()
}

#[tokio::test]
async fn bound_regular_files_uses_only_registered_files_without_writes() {
    let store = temporary_store();
    let files = tempfile::tempdir().unwrap();
    let keys = [
        "nested/orphan",
        "marker",
        "deleted",
        "directory",
        "unbound",
        "inline",
    ]
    .map(|name| format!("artifact://{name}"));
    assert!(ArtifactReader::new(&store)
        .bound_regular_files(&keys)
        .await
        .unwrap()
        .is_empty());
    assert!(store.lookup_inputs().await.0.is_empty());
    {
        let backing: &dyn StateStore = &store;
        assert!(ArtifactReader::new(backing)
            .bound_regular_files(&[])
            .await
            .unwrap()
            .is_empty());
        let bindings = ["marker", "deleted"].map(|name| {
            let path = files.path().join(name);
            std::fs::write(&path, []).unwrap();
            path.to_str().unwrap().to_owned()
        });
        let directory = files.path().to_str().unwrap().to_owned();
        for (key, binding) in keys[1..4]
            .iter()
            .zip([&bindings[0], &bindings[1], &directory])
        {
            bind(backing, key, binding).await.unwrap();
        }
        bind(backing, &keys[5], "data:application/octet-stream,%00")
            .await
            .unwrap();
        std::fs::remove_file(&bindings[1]).unwrap();
        let before = store.lookup_inputs().await;
        assert_eq!(
            ArtifactReader::new(backing)
                .bound_regular_files(&keys)
                .await
                .unwrap(),
            HashSet::from([keys[1].clone()])
        );
        assert_eq!(store.lookup_inputs().await, before);
    }
    let inline = "artifact://long-inline".to_string();
    bind(
        &store,
        &inline,
        &format!("data:application/octet-stream,{}", "%00".repeat(100)),
    )
    .await
    .unwrap();
    assert!(ArtifactReader::new(&store)
        .bound_regular_files(&[inline])
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn bound_regular_files_preserves_operational_errors() {
    let store = temporary_store();
    let files = tempfile::tempdir().unwrap();
    let keys = [
        "artifact://first".to_string(),
        "artifact://second".to_string(),
    ];
    let cyclic = files.path().join("cycle");
    std::os::unix::fs::symlink(&cyclic, &cyclic).unwrap();
    bind(&store, &keys[1], cyclic.to_str().unwrap())
        .await
        .unwrap();
    assert!(ArtifactReader::new(&store)
        .bound_regular_files(&keys)
        .await
        .is_err());
}

#[tokio::test]
async fn test_data_uri_unbound_raises_missing() {
    let store: Box<dyn StateStore> = Box::new(temporary_store());
    let err = ArtifactReader::new(store.as_ref())
        .data_uri("nonexistent")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("nonexistent"));
}

#[tokio::test]
async fn published_bytes_persist_and_roundtrip() {
    let store = temporary_store();
    let uri = Uri::parse("artifact://foo.bin").unwrap();
    let key = "artifact://foo.bin";
    {
        let store: &dyn StateStore = &store;
        for bytes in [&[0x00, 0xFF, 0x41][..], &[][..], &[0xFE, 0x25][..]] {
            let binding = publish_bytes(store, &uri, bytes).await.unwrap();
            assert_eq!(
                ArtifactReader::new(store).data_uri(key).await.unwrap(),
                binding
            );
            assert_eq!(
                ArtifactReader::new(store)
                    .read_bound_bytes(key)
                    .await
                    .unwrap(),
                bytes
            );
        }
    }
}

#[tokio::test]
async fn test_commit_idempotent_same_path() {
    async fn scenario(store: &dyn StateStore) {
        let hidden = "artifact://hidden";
        let overridden = "artifact://override";
        bind(store, hidden, "opaque:original").await.unwrap();
        bind(store, overridden, "opaque:base").await.unwrap();
        bind(store, "artifact://unrelated", "opaque:retained")
            .await
            .unwrap();
        let checkpoint = store.read_checkpoint().unwrap();
        let mut state = checkpoint.decode_object().unwrap();
        state.insert("unrelated".into(), serde_json::json!({"preserved": true}));
        state.insert(
            OUTPUTS.into(),
            serde_json::json!({
                (hidden): null, (overridden): "opaque:override", "artifact://ignored": 17
            }),
        );
        assert_checkpoint_replaced(store, checkpoint.version(), &state);

        bind(store, overridden, "opaque:override").await.unwrap();
        let base = store.lookup_inputs().await.0;
        assert_eq!(base[overridden], "opaque:override");
        assert!(!base.contains_key(hidden));

        let snapshot = store.read_checkpoint().unwrap();
        let mut tombstoned = snapshot.decode_object().unwrap();
        tombstoned[OUTPUTS][hidden] = Value::Null;
        assert_checkpoint_replaced(store, snapshot.version(), &tombstoned);
        let uri = Uri::parse(hidden).unwrap();
        let placed = publish_bytes(store, &uri, b"\0\xff").await.unwrap();
        bind(store, hidden, &placed).await.unwrap();
        let error = bind(store, hidden, "opaque:conflicting").await.unwrap_err();
        assert!(error.to_string().contains("duplicate artifact"));
        assert!(error.to_string().contains(hidden));
        bind(store, "artifact://new", "opaque:new").await.unwrap();
        let base = store.lookup_inputs().await.0;
        assert_eq!(base[hidden], placed);
        assert_eq!(base["artifact://unrelated"], "opaque:retained");
        assert_eq!(base["artifact://new"], "opaque:new");
        let raw = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(raw["unrelated"], state["unrelated"]);
        assert_eq!(raw[OUTPUTS][hidden], placed);
        assert_eq!(raw[OUTPUTS][overridden], "opaque:override");
        assert!(raw[OUTPUTS]["artifact://ignored"].is_null());
        assert!(!raw[OUTPUTS]
            .as_object()
            .unwrap()
            .contains_key("artifact://new"));
        assert_eq!(
            ArtifactReader::new(store)
                .read_bound_bytes(hidden)
                .await
                .unwrap(),
            b"\0\xff"
        );
    }
    let filesystem: Box<dyn StateStore> = Box::new(temporary_store());
    scenario(filesystem.as_ref()).await;
}

#[tokio::test]
async fn commit_rejects_malformed_checkpoint_without_changes() {
    let store = temporary_store();
    bind(&store, "artifact://existing", "https://base")
        .await
        .unwrap();
    store.delete_blob("state.json").unwrap();
    assert!(store.publish_blob_if_absent("state.json", b"{").unwrap());
    let before = store.lookup_inputs().await.0;
    assert!(bind(&store, "artifact://new", "https://new").await.is_err());
    assert_eq!(store.read_checkpoint().unwrap().bytes(), b"{");
    assert_eq!(store.lookup_inputs().await.0, before);
}

#[tokio::test]
async fn test_commit_with_missing_file_succeeds() {
    let store = temporary_store();
    let files = tempfile::tempdir().unwrap();
    let missing = files.path().join("does-not-exist.txt");
    bind(&store, "artifact://gone.txt", missing.to_str().unwrap())
        .await
        .unwrap();
    assert!(ArtifactReader::new(&store)
        .data_uri("artifact://gone.txt")
        .await
        .is_ok());
}

#[tokio::test]
async fn published_file_preserves_payload_and_permissions() {
    let filesystem = temporary_store();
    let input = tempfile::tempdir().unwrap();
    let src = input.path().join("src.bin");
    let bytes = [0x00, 0xFF, 0x41, 0x25];
    let uri = Uri::parse("artifact://dst.bin").unwrap();
    let key = "artifact://dst.bin";
    {
        let store: &dyn StateStore = &filesystem;
        let output = tempfile::tempdir().unwrap();
        let destination = output.path().join("export.bin");
        assert!(!ArtifactReader::new(store)
            .copy_bound_to(key, &destination)
            .await
            .unwrap());
        assert!(!destination.exists());
        std::fs::write(&src, bytes).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let binding = publish_file(store, &uri, &src).await.unwrap();
        std::fs::remove_file(&src).unwrap();
        assert_eq!(
            ArtifactReader::new(store).data_uri(key).await.unwrap(),
            binding
        );
        assert_eq!(
            ArtifactReader::new(store)
                .read_bound_bytes(key)
                .await
                .unwrap(),
            bytes
        );
        assert!(ArtifactReader::new(store)
            .copy_bound_to(key, &destination)
            .await
            .unwrap());
        assert_eq!(std::fs::read(&destination).unwrap(), bytes);
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&destination)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o111,
                0o111
            );
        }
    }
}

#[tokio::test]
async fn test_path_escape_prevention() {
    let store: Box<dyn StateStore> = Box::new(temporary_store());
    let uri = Uri::new("artifact".to_string(), "../bad.txt".to_string());
    assert!(publish_bytes(store.as_ref(), &uri, b"payload")
        .await
        .is_err());
}

#[tokio::test]
async fn test_content_with_json_path() {
    let store = temporary_store();
    let files = tempfile::tempdir().unwrap();
    let source = files.path().join("source.json");
    std::fs::write(&source, br#"{"a":{"b":"c"}}"#).unwrap();
    {
        let store: &dyn StateStore = &store;
        bind(store, "artifact://data.json", source.to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(
            ArtifactRead::content(
                &ArtifactReader::new(store),
                "artifact://data.json",
                Some("a.b")
            )
            .await
            .unwrap(),
            "c"
        );
    }
}

#[tokio::test]
async fn test_content_reads_file_containing_uri_text() {
    let store: Box<dyn StateStore> = Box::new(temporary_store());
    write_file(store.as_ref(), "range", "git://range/abc..def").await;
    assert_eq!(
        ArtifactRead::content(
            &ArtifactReader::new(store.as_ref()),
            "artifact://range",
            None
        )
        .await
        .unwrap(),
        "git://range/abc..def",
    );
}

#[tokio::test]
async fn test_is_registered_true_after_file_deleted() {
    let store = temporary_store();
    let files = tempfile::tempdir().unwrap();
    let binding = files.path().join("dead.txt");
    std::fs::write(&binding, "data").unwrap();
    bind(&store, "artifact://dead.txt", binding.to_str().unwrap())
        .await
        .unwrap();
    assert!(ArtifactReader::new(&store)
        .data_uri("artifact://dead.txt")
        .await
        .is_ok());
    std::fs::remove_file(&binding).unwrap();
    assert!(ArtifactReader::new(&store)
        .data_uri("artifact://dead.txt")
        .await
        .is_ok());
}

#[tokio::test]
async fn test_keys_returns_registered_keys() {
    let store: Box<dyn StateStore> = Box::new(temporary_store());
    write_file(store.as_ref(), "a", "").await;
    write_file(store.as_ref(), "b", "").await;
    let mut keys = ArtifactReader::new(store.as_ref()).keys().await;
    keys.sort();
    assert_eq!(keys, vec!["artifact://a", "artifact://b"]);
}

#[tokio::test]
async fn test_checkout_cases() {
    let files = [
        ("a", &b"\0\xffcontent-a"[..]),
        ("b", &b"content-b\x80"[..]),
        ("c", &b"\xfecontent-c\0"[..]),
    ];
    for (name, selected) in [
        ("exact", vec!["a", "b", "c"]),
        ("subset", vec!["a", "c"]),
        ("empty_keys", vec![]),
    ] {
        let filesystem = temporary_store();
        {
            let store: &dyn StateStore = &filesystem;
            for (key, bytes) in files {
                publish_bytes(
                    store,
                    &Uri::parse(&format!("artifact://{key}")).unwrap(),
                    bytes,
                )
                .await
                .unwrap();
            }
            let keys: Vec<_> = selected
                .iter()
                .map(|key| format!("artifact://{key}"))
                .collect();
            let mut checkout = Checkout::new(&ArtifactReader::new(store), &keys)
                .await
                .unwrap();
            let mut actual = checkout.keys().await;
            actual.sort();
            assert_eq!(actual, keys, "{name}: exact selected registrations");
            for (key, bytes) in files {
                let uri = format!("artifact://{key}");
                assert_eq!(
                    checkout.data_uri(&uri).await.is_ok(),
                    selected.contains(&key),
                    "{name}: registration {key}"
                );
                if selected.contains(&key) {
                    let path = checkout.localized_file(&uri).await.unwrap();
                    assert_eq!(
                        std::fs::read(&path).unwrap(),
                        bytes,
                        "{name}: binary content {key}"
                    );
                    assert!(
                        path.starts_with(std::fs::canonicalize(checkout.artifact_dir()).unwrap())
                    );
                    std::fs::write(path, b"changed locally").unwrap();
                    assert_eq!(
                        ArtifactReader::new(store)
                            .read_bound_bytes(&uri)
                            .await
                            .unwrap(),
                        bytes,
                        "{name}: source isolation {key}"
                    );
                } else {
                    assert!(checkout.localized_file(&uri).await.is_err());
                    assert!(checkout
                        .path_for_uri(&Uri::parse(&uri).unwrap())
                        .await
                        .is_err());
                }
            }
            let denied = Uri::parse("artifact://unselected-output").unwrap();
            assert!(checkout.path_for_uri(&denied).await.is_err());
            let output = checkout.artifact_dir().join("unselected-output");
            std::fs::write(&output, b"output").unwrap();
            assert!(checkout
                .commit(&denied.to_string(), output.to_str().unwrap())
                .await
                .is_err());
            assert!(checkout.data_uri(&denied.to_string()).await.is_err());
            assert!(ArtifactReader::new(store)
                .data_uri(&denied.to_string())
                .await
                .is_err());
            let mut after = checkout.keys().await;
            after.sort();
            assert_eq!(
                after, keys,
                "{name}: denied output leaves registrations unchanged"
            );
        }
    }
}
