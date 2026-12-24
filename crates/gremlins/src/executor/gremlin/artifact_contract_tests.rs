//! Live artifact contracts with independent, fixed physical evidence.

use super::artifact_reads::OUTPUTS;
use super::{bind, publish_bytes, publish_file, ArtifactReader};
use crate::artifacts::uri::Uri;
use crate::executor::checkout::Checkout;
use crate::executor::state;
use crate::executor::state::artifact_contract_fixture as fixture;
use crate::executor::state::contracts::{
    ArtifactRead, CheckpointVersion, CheckpointWrite, StateStore,
};
use crate::executor::state::required_binding_fixture::raw_registry;
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};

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
    let (store, evidence) = fixture::fresh();
    let keys = [
        "nested/orphan",
        "marker",
        "deleted",
        "directory",
        "unbound",
        "inline",
    ]
    .map(|name| format!("artifact://{name}"));
    assert!(ArtifactReader::new(store.as_ref())
        .bound_regular_files(&keys)
        .await
        .unwrap()
        .is_empty());
    evidence.assert_registry_absent();
    let memory = state::directoryless_store();
    for backing in [store.as_ref(), &memory as &dyn StateStore] {
        assert!(ArtifactReader::new(backing)
            .bound_regular_files(&[])
            .await
            .unwrap()
            .is_empty());
        for (key, binding) in keys[1..4].iter().zip(evidence.metadata_bindings()) {
            bind(backing, key, &binding).await.unwrap();
        }
        bind(backing, &keys[5], "data:application/octet-stream,%00")
            .await
            .unwrap();
        evidence.remove_deleted();
        let before = evidence.registry_image();
        assert_eq!(
            ArtifactReader::new(backing)
                .bound_regular_files(&keys)
                .await
                .unwrap(),
            HashSet::from([keys[1].clone()])
        );
        assert_eq!(evidence.registry_image(), before);
        evidence.assert_no_nested();
    }
    let inline = "artifact://long-inline".to_string();
    bind(
        &memory,
        &inline,
        &format!("data:application/octet-stream,{}", "%00".repeat(100)),
    )
    .await
    .unwrap();
    assert!(ArtifactReader::new(&memory)
        .bound_regular_files(&[inline])
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn bound_regular_files_preserves_operational_errors() {
    let (store, evidence) = fixture::fresh();
    let keys = [
        "artifact://first".to_string(),
        "artifact://second".to_string(),
    ];
    let cyclic = evidence.cycle_binding();
    bind(store.as_ref(), &keys[1], &cyclic).await.unwrap();
    assert!(ArtifactReader::new(store.as_ref())
        .bound_regular_files(&keys)
        .await
        .is_err());
    evidence.damage_registry(b"not json");
    assert!(ArtifactReader::new(store.as_ref())
        .bound_regular_files(&keys)
        .await
        .is_err());
    assert!(ArtifactReader::new(store.as_ref()).keys().await.is_empty());
    evidence.registry_to_absent_link();
    assert!(ArtifactReader::new(store.as_ref())
        .bound_regular_files(&keys)
        .await
        .is_err());
    drop(evidence);
    assert!(ArtifactReader::new(store.as_ref())
        .bound_regular_files(&keys)
        .await
        .is_err());
}

#[tokio::test]
async fn test_data_uri_unbound_raises_missing() {
    let (store, _evidence) = fixture::fresh();
    let err = ArtifactReader::new(store.as_ref())
        .data_uri("nonexistent")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("nonexistent"));
}

#[tokio::test]
async fn published_bytes_persist_and_roundtrip() {
    let (filesystem, evidence) = fixture::fresh_roundtrip();
    let memory = state::directoryless_store();
    let uri = Uri::parse("artifact://foo.bin").unwrap();
    let key = "artifact://foo.bin";
    for store in [filesystem.as_ref(), &memory as &dyn StateStore] {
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
    let binding = ArtifactReader::new(filesystem.as_ref())
        .data_uri(key)
        .await
        .unwrap();
    evidence.assert_foo_payload(&binding, &[0xFE, 0x25]);
    let reopened = evidence.reopen();
    assert_eq!(
        ArtifactReader::new(reopened.as_ref())
            .data_uri(key)
            .await
            .unwrap(),
        binding
    );
    assert_eq!(
        ArtifactReader::new(reopened.as_ref())
            .read_bound_bytes(key)
            .await
            .unwrap(),
        [0xFE, 0x25]
    );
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
        let base: HashMap<String, String> = serde_json::from_slice(&raw_registry(store)).unwrap();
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
        let base: HashMap<String, String> = serde_json::from_slice(&raw_registry(store)).unwrap();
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
    let (filesystem, _evidence) = fixture::prepared();
    filesystem
        .begin_initialization()
        .unwrap()
        .install(b"{}")
        .unwrap();
    scenario(filesystem.as_ref()).await;
    scenario(&state::directoryless_store()).await;
}

#[tokio::test]
async fn commit_rejects_unreadable_binding_snapshots() {
    for case in [
        "malformed registry",
        "malformed checkpoint",
        "dangling registry",
    ] {
        let (store, evidence) = fixture::fresh();
        evidence.seed_binding_snapshots(
            br#"{"artifact://existing":"https://base"}"#,
            br#"{"published_outputs":{"artifact://existing":"https://override"}}"#,
        );
        match case {
            "malformed registry" => evidence.damage_registry(b"{"),
            "malformed checkpoint" => evidence.damage_checkpoint(b"{"),
            "dangling registry" => evidence.registry_to_missing_link(),
            _ => unreachable!(),
        }
        let before = if case == "dangling registry" {
            evidence.dangling_binding_image()
        } else {
            evidence.binding_image()
        };
        assert!(
            bind(store.as_ref(), "artifact://new", "https://new")
                .await
                .is_err(),
            "{case}"
        );
        let after = if case == "dangling registry" {
            evidence.dangling_binding_image()
        } else {
            evidence.binding_image()
        };
        assert_eq!(after, before, "{case}");
    }
}

#[tokio::test]
async fn test_commit_with_missing_file_succeeds() {
    let (store, evidence) = fixture::fresh();
    let missing = evidence.missing_binding();
    bind(store.as_ref(), "artifact://gone.txt", &missing)
        .await
        .unwrap();
    assert!(ArtifactReader::new(store.as_ref())
        .data_uri("artifact://gone.txt")
        .await
        .is_ok());
}

#[tokio::test]
async fn published_file_preserves_payload_and_permissions() {
    let (filesystem, evidence) = fixture::fresh();
    let memory = state::directoryless_store();
    let input = tempfile::tempdir().unwrap();
    let src = input.path().join("src.bin");
    let bytes = [0x00, 0xFF, 0x41, 0x25];
    let uri = Uri::parse("artifact://dst.bin").unwrap();
    let key = "artifact://dst.bin";
    for (store, _is_filesystem) in [
        (filesystem.as_ref(), true),
        (&memory as &dyn StateStore, false),
    ] {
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
        #[cfg(unix)]
        if _is_filesystem {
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
    let binding = ArtifactReader::new(filesystem.as_ref())
        .data_uri(key)
        .await
        .unwrap();
    evidence.assert_dst_payload(&binding, &bytes);
}

#[tokio::test]
async fn test_path_escape_prevention() {
    let (store, _evidence) = fixture::fresh();
    let uri = Uri::new("artifact".to_string(), "../bad.txt".to_string());
    assert!(publish_bytes(store.as_ref(), &uri, b"payload")
        .await
        .is_err());
}

#[tokio::test]
async fn test_content_with_json_path() {
    let (filesystem, evidence) = fixture::fresh();
    let memory = state::directoryless_store();
    let source = evidence.source_json_binding(br#"{"a":{"b":"c"}}"#);
    for store in [filesystem.as_ref(), &memory as &dyn StateStore] {
        bind(store, "artifact://data.json", &source).await.unwrap();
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
    let (store, _evidence) = fixture::fresh();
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
    let (store, evidence) = fixture::fresh();
    let binding = write_file(store.as_ref(), "dead.txt", "data").await;
    assert!(ArtifactReader::new(store.as_ref())
        .data_uri("artifact://dead.txt")
        .await
        .is_ok());
    evidence.remove_dead_payload(&binding);
    assert!(ArtifactReader::new(store.as_ref())
        .data_uri("artifact://dead.txt")
        .await
        .is_ok());
}

#[tokio::test]
async fn test_keys_returns_registered_keys() {
    let (store, _evidence) = fixture::fresh();
    write_file(store.as_ref(), "a", "").await;
    write_file(store.as_ref(), "b", "").await;
    let mut keys = ArtifactReader::new(store.as_ref()).keys().await;
    keys.sort();
    assert_eq!(keys, vec!["artifact://a", "artifact://b"]);
}

#[tokio::test]
async fn test_filesystem_and_memory_checkout_cases() {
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
        let (filesystem, evidence) = fixture::fresh();
        let memory = state::directoryless_store();
        for store in [filesystem.as_ref(), &memory as &dyn StateStore] {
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
            evidence.assert_checkout_isolated(checkout.artifact_dir());
        }
    }
}
