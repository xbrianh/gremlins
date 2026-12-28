//! Live artifact contracts on a temporary backing.

use super::{publish_bytes, publish_file, ArtifactReader};
use crate::artifacts::uri::Uri;
use crate::executor::checkout::Checkout;
use crate::executor::state::contracts::{ArtifactRead, ArtifactSource, StateStore};
use crate::executor::state::temporary_store;
use std::collections::HashSet;

async fn write_file(store: &dyn StateStore, name: &str, content: &str) {
    let uri = Uri::parse(&format!("artifact://{name}")).unwrap();
    publish_bytes(store, &uri, content.as_bytes())
        .await
        .unwrap();
}

#[tokio::test]
async fn regular_artifacts_uses_only_published_files_without_writes() {
    let store = temporary_store();
    let keys = [
        "artifact://orphan",
        "artifact://published",
        "artifact://missing",
    ]
    .map(str::to_owned);
    store
        .write_artifact(
            &Uri::parse(&keys[0]).unwrap(),
            ArtifactSource::Bytes(vec![]),
        )
        .await
        .unwrap();
    publish_bytes(&store, &Uri::parse(&keys[1]).unwrap(), b"published")
        .await
        .unwrap();
    let before = store.read_checkpoint().unwrap();
    assert_eq!(
        ArtifactReader::new(&store)
            .bound_regular_files(&keys)
            .await
            .unwrap(),
        HashSet::from([keys[1].clone()])
    );
    assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
}

#[tokio::test]
async fn published_bytes_persist_and_roundtrip() {
    let store = temporary_store();
    let uri = Uri::parse("artifact://foo.bin").unwrap();
    let key = "artifact://foo.bin";
    {
        let store: &dyn StateStore = &store;
        for bytes in [&[0x00, 0xFF, 0x41][..], &[][..], &[0xFE, 0x25][..]] {
            publish_bytes(store, &uri, bytes).await.unwrap();
            assert!(ArtifactReader::new(store).contains(key).await.unwrap());
            assert_eq!(
                store.read_checkpoint().unwrap().decode_object().unwrap()["artifacts"],
                serde_json::json!([key])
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
        publish_file(store, &uri, &src).await.unwrap();
        std::fs::remove_file(&src).unwrap();
        assert!(ArtifactReader::new(store).contains(key).await.unwrap());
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
        publish_file(store, &Uri::parse("artifact://data.json").unwrap(), &source)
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
async fn artifact_key_lookups_reject_malformed_publication_list() {
    let store = temporary_store();
    write_file(&store, "a", "").await;
    let snapshot = store.read_checkpoint().unwrap();
    let mut state = snapshot.decode_object().unwrap();
    state.insert("artifacts".into(), "corrupt".into());
    store
        .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&state).unwrap())
        .unwrap();
    let reader = ArtifactReader::new(&store);
    assert!(reader.keys().await.is_err());
    assert!(reader.contains("artifact://a").await.is_err());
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
                    checkout.contains(&uri).await.unwrap(),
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
            assert!(!checkout.contains(&denied.to_string()).await.unwrap());
            assert!(!ArtifactReader::new(store)
                .contains(&denied.to_string())
                .await
                .unwrap());
            let mut after = checkout.keys().await;
            after.sort();
            assert_eq!(
                after, keys,
                "{name}: denied output leaves registrations unchanged"
            );
        }
    }
}
