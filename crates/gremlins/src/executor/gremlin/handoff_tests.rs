use super::{confirmed_store, validate_gremlin_id, ArtifactReader};
use crate::executor::state::{contracts::MissingArtifact, handoff_fixture::HandoffFixture};
use std::os::unix::fs::PermissionsExt;

#[tokio::test]
async fn handed_off_namespace_never_reads_substitute_bytes() {
    let mut fixture = HandoffFixture::new();
    let id = fixture.id().to_owned();
    let revision = "same";
    let base = serde_json::json!({"id": id, "definition_revision": revision});
    let mut registry = serde_json::Map::new();
    for name in [
        "input",
        "detour",
        "missing",
        "unreadable",
        "link",
        "relative",
        "dot",
    ] {
        registry.insert(
            format!("artifact://{name}"),
            serde_json::json!(fixture.spelling(name)),
        );
    }
    let base_registry = serde_json::to_vec(&registry).unwrap();
    registry.insert(
        "artifact://mixed".into(),
        serde_json::json!(fixture.spelling("outside")),
    );
    for name in ["mixed-marker", "neighbor", "neighbor-marker"] {
        registry.insert(
            format!("artifact://{name}"),
            serde_json::json!(fixture.spelling(name)),
        );
    }
    let mut checkpoint = base.clone();
    checkpoint["published_outputs"] =
        serde_json::json!({"artifact://mixed": fixture.spelling("mixed")});
    fixture.install(
        &serde_json::to_vec(&base).unwrap(),
        &base_registry,
        &serde_json::to_vec(&registry).unwrap(),
        &serde_json::to_vec(&checkpoint).unwrap(),
    );
    let validated = validate_gremlin_id(&id).unwrap();
    let (store, _) = confirmed_store(&validated).unwrap();
    let parent = tempfile::tempdir().unwrap();
    let mixed_is_local = fixture.mixed_is_local();
    assert_eq!(
        ArtifactReader::new(store.as_ref())
            .read_bound_bytes("artifact://input")
            .await
            .unwrap(),
        b"original"
    );
    fixture.assert_initial_blobs(store.as_ref(), revision);
    let mixed_bytes: &[u8] = if mixed_is_local {
        b"original"
    } else {
        b"case sibling"
    };
    fixture.substitute();
    assert!(ArtifactReader::new(store.as_ref())
        .read_bound_bytes("artifact://detour")
        .await
        .is_err());
    for (name, expected, mode) in [
        (
            "mixed",
            mixed_bytes,
            if mixed_is_local { 0o751 } else { 0o640 },
        ),
        ("neighbor", b"neighbor bytes".as_slice(), 0o604),
    ] {
        let key = format!("artifact://{name}");
        assert_eq!(
            ArtifactReader::new(store.as_ref())
                .read_bound_bytes(&key)
                .await
                .unwrap(),
            expected
        );
        let destination = parent.path().join(format!("exported-{name}"));
        assert!(ArtifactReader::new(store.as_ref())
            .copy_bound_to(&key, &destination)
            .await
            .unwrap());
        assert_eq!(std::fs::read(&destination).unwrap(), expected);
        assert_eq!(
            std::fs::metadata(&destination)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            mode
        );
    }
    let metadata_keys = [
        "artifact://mixed-marker".to_owned(),
        "artifact://neighbor-marker".to_owned(),
    ];
    let mut expected_metadata = std::collections::HashSet::from([metadata_keys[1].clone()]);
    if mixed_is_local {
        expected_metadata.insert(metadata_keys[0].clone());
    }
    assert_eq!(
        ArtifactReader::new(store.as_ref())
            .bound_regular_files(&metadata_keys)
            .await
            .unwrap(),
        expected_metadata
    );
    checkpoint["published_outputs"]["artifact://mixed"] =
        serde_json::json!(fixture.spelling("changed"));
    fixture.change(&serde_json::to_vec(&checkpoint).unwrap());
    assert_eq!(
        ArtifactReader::new(store.as_ref())
            .read_bound_bytes("artifact://mixed")
            .await
            .unwrap(),
        b"live suffix"
    );
    let destination = parent.path().join("exported-changed");
    assert!(ArtifactReader::new(store.as_ref())
        .copy_bound_to("artifact://mixed", &destination)
        .await
        .unwrap());
    assert_eq!(std::fs::read(&destination).unwrap(), b"live suffix");
    assert_eq!(
        std::fs::metadata(&destination)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o710
    );
    let changed_keys = ["artifact://mixed".to_owned()];
    assert_eq!(
        ArtifactReader::new(store.as_ref())
            .bound_regular_files(&changed_keys)
            .await
            .unwrap(),
        changed_keys.into_iter().collect()
    );
    fixture.assert_retained_blobs(store.as_ref());
    assert_eq!(
        ArtifactReader::new(store.as_ref())
            .read_bound_bytes("artifact://input")
            .await
            .unwrap(),
        b"original"
    );
    for name in ["relative", "dot"] {
        let key = format!("artifact://{name}");
        assert_eq!(
            ArtifactReader::new(store.as_ref())
                .read_bound_bytes(&key)
                .await
                .unwrap(),
            b"original"
        );
        let destination = parent.path().join(format!("exported-{name}"));
        assert!(ArtifactReader::new(store.as_ref())
            .copy_bound_to(&key, &destination)
            .await
            .unwrap());
        assert_eq!(std::fs::read(&destination).unwrap(), b"original");
        assert_eq!(
            std::fs::metadata(&destination)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o751
        );
    }
    let destination = parent.path().join("exported");
    assert!(ArtifactReader::new(store.as_ref())
        .copy_bound_to("artifact://input", &destination)
        .await
        .unwrap());
    assert_eq!(std::fs::read(&destination).unwrap(), b"original");
    assert_eq!(
        std::fs::metadata(&destination)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o751
    );
    let missing = ArtifactReader::new(store.as_ref())
        .read_bound_bytes("artifact://missing")
        .await
        .unwrap_err();
    assert!(missing.is::<MissingArtifact>());
    assert_eq!(
        missing.to_string(),
        MissingArtifact {
            key: "artifact://missing".to_owned()
        }
        .to_string()
    );
    let keys = ["unreadable", "link", "relative", "dot"].map(|name| format!("artifact://{name}"));
    assert_eq!(
        ArtifactReader::new(store.as_ref())
            .bound_regular_files(&keys)
            .await
            .unwrap(),
        keys.into_iter().collect()
    );
    assert!(ArtifactReader::new(store.as_ref())
        .read_bound_bytes("artifact://link")
        .await
        .is_err());
    fixture.probe_writes(store.as_ref()).await;
}
