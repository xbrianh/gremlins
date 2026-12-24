//! Required selection and prepared binding scenarios owned by Gremlin.

use super::artifact_reads::{merge_outputs, ArtifactReader, OUTPUTS};
use super::binding_edits::{bind, prepare_binding_namespace, publish_bytes};
use super::discovery;
use crate::artifacts::uri::Uri;
use crate::executor::state::contracts::{
    ArtifactRead, CheckpointVersion, CheckpointWrite, StateError, StateStore,
};
use crate::executor::state::required_binding_fixture as physical;
use crate::test_support::with_sandbox;
use serde_json::{Map, Value};
use std::collections::HashMap;

fn seed(gremlin_id: &str) -> Vec<u8> {
    format!(
        r#"{{"id": "{gremlin_id}", "cursor": {{"name": "implement", "type": "agent", "done": false}}}}"#
    )
    .into_bytes()
}

fn assert_checkpoint_replaced(
    store: &dyn StateStore,
    version: &CheckpointVersion,
    checkpoint: &Map<String, Value>,
) {
    assert_eq!(
        store
            .replace_checkpoint(version, &serde_json::to_vec(checkpoint).unwrap())
            .unwrap(),
        CheckpointWrite::Applied
    );
}

#[test]
fn reused_child_reconciles_complete_binding_replacement() {
    with_sandbox(None, |sandbox| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            physical::seed_parent(sandbox, &seed("gr-seed-parent"));
            physical::seed_child(sandbox, &seed("gr-seed-child"));
            let parent = discovery::required("gr-seed-parent").unwrap();
            let child = discovery::required("gr-seed-child").unwrap();
            for (key, value) in [
                ("changed", "old"),
                ("retained", "keep"),
                ("omitted", "gone"),
            ] {
                bind(child.as_ref(), key, value).await.unwrap();
            }
            let stale: HashMap<String, String> =
                serde_json::from_slice(&physical::raw_registry(child.as_ref())).unwrap();
            let snapshot = child.read_checkpoint().unwrap();
            let mut checkpoint = snapshot.decode_object().unwrap();
            checkpoint.insert("unrelated".into(), serde_json::json!([1, 2]));
            checkpoint.insert(
                OUTPUTS.into(),
                serde_json::json!({
                    "changed": "old override", "retained": "keep", "omitted": "gone"
                }),
            );
            assert_checkpoint_replaced(child.as_ref(), snapshot.version(), &checkpoint);
            for (key, value) in [("changed", "new"), ("retained", "keep"), ("added", "fresh")] {
                bind(parent.as_ref(), key, value).await.unwrap();
            }
            let prepared = prepare_binding_namespace(parent.as_ref(), "gr-seed-child")
                .await
                .unwrap();
            let reopened = discovery::required("gr-seed-child").unwrap();
            let base: HashMap<String, String> =
                serde_json::from_slice(&physical::raw_registry(reopened.as_ref())).unwrap();
            assert_eq!(
                base,
                HashMap::from([
                    ("changed".into(), "new".into()),
                    ("retained".into(), "keep".into()),
                    ("added".into(), "fresh".into())
                ])
            );
            let raw = reopened.read_checkpoint().unwrap().decode_object().unwrap();
            assert_eq!(raw["unrelated"], checkpoint["unrelated"]);
            assert_eq!(raw[OUTPUTS]["changed"], "new");
            assert_eq!(raw[OUTPUTS]["retained"], "keep");
            assert!(raw[OUTPUTS]["omitted"].is_null());
            assert!(!raw[OUTPUTS].as_object().unwrap().contains_key("added"));
            let mut stale = stale;
            merge_outputs(&raw, &mut stale);
            assert_eq!(stale["changed"], "new");
            assert!(!stale.contains_key("omitted"));
            bind(reopened.as_ref(), "added", "fresh").await.unwrap();
            let after = reopened.read_checkpoint().unwrap().decode_object().unwrap();
            assert!(after[OUTPUTS]["omitted"].is_null());
            drop(prepared);
        });
    });
}

#[test]
fn prepared_binding_namespace_owns_bindings_and_accepts_caller_checkpoint() {
    with_sandbox(None, |sandbox| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let (filesystem, memory) =
                physical::binding_sources(sandbox, &seed("gr-binding-parent"));
            for source in [filesystem.as_ref(), memory.as_ref()] {
                let uri = Uri::parse("artifact://payload.bin").unwrap();
                let original = b"\0\xfforiginal\x80";
                let binary = publish_bytes(source, &uri, original).await.unwrap();
                for key in [
                    "artifact://removed",
                    "artifact://override",
                    "artifact://ignored",
                ] {
                    bind(source, key, "opaque:base").await.unwrap();
                }
                bind(source, "artifact://opaque", "opaque:value")
                    .await
                    .unwrap();
                let reader = ArtifactReader::new(source);
                let mut expected = HashMap::from([
                    (uri.to_string(), binary),
                    ("artifact://removed".into(), "opaque:base".into()),
                    ("artifact://override".into(), "opaque:base".into()),
                    ("artifact://ignored".into(), "opaque:base".into()),
                    ("artifact://opaque".into(), "opaque:value".into()),
                ]);
                assert_eq!(reader.read_bindings().await.unwrap(), expected);
                assert_eq!(
                    reader
                        .keys()
                        .await
                        .into_iter()
                        .collect::<std::collections::HashSet<_>>(),
                    expected.keys().cloned().collect()
                );
                assert_eq!(
                    reader.data_uri("artifact://override").await.unwrap(),
                    expected["artifact://override"]
                );
                let predecessor = source.read_checkpoint().unwrap().version().clone();
                assert_checkpoint_replaced(
                    source,
                    &predecessor,
                    serde_json::json!({"published_outputs": {
                        "artifact://removed": null,
                        "artifact://override": "opaque:override",
                        "artifact://ignored": 42
                    }})
                    .as_object()
                    .unwrap(),
                );
                expected.remove("artifact://removed");
                expected.insert("artifact://override".into(), "opaque:override".into());
                assert_eq!(reader.read_bindings().await.unwrap(), expected);
                assert_eq!(
                    reader
                        .keys()
                        .await
                        .into_iter()
                        .collect::<std::collections::HashSet<_>>(),
                    expected.keys().cloned().collect()
                );
                assert_eq!(
                    reader.data_uri("artifact://override").await.unwrap(),
                    expected["artifact://override"]
                );
                physical::observe_raw_binding_admission(source).await;
                let destination = prepare_binding_namespace(source, "gr-binding-child")
                    .await
                    .unwrap();
                publish_bytes(source, &uri, b"changed source")
                    .await
                    .unwrap();
                assert_eq!(
                    ArtifactReader::new(destination.as_ref())
                        .read_bound_bytes(&uri.to_string())
                        .await
                        .unwrap(),
                    original
                );
                assert_eq!(
                    ArtifactReader::new(destination.as_ref())
                        .data_uri("artifact://opaque")
                        .await
                        .unwrap(),
                    "opaque:value"
                );
                assert_eq!(
                    ArtifactReader::new(destination.as_ref())
                        .read_bindings()
                        .await
                        .unwrap(),
                    HashMap::from([
                        (
                            uri.to_string(),
                            ArtifactReader::new(destination.as_ref())
                                .data_uri(&uri.to_string())
                                .await
                                .unwrap(),
                        ),
                        ("artifact://opaque".into(), "opaque:value".into()),
                        ("artifact://override".into(), "opaque:override".into()),
                        ("artifact://ignored".into(), "opaque:base".into()),
                    ])
                );
                let checkpoint = serde_json::json!({"id": "caller-chosen", "custom": [1, 2, 3]});
                let initialization = destination.begin_initialization().unwrap();
                assert!(matches!(
                    initialization.read_checkpoint(),
                    Err(StateError::Io(error))
                        if error.kind() == std::io::ErrorKind::NotFound
                ));
                initialization
                    .install(&serde_json::to_vec(&checkpoint).unwrap())
                    .unwrap();
                let initialization = destination.begin_initialization().unwrap();
                let first = initialization.read_checkpoint().unwrap();
                let mut expected = first.decode_object().unwrap();
                assert_eq!(expected, checkpoint.as_object().unwrap().clone());
                expected.insert("protected".into(), serde_json::json!({"next": true}));
                let mut bytes = serde_json::to_vec_pretty(&expected).unwrap();
                bytes.push(b'\n');
                initialization.install(&bytes).unwrap();
                let destination: Box<dyn StateStore + Send + Sync> = destination;
                let installed = destination.read_checkpoint().unwrap();
                assert_eq!(installed.bytes(), bytes);
                assert_eq!(installed.decode_object().unwrap(), expected);
                assert_eq!(
                    destination
                        .replace_checkpoint(first.version(), first.bytes())
                        .unwrap(),
                    CheckpointWrite::Conflict
                );
                assert_eq!(destination.read_checkpoint().unwrap().bytes(), bytes);
            }
        });
    });
}

#[test]
fn prepared_namespace_keeps_aliased_bindings_with_copied_payloads() {
    with_sandbox(None, |sandbox| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let (parent, evidence) = physical::aliased_parent(sandbox, &seed("gr-aliased-parent"));
            let uri = Uri::parse("artifact://nested/payload.bin").unwrap();
            let original = b"\0\xffinherited\x80bytes";
            publish_bytes(parent.as_ref(), &uri, original)
                .await
                .unwrap();
            let configured = evidence.nested_binding();
            bind(parent.as_ref(), "artifact://alias", &configured)
                .await
                .unwrap();
            let external_bytes = b"external\0\xfe";
            let external = evidence.create_external_sibling(external_bytes);
            bind(parent.as_ref(), "artifact://external", external.as_str())
                .await
                .unwrap();

            let child = prepare_binding_namespace(parent.as_ref(), "gr-aliased-child")
                .await
                .unwrap();
            publish_bytes(parent.as_ref(), &uri, b"changed parent")
                .await
                .unwrap();
            for key in [uri.to_string(), "artifact://alias".into()] {
                assert_eq!(
                    ArtifactReader::new(child.as_ref())
                        .read_bound_bytes(&key)
                        .await
                        .unwrap(),
                    original
                );
            }
            assert_eq!(
                ArtifactReader::new(child.as_ref())
                    .data_uri(&uri.to_string())
                    .await
                    .unwrap(),
                ArtifactReader::new(child.as_ref())
                    .data_uri("artifact://alias")
                    .await
                    .unwrap()
            );
            assert_eq!(
                ArtifactReader::new(child.as_ref())
                    .read_bound_bytes("artifact://external")
                    .await
                    .unwrap(),
                external_bytes
            );
            assert_eq!(
                ArtifactReader::new(child.as_ref())
                    .data_uri("artifact://external")
                    .await
                    .unwrap(),
                external.as_str()
            );
        });
    });
}
