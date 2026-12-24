use super::{
    prepare_rewind_destination, publish_rewind, read_planning_state, ArtifactReader, Gremlin,
};
use crate::executor::state::{
    self,
    contracts::{ArtifactRead, BindingSelection, CheckpointWrite, NamespaceCompanions, StateStore},
    rewind_contract_fixture as physical,
};
use serde_json::Value;

#[test]
fn rewind_selects_bindings_from_protected_source_outputs() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            for filesystem in [false, true] {
                let (id, disk, memory) = physical::binding_sources(|id| {
                    serde_json::json!({
                        "id": id, "progress_history_complete": true, "progress_history": []
                    })
                    .as_object()
                    .unwrap()
                    .clone()
                });
                let store: &dyn StateStore = if filesystem {
                    disk.as_ref()
                } else {
                    memory.as_ref()
                };
                let initial = serde_json::json!({
                    "id": id, "progress_history_complete": true, "progress_history": []
                });
                for (key, binding) in [
                    ("override", "opaque:base-override"),
                    ("removed", "opaque:base-removed"),
                    ("ignored", "opaque:base-ignored"),
                    ("plain", "opaque:base-plain"),
                ] {
                    super::bind(store, key, binding).await.unwrap();
                }
                let before = store.read_checkpoint().unwrap();
                let mut source = initial.as_object().unwrap().clone();
                source.insert(
                    "published_outputs".into(),
                    serde_json::json!({
                        "override": "opaque:supplied", "empty": "", "removed": null,
                        "ignored": {"not": "a binding"}, "unrequested": "opaque:unrequested"
                    }),
                );
                assert_eq!(
                    store
                        .replace_checkpoint(before.version(), &serde_json::to_vec(&source).unwrap())
                        .unwrap(),
                    CheckpointWrite::Applied
                );
                let expected = read_planning_state(store).unwrap();
                let mut planned = expected.clone();
                planned.remove("published_outputs");
                let (checkpoint, companions) =
                    prepare_rewind_destination(&expected, &planned, None).unwrap();
                let keys = [
                    "override", "empty", "removed", "ignored", "plain", "plain", "missing",
                ]
                .map(String::from);
                let successor = publish_rewind(store, &expected, &keys, &checkpoint, &companions)
                    .await
                    .unwrap();
                assert_eq!(
                    ArtifactReader::new(successor.as_ref())
                        .read_bindings()
                        .await
                        .unwrap(),
                    std::collections::HashMap::from([
                        ("override".into(), "opaque:supplied".into()),
                        ("empty".into(), "".into()),
                        ("ignored".into(), "opaque:base-ignored".into()),
                        ("plain".into(), "opaque:base-plain".into()),
                    ]),
                    "filesystem={filesystem}"
                );
            }
        });
    });
}

#[tokio::test]
async fn memory_namespace_resolves_base_bindings_at_publication() {
    let memory = state::directoryless_store();
    super::bind(&memory, "supplied", "opaque:physical")
        .await
        .unwrap();
    let selections = [
        BindingSelection::Base { key: "late".into() },
        BindingSelection::Supplied {
            key: "supplied".into(),
            binding: "opaque:selected".into(),
        },
    ];
    let namespace = Gremlin::acquire_namespace(&memory).await.unwrap();
    let checkpoint = namespace.read_checkpoint().unwrap();
    let predecessor = Gremlin::select_predecessor(&checkpoint.decode_object().unwrap()).unwrap();
    super::bind(&memory, "late", "opaque:late-insertion")
        .await
        .unwrap();
    assert_eq!(
        memory.read_checkpoint().unwrap().bytes(),
        checkpoint.bytes()
    );
    let successor = Gremlin::publish_successor(
        namespace
            .begin_successor(
                &selections,
                b"{}",
                &NamespaceCompanions::new(predecessor, None, Vec::new()),
            )
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        ArtifactReader::new(successor.as_ref())
            .read_bindings()
            .await
            .unwrap(),
        std::collections::HashMap::from([
            ("late".into(), "opaque:late-insertion".into()),
            ("supplied".into(), "opaque:selected".into()),
        ])
    );
}

#[tokio::test]
async fn recorded_rewind_retains_directoryless_child_binding() {
    use crate::artifacts::uri::Uri;
    use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
    use crate::executor::rewind::plan;
    use crate::executor::test_harness::exec;
    use serde_json::json;

    let (id, child, pending_registration) = physical::unregistered_child();
    let keep = "artifact://retained.bin";
    let binding = super::publish_bytes(
        child.as_ref(),
        &Uri::parse(keep).unwrap(),
        b"\0\xff\x80saved",
    )
    .await
    .unwrap();
    let predecessor = child.read_checkpoint().unwrap();
    let prefix = json!({"name":"branch", "type":"sequence", "done":false,
        "iteration":1, "child_index":0,
        "child":{"name":"prefix", "type":"exec", "done":true}});
    let history = json!([{"cursor":prefix, "outputs":{keep:binding}}]);
    let snapshot = json!({
        "id":id,
        "cursor":{"name":"branch", "type":"sequence", "done":true,
            "iteration":1, "child_index":1},
        "progress_history_complete":true, "progress_history":history
    });
    assert_eq!(
        child
            .replace_checkpoint(
                predecessor.version(),
                &serde_json::to_vec(snapshot.as_object().unwrap()).unwrap()
            )
            .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    );
    let _registration = pending_registration.register();
    let stages = vec![ParallelBuilder::new("group")
        .stage(
            SequenceBuilder::new("branch")
                .stage(exec("prefix", "true"))
                .stage(exec("leaf", "true"))
                .build()
                .unwrap(),
        )
        .build()
        .unwrap()];
    let parent = state::directoryless_store();
    let state = json!({
        "cursor":{"name":"group", "type":"parallel", "done":false,
            "branches":{"branch":{"name":"branch", "type":"branch",
                "done":true, "cursor_run_id":id}}},
        "progress_history_complete":true, "progress_history":[]
    });
    let rewind = plan(
        &ArtifactReader::new(&parent),
        &stages,
        state.as_object().unwrap(),
        "group.branch.leaf",
    )
    .await
    .unwrap();
    let seed = &rewind.cursor["branches"]["branch"]["rewind_seed"];
    assert_eq!(seed["cursor"]["child"]["name"], "leaf");
    assert_eq!(seed["keys"], json!([keep]));
    assert_eq!(
        seed["source_snapshot"],
        json!({
            "bindings":{keep:binding}, "history":history
        })
    );
}

#[test]
fn filesystem_stage_fork_copies_local_aliases_but_preserves_external_siblings() {
    use crate::artifacts::uri::Uri;

    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "publication-aliased-fork";
            let initial = serde_json::json!({"id": id, "attempt": 1});
            let (creator, evidence) = physical::aliased_fork(initial.as_object().unwrap());
            let store = creator.as_ref();
            super::publication::initialize(store, b"committed").unwrap();
            let uri = Uri::parse("artifact://nested/payload.bin").unwrap();
            let key = uri.to_string();
            let alias_key = "artifact://alias";
            let external_key = "artifact://external";
            let original = b"\0\xffinherited\x80bytes";
            let source_binding = super::publish_bytes(store, &uri, original).await.unwrap();
            let alias_binding = evidence.local_alias(&source_binding);
            super::bind(store, alias_key, &alias_binding).await.unwrap();

            let external_bytes = b"external\0\xfe";
            let external_binding = evidence.create_external_sibling(external_bytes);
            super::bind(store, external_key, &external_binding)
                .await
                .unwrap();

            let expected = read_planning_state(store).unwrap();
            let mut child_fields = expected.clone();
            child_fields.insert("attempt".into(), Value::from(2));
            let (destination, companions) =
                prepare_rewind_destination(&expected, &child_fields, None).unwrap();
            let keys = vec![key.clone(), alias_key.into(), external_key.into()];
            let child = publish_rewind(store, &expected, &keys, &destination, &companions)
                .await
                .unwrap();

            // Mutate only after promotion so retained aliases must be independent.
            super::publish_bytes(store, &uri, b"changed source")
                .await
                .unwrap();
            for local_key in [&key[..], alias_key] {
                assert_eq!(
                    ArtifactReader::new(child.as_ref())
                        .read_bound_bytes(local_key)
                        .await
                        .unwrap(),
                    original
                );
            }
            let destination_binding = ArtifactReader::new(child.as_ref())
                .data_uri(&key)
                .await
                .unwrap();
            assert_eq!(
                ArtifactReader::new(child.as_ref())
                    .data_uri(alias_key)
                    .await
                    .unwrap(),
                destination_binding
            );
            assert_eq!(
                ArtifactReader::new(child.as_ref())
                    .data_uri(external_key)
                    .await
                    .unwrap(),
                external_binding
            );
            assert_eq!(
                ArtifactReader::new(child.as_ref())
                    .read_bound_bytes(external_key)
                    .await
                    .unwrap(),
                external_bytes
            );
        });
    });
}
