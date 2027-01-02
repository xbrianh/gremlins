use super::*;
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::executor::gremlin::GremlinConfig;
use crate::executor::supervisor::run_registry::RunRegistry;
use crate::executor::test_harness::exec;
use crate::test_support::Sandbox;
use std::collections::HashMap;

#[tokio::test]
async fn ephemeral_pipeline_forks_and_rewinds_within_its_namespace() {
    let sandbox = Sandbox::new();
    let mut definition = StaticDefinition::new(
        "ephemeral-rewind".into(),
        sandbox.join(".gremlins/demo.gremlin.md"),
        crate::model_uri::ModelURI::parse("test/model").unwrap(),
        Default::default(),
        Vec::new(),
        None,
        Vec::new(),
        None,
    );
    definition.stages = vec![ParallelBuilder::new("group")
        .stage(
            SequenceBuilder::new("branch")
                .stage(exec("first", "true"))
                .stage(exec("last", "true"))
                .build()
                .unwrap(),
        )
        .build()
        .unwrap()];
    let global = crate::executor::gremlin::namespace();
    let before = global.occupied_keys("").await.unwrap();
    let registry = Arc::new(RunRegistry::new(tokio::sync::watch::channel(false).0));
    let mut parent = Gremlin::init(
        "ephemeral-rewind",
        &sandbox.join(".gremlins/demo.gremlin.md"),
        &definition,
        &HashMap::new(),
        None,
        &GremlinConfig {
            ephemeral: true,
            ..Default::default()
        },
        Arc::new(config::Config::default()),
        "test",
    )
    .await
    .unwrap();
    let parent_id = parent.id().to_string();
    let namespace = parent.location.0.clone();
    let original_key = parent.location.1.clone();
    let _parent_lock = registry.acquire_id_lock(&parent_id).await;
    parent.bind_registry(registry.clone());
    let completed = parent.run(None).await;
    assert_eq!(*completed.outcome().as_ref().unwrap(), 0);

    let parent = Gremlin::open_in(&namespace, &parent_id).await.unwrap();
    let state = parent
        .state
        .read_checkpoint()
        .await
        .unwrap()
        .decode_object()
        .unwrap();
    let child_id = state["cursor"]["branches"]["branch"]["cursor_run_id"]
        .as_str()
        .expect("completed parallel branch records its child")
        .to_owned();
    let _child_lock = registry.acquire_id_lock(&child_id).await;
    let child = parent.open_child(&child_id).await.unwrap();
    let child_key = child.location.1.clone();
    let (successor, stage, _) = parent
        .prepare_opened_resume(Some("group.branch.first".into()))
        .await
        .unwrap();
    assert_eq!(stage, "group");
    let state = successor
        .state
        .read_checkpoint()
        .await
        .unwrap()
        .decode_object()
        .unwrap();
    let seed = &state["cursor"]["branches"]["branch"]["rewind_seed"];
    assert_eq!(seed["source_snapshot"]["source"], child_id);
    assert_eq!(seed["cursor"]["child"]["name"], "first");
    assert_ne!(successor.location.1, original_key);
    assert_ne!(successor.location.1, child_key);
    let mut expected_keys = vec![original_key, child_key, successor.location.1.clone()];
    expected_keys.sort();
    assert_eq!(namespace.list("").await.unwrap(), expected_keys);
    assert_eq!(global.occupied_keys("").await.unwrap(), before);
    let (child_successor, stage, _) = child
        .prepare_opened_resume(Some("branch.first".into()))
        .await
        .unwrap();
    assert_eq!(stage, "branch");
    assert_eq!(global.occupied_keys("").await.unwrap(), before);
    child_successor.clean(true).await;
    successor.clean(true).await;
    assert!(namespace.list("").await.unwrap().is_empty());
    drop(completed);
}
