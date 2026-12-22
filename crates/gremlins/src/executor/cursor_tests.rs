//! Persisted progress is observable independently of the live executor task.
use super::{gremlin::GremlinView, run::run_stage, test_harness::GremlinBuilder};
use crate::{
    artifacts::uri::Uri,
    builders::{
        agent::AgentBuilder, artifacts::output, composite::SequenceBuilder, exec::ExecBuilder,
    },
    clients::{client::install_test_backend, error::ClientError, CancelToken},
    definition::StageSpec,
    model_uri::ModelURI,
    test_support::ClosureBackend,
};
use std::{path::Path, sync::Arc, time::Duration};

async fn wait_for(path: &Path) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("primitive must reach its publication barrier");
}

fn writer(agent: bool, ready: &Path, release: &Path) -> StageSpec {
    writer_with_status(agent, ready, release, 0)
}

fn writer_with_status(agent: bool, ready: &Path, release: &Path, status: i32) -> StageSpec {
    let barrier = format!(
        "touch {}; while test ! -f {}; do sleep 0.02; done; exit {status}",
        ready.display(),
        release.display()
    );
    if agent {
        let model =
            ModelURI::parse(&format!("openai/cursor-writer-{}", uuid::Uuid::new_v4())).unwrap();
        let (ready, release) = (ready.to_path_buf(), release.to_path_buf());
        install_test_backend(
            &model.to_string(),
            Arc::new(ClosureBackend::new(
                model.model().to_owned(),
                move |params| {
                    let dir = params.artifact_dir.as_ref().unwrap();
                    std::fs::write(dir.join("one.txt"), "one").unwrap();
                    std::fs::write(dir.join("two.txt"), "two").unwrap();
                    std::fs::write(&ready, "").unwrap();
                    let deadline = std::time::Instant::now() + Duration::from_secs(15);
                    while !release.exists() {
                        if std::time::Instant::now() >= deadline {
                            return Err(ClientError::Runtime {
                                message: format!(
                                    "timed out waiting for release: {}",
                                    release.display()
                                ),
                            });
                        }
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    std::fs::write(ready.with_extension("finished"), "").unwrap();
                    if params
                        .cancel_token
                        .as_ref()
                        .is_some_and(|token| token.is_cancelled())
                    {
                        return Err(ClientError::Cancelled);
                    }
                    if status != 0 {
                        return Err(ClientError::Runtime {
                            message: format!("writer failed with status {status}"),
                        });
                    }
                    Ok(serde_json::from_value(serde_json::json!({})).unwrap())
                },
            )),
        );
        AgentBuilder::new("writer")
            .model(model)
            .prompt("write {one} and {two}")
            .output("one", output("artifact://one.txt"))
            .output("two", output("artifact://two.txt"))
            .build()
            .unwrap()
    } else {
        ExecBuilder::new("writer")
            .cmd(format!(
                "printf one > {{one}}; printf two > {{two}}; {barrier}"
            ))
            .output("one", output("artifact://one.txt"))
            .output("two", output("artifact://two.txt"))
            .build()
            .unwrap()
    }
}

async fn publication_barrier(agent: bool, interrupt: bool) {
    let (sandbox, mut gremlin) = GremlinBuilder::new([]).build();
    let ready = sandbox.path().join("ready");
    let release = sandbox.path().join("release");
    let stage = writer(agent, &ready, &release);
    // Use a fresh definition to resolve the public stage spec through normal dispatch.
    let mut definition = crate::definition::StaticDefinition::from_builder(
        crate::builders::definition::DefinitionBuilder::new(
            "cursor-test",
            ModelURI::parse("openai/cursor-default").unwrap(),
        )
        .stage(stage),
    )
    .unwrap();
    let stage = crate::definition::GremlinDefinition::next_stage(&mut definition)
        .await
        .unwrap();
    let view = GremlinView::from(gremlin.id.as_str()).unwrap();
    {
        let execution = run_stage(&stage, &mut gremlin);
        tokio::pin!(execution);
        tokio::select! {
            result = &mut execution => panic!("primitive completed before barrier: {result:?}"),
            () = wait_for(&ready) => {}
        }
        let pending = view.saved_cursor();
        assert_eq!(pending["name"], "writer");
        assert_eq!(pending["type"], if agent { "agent" } else { "exec" });
        let keys = view.artifact_keys().await;
        assert!(!keys.contains(&"artifact://one.txt".to_owned()));
        assert!(!keys.contains(&"artifact://two.txt".to_owned()));
        if !interrupt {
            std::fs::write(&release, "").unwrap();
            tokio::time::timeout(Duration::from_secs(15), execution)
                .await
                .unwrap()
                .unwrap();
        }
    }
    if interrupt {
        assert_eq!(view.saved_cursor()["name"], "writer");
        let keys = view.artifact_keys().await;
        assert!(!keys.contains(&"artifact://one.txt".to_owned()));
        assert!(!keys.contains(&"artifact://two.txt".to_owned()));
        // Release the backend or command still running after the future was dropped.
        std::fs::write(&release, "").unwrap();
        if agent {
            wait_for(&ready.with_extension("finished")).await;
        }
    } else {
        assert_eq!(view.saved_cursor()["done"], true);
        let keys = view.artifact_keys().await;
        assert!(keys.contains(&"artifact://one.txt".to_owned()));
        assert!(keys.contains(&"artifact://two.txt".to_owned()));
    }
}

#[tokio::test]
async fn exec_outputs_remain_private_until_success() {
    publication_barrier(false, false).await;
}

#[tokio::test]
async fn agent_outputs_remain_private_until_success() {
    publication_barrier(true, false).await;
}

#[tokio::test]
async fn interrupted_exec_keeps_pending_leaf_and_no_outputs() {
    publication_barrier(false, true).await;
}

#[tokio::test]
async fn interrupted_agent_keeps_pending_leaf_and_no_outputs() {
    publication_barrier(true, true).await;
}

async fn failed_writer_keeps_pending_leaf_and_no_outputs(agent: bool, cancel: bool) {
    let (sandbox, mut gremlin) = GremlinBuilder::new([]).build();
    let ready = sandbox.path().join("ready");
    let release = sandbox.path().join("release");
    let token = CancelToken::new();
    gremlin.cancel_token = Some(token.clone());
    let mut definition = crate::definition::StaticDefinition::from_builder(
        crate::builders::definition::DefinitionBuilder::new(
            "cursor-test",
            ModelURI::parse("openai/cursor-default").unwrap(),
        )
        .stage(writer_with_status(
            agent,
            &ready,
            &release,
            if cancel { 0 } else { 7 },
        )),
    )
    .unwrap();
    let stage = crate::definition::GremlinDefinition::next_stage(&mut definition)
        .await
        .unwrap();
    let view = GremlinView::from(gremlin.id.as_str()).unwrap();
    let execution = run_stage(&stage, &mut gremlin);
    tokio::pin!(execution);
    tokio::select! {
        result = &mut execution => panic!("primitive completed before barrier: {result:?}"),
        () = wait_for(&ready) => {}
    }
    let keys = view.artifact_keys().await;
    assert!(!keys.contains(&"artifact://one.txt".to_owned()));
    assert!(!keys.contains(&"artifact://two.txt".to_owned()));
    if cancel {
        // Cancel the live execution; do not simulate cancellation by dropping it.
        token.cancel();
    }
    std::fs::write(&release, "").unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(15), &mut execution)
            .await
            .expect("failed writer must finish after release")
            .is_err()
    );
    let pending = view.saved_cursor();
    assert_eq!(pending["name"], "writer");
    assert_eq!(pending["type"], if agent { "agent" } else { "exec" });
    let keys = view.artifact_keys().await;
    assert!(!keys.contains(&"artifact://one.txt".to_owned()));
    assert!(!keys.contains(&"artifact://two.txt".to_owned()));
}

#[tokio::test]
async fn cancelled_exec_keeps_pending_leaf_and_no_outputs() {
    failed_writer_keeps_pending_leaf_and_no_outputs(false, true).await;
}

#[tokio::test]
async fn cancelled_agent_keeps_pending_leaf_and_no_outputs() {
    failed_writer_keeps_pending_leaf_and_no_outputs(true, true).await;
}

#[tokio::test]
async fn nonzero_exec_keeps_pending_leaf_and_no_outputs() {
    failed_writer_keeps_pending_leaf_and_no_outputs(false, false).await;
}

#[tokio::test]
async fn nonzero_agent_keeps_pending_leaf_and_no_outputs() {
    failed_writer_keeps_pending_leaf_and_no_outputs(true, false).await;
}

#[tokio::test]
async fn nested_repeat_cursor_records_iteration_and_zero_based_child() {
    let (sandbox, mut gremlin) = GremlinBuilder::new([]).build();
    let count = sandbox.path().join("count");
    let ready = sandbox.path().join("ready");
    let release = sandbox.path().join("release");
    let leaf = ExecBuilder::new("leaf")
        .cmd(format!(
            "if test -f {}; then touch {}; while test ! -f {}; do sleep 0.02; done; else touch {}; fi",
            count.display(), ready.display(), release.display(), count.display()
        ))
        .build().unwrap();
    let inner = SequenceBuilder::new("inner")
        .max_iterations(2)
        .stage(ExecBuilder::new("first").cmd("true").build().unwrap())
        .stage(leaf)
        .build()
        .unwrap();
    let outer = SequenceBuilder::new("outer").stage(inner).build().unwrap();
    let mut definition = crate::definition::StaticDefinition::from_builder(
        crate::builders::definition::DefinitionBuilder::new(
            "cursor-test",
            ModelURI::parse("openai/cursor-default").unwrap(),
        )
        .stage(outer),
    )
    .unwrap();
    let stage = crate::definition::GremlinDefinition::next_stage(&mut definition)
        .await
        .unwrap();
    let view = GremlinView::from(gremlin.id.as_str()).unwrap();
    {
        let execution = run_stage(&stage, &mut gremlin);
        tokio::pin!(execution);
        tokio::select! {
            result = &mut execution => panic!("repeat completed before barrier: {result:?}"),
            () = wait_for(&ready) => {}
        }
        let cursor = view.saved_cursor();
        assert_eq!(cursor["name"], "outer");
        assert_eq!(cursor["child_index"], 0);
        assert_eq!(cursor["iteration"], 1);
        assert_eq!(cursor["child"]["name"], "inner");
        assert_eq!(cursor["child"]["child_index"], 1);
        assert_eq!(cursor["child"]["iteration"], 2);
        assert_eq!(cursor["child"]["child"]["name"], "leaf");
        assert_eq!(cursor["child"]["child"]["type"], "exec");
        std::fs::write(&release, "").unwrap();
        tokio::time::timeout(Duration::from_secs(15), execution)
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(view.saved_cursor()["done"], true);
}

async fn duplicate_publication(agent: bool) {
    let (sandbox, mut gremlin) = GremlinBuilder::new([]).build();
    let ready = sandbox.path().join("ready");
    let release = sandbox.path().join("release");
    std::fs::write(&release, "").unwrap();
    gremlin
        .state
        .store_ref()
        .write_bound_bytes(&Uri::parse("artifact://two.txt").unwrap(), b"original")
        .await
        .unwrap();
    let mut definition = crate::definition::StaticDefinition::from_builder(
        crate::builders::definition::DefinitionBuilder::new(
            "cursor-test",
            ModelURI::parse("openai/cursor-default").unwrap(),
        )
        .stage(writer(agent, &ready, &release)),
    )
    .unwrap();
    let stage = crate::definition::GremlinDefinition::next_stage(&mut definition)
        .await
        .unwrap();
    let view = GremlinView::from(gremlin.id.as_str()).unwrap();
    assert!(run_stage(&stage, &mut gremlin).await.is_err());
    let keys = view.artifact_keys().await;
    assert!(!keys.contains(&"artifact://one.txt".to_owned()));
    assert_eq!(view.saved_cursor()["name"], "writer");
}

async fn missing_required_output_does_not_publish_sibling(agent: bool) {
    let (_sandbox, mut gremlin) = GremlinBuilder::new([]).build();
    let stage = if agent {
        let model = ModelURI::parse("openai/cursor-missing-required-output").unwrap();
        install_test_backend(
            &model.to_string(),
            Arc::new(ClosureBackend::new(model.model().to_owned(), |params| {
                let dir = params.artifact_dir.as_ref().unwrap();
                std::fs::write(dir.join("one.txt"), "one").unwrap();
                Ok(serde_json::from_value(serde_json::json!({})).unwrap())
            })),
        );
        AgentBuilder::new("writer")
            .model(model)
            .prompt("write {one} and {two}")
            .output("one", output("artifact://one.txt"))
            .output("two", output("artifact://two.txt"))
            .build()
            .unwrap()
    } else {
        ExecBuilder::new("writer")
            .cmd("printf one > {one}; : {two}")
            .output("one", output("artifact://one.txt"))
            .output("two", output("artifact://two.txt"))
            .build()
            .unwrap()
    };
    let mut definition = crate::definition::StaticDefinition::from_builder(
        crate::builders::definition::DefinitionBuilder::new(
            "cursor-test",
            ModelURI::parse("openai/cursor-default").unwrap(),
        )
        .stage(stage),
    )
    .unwrap();
    let stage = crate::definition::GremlinDefinition::next_stage(&mut definition)
        .await
        .unwrap();
    let view = GremlinView::from(gremlin.id.as_str()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(15), run_stage(&stage, &mut gremlin))
            .await
            .expect("writer with a missing output must finish")
            .is_err()
    );
    let keys = view.artifact_keys().await;
    assert!(!keys.contains(&"artifact://one.txt".to_owned()));
    assert!(!keys.contains(&"artifact://two.txt".to_owned()));
    let pending = view.saved_cursor();
    assert_eq!(pending["name"], "writer");
    assert_eq!(pending["type"], if agent { "agent" } else { "exec" });
}

#[tokio::test]
async fn missing_required_exec_output_does_not_publish_sibling_or_advance_leaf() {
    missing_required_output_does_not_publish_sibling(false).await;
}

#[tokio::test]
async fn missing_required_agent_output_does_not_publish_sibling_or_advance_leaf() {
    missing_required_output_does_not_publish_sibling(true).await;
}

struct FailedOnceBackend(std::sync::atomic::AtomicBool);

#[async_trait::async_trait]
impl crate::clients::backend::Backend for FailedOnceBackend {
    async fn run(
        &self,
        params: crate::clients::backend::RunParams,
        _interactive: crate::clients::InteractiveSession,
    ) -> Result<crate::clients::protocol::CompletedRun, crate::clients::error::ClientError> {
        let dir = params.artifact_dir.unwrap();
        std::fs::write(dir.join("one.txt"), "one").unwrap();
        std::fs::write(dir.join("two.txt"), "two").unwrap();
        if self.0.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(ClientError::Runtime {
                message: "agent failed".into(),
            });
        }
        Ok(serde_json::from_value(serde_json::json!({})).unwrap())
    }

    fn model(&self) -> &str {
        "failed-once"
    }
}

#[tokio::test]
async fn retrying_failed_agent_publishes_outputs_and_completes_cursor() {
    let (_sandbox, mut gremlin) = GremlinBuilder::new([]).build();
    let model = ModelURI::parse("openai/failed-agent-regression").unwrap();
    crate::clients::client::install_test_backend(
        &model.to_string(),
        std::sync::Arc::new(FailedOnceBackend(std::sync::atomic::AtomicBool::new(true))),
    );
    let mut definition = crate::definition::StaticDefinition::from_builder(
        crate::builders::definition::DefinitionBuilder::new("cursor-test", model.clone()).stage(
            AgentBuilder::new("writer")
                .model(model)
                .prompt("write {one} and {two}")
                .output("one", output("artifact://one.txt"))
                .output("two", output("artifact://two.txt"))
                .build()
                .unwrap(),
        ),
    )
    .unwrap();
    let stage = crate::definition::GremlinDefinition::next_stage(&mut definition)
        .await
        .unwrap();
    let view = GremlinView::from(gremlin.id.as_str()).unwrap();
    let result = run_stage(&stage, &mut gremlin).await;
    assert!(
        matches!(result, Err(super::RunError::StageFailed { .. })),
        "{result:?}"
    );
    run_stage(&stage, &mut gremlin).await.unwrap();
    let keys = view.artifact_keys().await;
    assert!(keys.contains(&"artifact://one.txt".to_owned()));
    assert!(keys.contains(&"artifact://two.txt".to_owned()));
    assert_eq!(view.saved_cursor()["done"], true);
}

#[tokio::test]
async fn duplicate_exec_output_does_not_publish_fresh_sibling_or_advance_leaf() {
    duplicate_publication(false).await;
}

#[tokio::test]
async fn duplicate_agent_output_does_not_publish_fresh_sibling_or_advance_leaf() {
    duplicate_publication(true).await;
}
