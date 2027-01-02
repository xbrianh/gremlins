#![allow(clippy::await_holding_lock)]
use super::*;

#[tokio::test]
async fn launch_wait_immediate_executor_result_is_retained() {
    let sandbox = crate::test_support::Sandbox::new();
    let definition = sandbox.join("immediate.json");
    std::fs::write(
        &definition,
        r#"{"default_model":"openai/true","stages":[]}"#,
    )
    .unwrap();
    let definition = crate::definition::StaticDefinition::from_source_file(
        &definition,
        None,
        &crate::config::Config::default(),
    )
    .unwrap();
    let source = sandbox.join("immediate.json");
    let gremlin = Gremlin::init(
        "immediate",
        &source,
        &definition,
        &HashMap::new(),
        None,
        &crate::executor::gremlin::GremlinConfig {
            ephemeral: true,
            extra_sandbox_roots: Vec::new(),
        },
        std::sync::Arc::new(crate::config::Config::default()),
        "test",
    )
    .await
    .unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let lock = registry.lock_inactive(gremlin.id().as_str()).await.unwrap();
    let (tx, rx) = oneshot::channel();
    let id = registry
        .launch_locked(
            std::sync::Arc::new(lock),
            gremlin,
            "starting".into(),
            None,
            "immediate".into(),
            false,
            Some(tx),
        )
        .await
        .unwrap();
    // Observe completed registry cleanup without ever polling the receipt.
    // The executor must deliver the outcome before it removes this entry.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while registry.contains_run(&id).await {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(rx.await.unwrap(), LaunchOutcome::Success);
}
