#![allow(clippy::await_holding_lock)]

use super::*;
use crate::definition::StaticDefinition;
use crate::executor::gremlin::{GremlinConfig, PreparedPipeline};
use crate::executor::supervisor::session_task::spawn_session_task;
use crate::test_support::Sandbox;

async fn candidate(
    registry: &Arc<RunRegistry>,
    id: &str,
    source: &std::path::Path,
    definition: &StaticDefinition,
) -> Option<PreparedPipeline> {
    Gremlin::arrange_daemon_candidate_for_test(
        registry,
        id,
        "chat",
        source,
        definition,
        &HashMap::new(),
        None,
        &GremlinConfig {
            ephemeral: false,
            extra_sandbox_roots: Vec::new(),
        },
        Arc::new(crate::config::Config::default()),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn fresh_pipeline_and_chat_allocations_exclude_each_other_through_handoff() {
    let sandbox = Sandbox::new();
    let source = sandbox.join("chat.json");
    std::fs::write(&source, r#"{"default_model":"openai/true","stages":[]}"#).unwrap();
    let definition =
        StaticDefinition::from_source_file(&source, None, &crate::config::Config::default())
            .unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let (scan, persisted) = registry.scan_chat_ids().await.unwrap();
    assert!(persisted.is_empty());
    let advertised = registry.select_chat_id(scan, persisted).await.unwrap();
    assert_eq!(advertised.id(), "chat-0001");
    assert!(candidate(&registry, "chat-0001", &source, &definition)
        .await
        .is_none());
    drop(advertised);

    let reservation = registry.reserve_chat_id().await.unwrap();
    assert_eq!(reservation.id(), "chat-0002");
    let session = spawn_session_task(
        sandbox.join("sessions"),
        "sess-allocation".into(),
        registry.clone(),
        None,
    );
    let attempt = session.bind_chat_attempt(reservation).await.unwrap();
    assert_eq!(attempt.id(), "chat-0002");
    assert!(candidate(&registry, "chat-0002", &source, &definition)
        .await
        .is_none());
    drop(attempt);
    session.teardown(false).await;

    let (scan, persisted) = registry.scan_chat_ids().await.unwrap();
    assert!(!persisted.contains("chat-0001"));
    assert!(!persisted.contains("chat-0002"));
    assert!(!persisted.contains("chat-0003"));
    let prepared = candidate(&registry, "chat-0003", &source, &definition)
        .await
        .unwrap();
    let ready = prepared
        .save_options("chat", Some(crate::events::RunLogLevel::Info))
        .unwrap();
    let (receipt, outcome) = oneshot::channel();
    let id = registry
        .launch_ready_with_outcome(
            ready,
            "starting".into(),
            None,
            "chat".into(),
            false,
            Some(receipt),
        )
        .await
        .unwrap();
    assert_eq!(id, "chat-0003");
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), outcome)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(outcome, LaunchOutcome::Success);
    assert!(!registry.contains_run(&id).await);

    let selected = registry.select_chat_id(scan, persisted).await.unwrap();
    assert_eq!(selected.id(), "chat-0004");
    let pipeline = GremlinView::from(&id).unwrap();
    let status = pipeline.status_view();
    assert_eq!(status.id, "chat-0003");
    assert_ne!(status.kind, "chat");
    assert_eq!(status.definition, "chat");
    assert_eq!(status.status, "done");
}
