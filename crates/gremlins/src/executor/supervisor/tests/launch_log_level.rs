use super::*;
use serde_json::json;

#[test]
fn rejects_invalid_strings_and_all_non_string_types() {
    for value in [
        json!(null),
        json!(false),
        json!(1),
        json!([]),
        json!({}),
        json!(""),
        json!("trace"),
        json!("INFO"),
        json!(" info"),
    ] {
        assert!(parse_launch_log_level(&json!({"log_level": value})).is_err());
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn launch_rejects_failed_options_write_before_registration() {
    let sandbox = crate::test_support::Sandbox::new();
    let (shutdown, _rx) = tokio::sync::watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let gremlin = crate::executor::gremlin::Gremlin::init_chat(
        &registry.reserve_chat_id().await.unwrap(),
        &crate::model_uri::ModelURI::parse("openai/true").unwrap(),
        "helpful",
        &sandbox.join("project"),
        &HashMap::new(),
        std::sync::Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let id = gremlin.id().to_owned();
    let lock = registry.lock_inactive(&id).await.unwrap();
    let preparation = Gremlin::arrange_pipeline_preparation_for_test(gremlin, lock);
    let attempt = crate::executor::gremlin::Attempt::select(&id);
    let _blocked = crate::executor::gremlin::block_checkpoint_writes(&id);
    let response = launch_initialized_with_outcome(
        &registry,
        preparation,
        "test",
        "test".into(),
        Some(RunLogLevel::Debug),
        None,
    )
    .await;
    assert_eq!(response["type"], "error", "{response}");
    assert!(response["message"]
        .as_str()
        .unwrap()
        .contains("persist launch options"));
    assert!(!registry.contains_run(&id).await);
    attempt.assert_removed();
}
