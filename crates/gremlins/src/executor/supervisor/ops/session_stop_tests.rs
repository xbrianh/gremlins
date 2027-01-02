use super::*;
use crate::executor::gremlin::Gremlin;
use crate::executor::supervisor::{chat::spawn_chat_gremlin, session_task::spawn_session_task};
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;

#[tokio::test]
async fn stopping_owned_chat_ends_its_persistent_task() {
    let _sandbox = crate::test_support::Sandbox::new();
    let root = tempfile::tempdir().unwrap();
    let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
    let (shutdown, _) = watch::channel(false);
    let registry = Arc::new(RunRegistry::new(shutdown));
    let session = spawn_session_task(
        root.path().to_path_buf(),
        "sess-owned-stop".into(),
        registry.clone(),
        None,
    );
    let chat_id = registry.reserve_chat_id().await.unwrap();
    assert!(session.reserve_chat_run_id(chat_id.clone()).await);
    let lock = registry.lock_inactive(&chat_id).await.unwrap();
    let worker = Gremlin::init_chat(
        &chat_id,
        &model,
        "",
        root.path(),
        &HashMap::new(),
        Arc::new(crate::config::Config::default()),
        "test",
    )
    .await
    .unwrap();
    let handle = spawn_chat_gremlin(
        worker,
        std::sync::Arc::new(lock),
        registry.clone(),
        session.clone(),
    )
    .await
    .unwrap();
    let sessions = Arc::new(Mutex::new(HashMap::from([(
        "sess-owned-stop".into(),
        session.clone(),
    )])));

    let response = handle_session_stop(
        &serde_json::json!({"id": chat_id}),
        &registry,
        &session,
        &sessions,
    )
    .await;
    assert_eq!(response["type"], "ok", "{response}");
    tokio::time::timeout(Duration::from_secs(5), async {
        while !handle.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stopping the owned chat must end its persistent task");
    assert!(session.get_chat_handle().await.is_none());
    assert!(!session.get_chat_ids().await.contains(&chat_id));
    session.teardown(true).await;
}
