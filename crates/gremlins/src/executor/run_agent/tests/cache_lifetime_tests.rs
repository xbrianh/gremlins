use super::*;

#[tokio::test]
async fn request_cache_key_survives_chat_submissions_but_not_new_chats() {
    let mut fixture = RunFixture::new(chat_gremlin());
    let store = fixture.gremlin.state.store_ref();
    let snapshot = store.read_checkpoint().unwrap();
    let mut state = snapshot.decode_object().unwrap();
    state.insert("kind".into(), json!("chat"));
    assert!(matches!(
        store
            .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&state).unwrap())
            .unwrap(),
        crate::executor::state::contracts::CheckpointWrite::Applied
    ));
    let spec = "openai/executor-chat-cache-lifetime";
    let model = ModelURI::parse(spec).unwrap();
    let backend = request_backend(3);
    fixture.backend(spec, backend.clone());
    let stages = chat_stages(&mut fixture, &model, [CHAT_A, CHAT_B]).await;
    for stage in &stages {
        execute_node(&mut fixture, stage).await;
    }
    let requests = backend.requests();
    assert_eq!(requests.len(), 2, "one request per submission");
    let first = requests[0].options.cache_key.as_deref().unwrap();
    assert!(!first.is_empty());
    assert_eq!(requests[1].options.cache_key.as_deref(), Some(first));

    // Keep the executor and model, but replace the chat lifetime.
    let stages = chat_stages(&mut fixture, &model, [CHAT_C]).await;
    for stage in &stages {
        execute_node(&mut fixture, stage).await;
    }
    let requests = backend.requests();
    assert_eq!(requests.len(), 3);
    let fresh = requests[2].options.cache_key.as_deref().unwrap();
    assert!(!fresh.is_empty());
    assert_ne!(fresh, first);
}

#[tokio::test]
async fn request_cache_key_is_fresh_for_each_nonchat_stage_invocation() {
    let mut fixture = RunFixture::new(chat_gremlin());
    let spec = "openai/executor-stage-cache-lifetime";
    let backend = request_backend(2);
    fixture.backend(spec, backend.clone());
    let node = StaticDefinition::stub().convert_stage(
        AgentBuilder::new("repeated-stage")
            .prompt("Answer the question.")
            .model(ModelURI::parse(spec).unwrap())
            .build()
            .unwrap(),
    );
    execute_node(&mut fixture, &node).await;
    execute_node(&mut fixture, &node).await;

    let requests = backend.requests();
    assert_eq!(requests.len(), 2, "one request per invocation");
    let first = requests[0].options.cache_key.as_deref().unwrap();
    let second = requests[1].options.cache_key.as_deref().unwrap();
    assert!(!first.is_empty());
    assert!(!second.is_empty());
    assert_ne!(first, second);
}
