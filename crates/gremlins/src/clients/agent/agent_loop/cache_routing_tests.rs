use super::*;
use crate::clients::agent::scripted::{
    named_mock, read_call, reply_turn, scripted_turn, task_call, task_model, task_selector,
    ContextProbe, LoopFixture, Scripted, Step,
};
use crate::clients::agent::task_models::{sync_factory, TaskModelSelector};
use crate::clients::backend::Backend;
use crate::clients::conversation::Conversation;
use crate::conversation::standard::StandardConversation;
use crate::task_kind::{TaskKind, TaskModelKey};
use rig_core::completion::CompletionRequest;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

fn backend(provider: &'static str) -> Arc<dyn Backend> {
    Arc::new(ContextProbe {
        provider,
        seen: Arc::new(Mutex::new(Vec::new())),
    })
}

fn conversation(provider: &'static str) -> Box<dyn Conversation> {
    Box::new(StandardConversation::new(
        "work",
        false,
        None,
        Some(backend(provider)),
        crate::config::RunLimits::default(),
    ))
}

fn stable_key(requests: &[CompletionRequest], count: usize) -> String {
    assert_eq!(requests.len(), count);
    let key = requests[0]
        .options
        .cache_key
        .clone()
        .expect("automatic key");
    uuid::Uuid::parse_str(&key).expect("conversation-owned UUID");
    for request in requests {
        assert_eq!(request.options.cache_key.as_deref(), Some(key.as_str()));
    }
    key
}

#[tokio::test]
async fn multiple_turns_and_retry_reuse_the_conversation_auto_key() {
    for provider in ["chatgpt", "openai", "xai"] {
        let mut fixture = LoopFixture::new();
        let conversation = conversation(provider);
        let expected = conversation.prompt_cache_key().to_owned();
        fixture.conversation(conversation);
        let file = fixture.file("evidence", "evidence");
        let transport = Scripted::steps([
            vec![Step::Events(scripted_turn([read_call("read1", &file)]))],
            vec![Step::HttpError {
                status: http::StatusCode::TOO_MANY_REQUESTS,
                body: "retry".into(),
            }],
            vec![Step::Events(scripted_turn([read_call("read2", &file)]))],
            vec![Step::Events(reply_turn("finished", "done"))],
        ]);
        fixture
            .execute(
                transport.clone().erase("not-a-provider"),
                "work",
                CancelToken::new(),
                loop_opts(None),
            )
            .await
            .unwrap();
        assert_eq!(stable_key(&transport.requests(), 4), expected);
    }
}

#[tokio::test]
async fn sibling_tasks_and_fork_have_distinct_stable_keys_and_parent_restores_its_key() {
    let mut fixture = LoopFixture::new();
    let conversation = conversation("openai");
    let expected_parent = conversation.prompt_cache_key().to_owned();
    fixture.conversation(conversation);
    let file = fixture.file("evidence", "evidence");
    let scout = named_mock(
        "scout",
        [
            scripted_turn([read_call("scout-read", &file)]),
            reply_turn("scout finished", "done"),
        ],
    );
    let implement = named_mock(
        "implement",
        [
            scripted_turn([read_call("implement-read", &file)]),
            reply_turn("implement finished", "done"),
        ],
    );
    let selections = HashMap::from([
        ("scout", task_model(&scout, Some(backend("openai")), None)),
        (
            "implement",
            task_model(&implement, Some(backend("openai")), None),
        ),
    ]);
    fixture.task_models(TaskModelSelector::new(
        HashMap::from([
            (TaskModelKey::Kind(TaskKind::Scout), "scout".into()),
            (TaskModelKey::Kind(TaskKind::Implement), "implement".into()),
        ]),
        sync_factory(move |spec| Ok(selections[spec].clone())),
    ));
    // Fork inherits the parent model, so its two requests occupy the middle slots.
    fixture
        .run(
            "delegate",
            [
                scripted_turn([
                    task_call("scout", "Scout", "inspect"),
                    task_call("implement", "Implement", "implement"),
                    task_call("fork", "Fork", "fork work"),
                ]),
                scripted_turn([read_call("fork-read", &file)]),
                reply_turn("fork finished", "done"),
                reply_turn("parent finished", "done"),
            ],
        )
        .await;
    let requests = fixture.model.requests();
    assert_eq!(requests.len(), 4);
    let parent_key = stable_key(&[requests[0].clone(), requests[3].clone()], 2);
    assert_eq!(parent_key, expected_parent);
    let fork_key = stable_key(&requests[1..3], 2);
    let scout_key = stable_key(&scout.requests(), 2);
    let implement_key = stable_key(&implement.requests(), 2);
    assert_eq!(
        HashSet::from([parent_key, fork_key, scout_key, implement_key]).len(),
        4,
        "parent and every sibling, including Fork, own separate keys"
    );
}

#[tokio::test]
async fn provider_fallback_reaches_inherited_tasks_and_nested_forks_without_a_backend() {
    for provider in ["openai", "anthropic"] {
        for kind in ["Scout", "Implement", "Fork"] {
            let mut fixture = LoopFixture::new();
            let conversation = Box::new(StandardConversation::new(
                "work",
                false,
                None,
                None,
                crate::config::RunLimits::default(),
            ));
            assert_eq!(conversation.request_provider(), None);
            let expected_parent = conversation.prompt_cache_key().to_owned();
            fixture.conversation(conversation);
            fixture.script([
                scripted_turn([task_call("child", kind, "child work")]),
                scripted_turn([task_call("grandchild", "Fork", "nested fork")]),
                reply_turn("grandchild finished", "done"),
                reply_turn("child finished", "done"),
                reply_turn("parent finished", "done"),
            ]);
            let mut opts = loop_opts(None);
            opts.provider = provider;
            fixture.run_with_opts("delegate", opts).await;
            let requests = fixture.model.requests();
            assert_eq!(requests.len(), 5);
            if provider == "openai" {
                let parent = stable_key(&[requests[0].clone(), requests[4].clone()], 2);
                let child = stable_key(&[requests[1].clone(), requests[3].clone()], 2);
                let grandchild = stable_key(&requests[2..3], 1);
                assert_eq!(parent, expected_parent);
                assert_eq!(HashSet::from([parent, child, grandchild]).len(), 3);
            } else {
                assert!(requests.iter().all(|r| r.options.cache_key.is_none()));
            }
        }
    }
}

#[tokio::test]
async fn selected_backend_provider_replaces_fallback_for_child_and_its_fork() {
    let mut fixture = LoopFixture::new();
    fixture.conversation(Box::new(StandardConversation::new(
        "work",
        false,
        None,
        None,
        crate::config::RunLimits::default(),
    )));
    let child = named_mock(
        "child-model",
        [
            scripted_turn([task_call("fork", "Fork", "nested fork")]),
            reply_turn("fork finished", "done"),
            reply_turn("child finished", "done"),
        ],
    );
    // The backend's effective provider takes precedence over both spec and parent.
    fixture.task_models(TaskModelSelector::new(
        HashMap::from([(TaskModelKey::Kind(TaskKind::Scout), "openai/child".into())]),
        sync_factory({
            let child = child.clone();
            move |_| Ok(task_model(&child, Some(backend("anthropic")), None))
        }),
    ));
    fixture.script([
        scripted_turn([task_call("child", "Scout", "inspect")]),
        reply_turn("parent finished", "done"),
    ]);
    let mut opts = loop_opts(None);
    opts.provider = "openai";
    fixture.run_with_opts("delegate", opts).await;
    stable_key(&fixture.model.requests(), 2);
    let requests = child.requests();
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|r| r.options.cache_key.is_none()));
}

async fn assert_backendless_spec_override(
    parent_provider: &'static str,
    spec: &str,
    child_supports_cache: bool,
) {
    let mut fixture = LoopFixture::new();
    let conversation = Box::new(StandardConversation::new(
        "work",
        false,
        None,
        None,
        crate::config::RunLimits::default(),
    ));
    let expected_parent = conversation.prompt_cache_key().to_owned();
    fixture.conversation(conversation);
    let child = named_mock(
        "child-model",
        [
            scripted_turn([task_call("fork", "Fork", "nested fork")]),
            reply_turn("fork finished", "done"),
            reply_turn("child finished", "done"),
        ],
    );
    fixture.task_models(TaskModelSelector::new(
        HashMap::from([(TaskModelKey::Kind(TaskKind::Scout), spec.to_owned())]),
        sync_factory({
            let child = child.clone();
            move |_| Ok(task_model(&child, None, None))
        }),
    ));
    fixture.script([
        scripted_turn([task_call("child", "Scout", "inspect")]),
        reply_turn("parent finished", "done"),
    ]);
    let mut opts = loop_opts(None);
    opts.provider = parent_provider;
    fixture.run_with_opts("delegate", opts).await;
    let parent_requests = fixture.model.requests();
    assert_eq!(parent_requests.len(), 2);
    if parent_provider == "openai" {
        assert_eq!(stable_key(&parent_requests, 2), expected_parent);
    } else {
        assert!(parent_requests
            .iter()
            .all(|r| r.options.cache_key.is_none()));
    }
    let requests = child.requests();
    assert_eq!(requests.len(), 3);
    if child_supports_cache {
        let child_key = stable_key(&[requests[0].clone(), requests[2].clone()], 2);
        let fork_key = stable_key(&requests[1..2], 1);
        assert_eq!(
            HashSet::from([expected_parent, child_key, fork_key]).len(),
            3
        );
    } else {
        assert!(requests.iter().all(|r| r.options.cache_key.is_none()));
    }
}

#[tokio::test]
async fn backendless_supported_spec_override_keys_child_and_nested_fork() {
    for spec in ["xai/child", "model://openai/org/child?temperature=0.2"] {
        assert_backendless_spec_override("anthropic", spec, true).await;
    }
}

#[tokio::test]
async fn backendless_unsupported_spec_override_does_not_key_child_or_nested_fork() {
    for spec in ["anthropic/child", "model://anthropic/child?temperature=0.2"] {
        assert_backendless_spec_override("openai", spec, false).await;
    }
}

#[tokio::test]
async fn backendless_opaque_spec_inherits_parent_provider_through_nested_fork() {
    assert_backendless_spec_override("openai", "mock-child", true).await;
    assert_backendless_spec_override("anthropic", "mock-child", false).await;
}

async fn assert_provider_override(parent_provider: &'static str, child_provider: &'static str) {
    let mut fixture = LoopFixture::new();
    let conversation = conversation(parent_provider);
    let expected_parent = conversation.prompt_cache_key().to_owned();
    fixture.conversation(conversation);
    let file = fixture.file("evidence", "evidence");
    let child = named_mock(
        "child-model",
        [
            scripted_turn([read_call("child-read", &file)]),
            reply_turn("child finished", "done"),
        ],
    );
    fixture.task_models(task_selector(
        TaskKind::Scout,
        &child,
        Some(backend(child_provider)),
        None,
    ));
    fixture.script_task("child work");
    fixture.finish("delegate").await;
    let parent_requests = fixture.model.requests();
    let child_requests = child.requests();
    assert_eq!(parent_requests.len(), 2);
    assert_eq!(child_requests.len(), 2);
    if parent_provider == "anthropic" {
        assert!(parent_requests
            .iter()
            .all(|r| r.options.cache_key.is_none()));
        assert_ne!(stable_key(&child_requests, 2), expected_parent);
    } else {
        assert_eq!(stable_key(&parent_requests, 2), expected_parent);
        assert!(child_requests.iter().all(|r| r.options.cache_key.is_none()));
    }
}

#[tokio::test]
async fn task_override_from_supported_to_unsupported_only_keys_parent_requests() {
    assert_provider_override("openai", "anthropic").await;
}

#[tokio::test]
async fn task_override_from_unsupported_to_supported_only_keys_child_requests() {
    assert_provider_override("anthropic", "xai").await;
}
