use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use rig_core::http_client::DynHttpClient;
use rig_core::providers::copilot::DIALECT;
use rig_core::providers::openai::OpenAIConfig;
use rig_core::test_utils::{CapturedHttpRequest, MockHttpResponse, SequencedHttpClient};
use serde_json::{json, Value};

use super::{CopilotBackend, CopilotRunState};
use crate::clients::agent::task::TaskModelSelector;
use crate::clients::backend::{Backend, RunParams};
use crate::clients::client::{install_test_backend, resolve_model};
use crate::clients::interactive::InteractiveSession;
use crate::clients::native::NativeRunState;
use crate::events::CorrId;
use crate::task_kind::TaskKind;

fn unique_id() -> usize {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

const REASONING: &str = "copilot-routing-reasoning";
const SUMMARY: &str = "Copilot routing complete";

fn catalog(model: &str, endpoint: &str) -> MockHttpResponse {
    MockHttpResponse::success(
        json!({"data": [{
            "id": model, "supported_endpoints": [endpoint]
        }]})
        .to_string(),
    )
}

fn responses(tool: &str, args: Value, reasoning: bool) -> MockHttpResponse {
    let mut output = vec![];
    if reasoning {
        output.push(json!({"type":"reasoning", "id":"rs_route", "summary":[
            {"type":"summary_text", "text":REASONING}
        ], "encrypted_content":"opaque-routing-reasoning"}));
    }
    output.push(json!({"type":"function_call", "id":format!("fc_{tool}"),
        "call_id":format!("call_{tool}"), "name":tool,
        "arguments":args.to_string(), "status":"completed"}));
    let event = json!({"type":"response.completed", "response":{
        "id":format!("resp_{tool}"), "status":"completed", "output":output
    }});
    MockHttpResponse::success_typed(format!("data: {event}\n\n"), "text/event-stream")
}

fn chat(tool: &str, args: Value) -> MockHttpResponse {
    let event = json!({"id":"chat_route", "object":"chat.completion.chunk",
        "created":0, "model":"routing-model", "choices":[{"index":0,"delta":{
            "role":"assistant", "tool_calls":[{"index":0,"id":format!("call_{tool}"),
                "type":"function", "function":{"name":tool,"arguments":args.to_string()}}]
        },"finish_reason":null}]});
    let end = json!({"id":"chat_route", "object":"chat.completion.chunk",
        "created":0, "model":"routing-model", "choices":[{"index":0,"delta":{},
            "finish_reason":"tool_calls"}]});
    MockHttpResponse::success_typed(
        format!("data: {event}\n\ndata: {end}\n\ndata: [DONE]\n\n"),
        "text/event-stream",
    )
}

fn done(responses_route: bool) -> MockHttpResponse {
    if responses_route {
        responses("Done", json!({"summary":SUMMARY}), false)
    } else {
        chat("Done", json!({"summary":SUMMARY}))
    }
}

fn build(
    model: &str,
    params: IndexMap<String, String>,
    http: SequencedHttpClient,
) -> Arc<dyn Backend> {
    // A unique credential/base pair keeps the process-wide route cache test-local.
    let nonce = unique_id().to_string();
    let client = OpenAIConfig::with_key(&DIALECT, nonce.clone())
        .with_base_url(format!("https://copilot-{nonce}.test"))
        .connect(http);
    Arc::new(CopilotBackend {
        state: CopilotRunState {
            client,
            strict_tools: false,
            tool_result_array_content: false,
            route: super::parse_route(&params).unwrap(),
            native: NativeRunState::new(
                (),
                model.into(),
                None,
                CopilotBackend::resolve_params(&params).unwrap(),
                "CopilotBackend",
                "copilot",
            ),
        },
    })
}

async fn run(backend: &dyn Backend, cwd: &Path, selector: Option<TaskModelSelector>) {
    let prompt = "Finish the routing test";
    let params = RunParams {
        prompt: prompt.into(),
        cwd: Some(cwd.to_owned()),
        task_models: selector,
        prepopulated_conversation: crate::conversation::new_blank_conversation(prompt, false, None),
        ..RunParams::empty(CorrId::new().with_run("copilot-run-test"))
    };
    let completed = tokio::time::timeout(
        Duration::from_secs(10),
        backend.run(params, InteractiveSession::unattached()),
    )
    .await
    .expect("routing run timed out")
    .unwrap();
    assert_eq!(completed.exit_code, 0);
    assert_eq!(completed.text_result.as_deref(), Some(SUMMARY));
}

fn body(request: &CapturedHttpRequest) -> Value {
    serde_json::from_slice(&request.body).unwrap()
}

fn assert_completion(request: &CapturedHttpRequest, model: &str, endpoint: &str) {
    assert!(request.uri.ends_with(endpoint), "{}", request.uri);
    let body = body(request);
    assert_eq!(body["model"], model);
    assert_eq!(body["stream"], true);
    assert!(
        body.get("route").is_none(),
        "route is transport-only: {body}"
    );
}

fn assert_continuation(request: &CapturedHttpRequest) {
    let body = body(request);
    let input = body["input"].as_array().expect("Responses input");
    assert!(
        input
            .iter()
            .any(|item| item["type"] == "function_call_output"
                && item["call_id"] == "call_Glob"
                && item["output"]
                    .as_str()
                    .is_some_and(|s| s.contains("evidence.txt"))),
        "missing Glob result: {body}"
    );
    assert!(
        input.iter().any(|item| item["type"] == "reasoning"
            && item["id"] == "rs_route"
            && item["summary"][0]["text"] == REASONING
            && item["encrypted_content"] == "opaque-routing-reasoning"),
        "reasoning must survive the tool turn: {body}"
    );
}

#[tokio::test]
async fn automatic_astra_stage_routes_responses_and_replays_reasoning_after_tool() {
    let _env = super::test_support::isolated_env();
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("evidence.txt"), "stage evidence").unwrap();
    let http = SequencedHttpClient::new([
        catalog("gpt-6.2-astra", "/responses"),
        responses("Glob", json!({"pattern":"*.txt"}), true),
        done(true),
    ]);
    let backend = build("gpt-6.2-astra", IndexMap::new(), http.clone());
    run(backend.as_ref(), root.path(), None).await;
    let requests = http.requests();
    assert_eq!(requests.len(), 3);
    assert!(requests[0].uri.ends_with("/models"));
    for request in &requests[1..] {
        assert_completion(request, "gpt-6.2-astra", "/responses");
    }
    assert_continuation(&requests[2]);
}

#[tokio::test]
async fn automatic_chat_and_rig_selected_stage_routes() {
    let _env = super::test_support::isolated_env();
    let root = tempfile::tempdir().unwrap();
    for (model, discovery, endpoint) in [
        (
            "Luna-chat",
            catalog("Luna-chat", "/chat/completions"),
            "/chat/completions",
        ),
        (
            "legacy-codex",
            MockHttpResponse::success(r#"{"data":[]}"#),
            "/responses",
        ),
        (
            "dual-codex",
            MockHttpResponse::success(r#"{"data":[{"id":"dual-codex","supported_endpoints":["/responses","/chat/completions"]}]}"#),
            "/responses",
        ),
        (
            "dual-chat",
            MockHttpResponse::success(r#"{"data":[{"id":"dual-chat","supported_endpoints":["/responses","/chat/completions"]}]}"#),
            "/chat/completions",
        ),
    ] {
        let continuation = if endpoint == "/responses" {
            responses("Glob", json!({"pattern":"*.txt"}), true)
        } else {
            chat("Glob", json!({"pattern":"*.txt"}))
        };
        let http = SequencedHttpClient::new([discovery, continuation, done(endpoint == "/responses")]);
        let backend = build(model, IndexMap::new(), http.clone());
        run(backend.as_ref(), root.path(), None).await;
        let requests = http.requests();
        assert_eq!(requests.len(), 3);
        assert!(requests[0].uri.ends_with("/models"));
        assert_completion(&requests[1], model, endpoint);
        assert_completion(&requests[2], model, endpoint);
        if endpoint == "/chat/completions" {
            let history = body(&requests[2]);
            let messages = history["messages"].as_array().unwrap();
            assert!(messages.iter().any(|message| message["role"] == "tool"));
            assert!(!history.to_string().contains("encrypted_content"));
            assert!(!history.to_string().contains(REASONING));
        }
    }
}

#[tokio::test]
async fn explicit_routes_skip_catalog_and_never_enter_request_body() {
    let _env = super::test_support::isolated_env();
    let root = tempfile::tempdir().unwrap();
    for (model, route, endpoint) in [
        ("Astra", "responses", "/responses"),
        ("forced-codex", "chat", "/chat/completions"),
    ] {
        let http = SequencedHttpClient::new([done(route == "responses")]);
        let backend = build(
            model,
            IndexMap::from([("route".into(), route.into())]),
            http.clone(),
        );
        run(backend.as_ref(), root.path(), None).await;
        let requests = http.requests();
        assert_eq!(requests.len(), 1, "explicit route must bypass /models");
        assert_completion(&requests[0], model, endpoint);
    }
}

#[tokio::test]
async fn luna_task_override_resolves_cross_provider_and_replays_reasoning_after_tool() {
    let mut env = super::test_support::isolated_env();
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("evidence.txt"), "task evidence").unwrap();
    let child_http = SequencedHttpClient::new([
        catalog("gpt-6-luna", "/responses"),
        responses("Glob", json!({"pattern":"*.txt"}), true),
        done(true),
    ]);
    let spec = format!("model://copilot/gpt-6-luna?test_id={}", unique_id());
    let child = build("gpt-6-luna", IndexMap::new(), child_http.clone());
    install_test_backend(&spec, child);
    let selector = TaskModelSelector::new(
        HashMap::from([(TaskKind::Scout, spec)]),
        Arc::new(|spec| {
            let spec = spec.to_owned();
            Box::pin(async move { resolve_model(&spec).await })
        }),
    );
    // The parent uses Chat Completions and does not preserve reasoning. The
    // selected Copilot Task must obtain its own, opposite replay preference.
    env.set("OPENROUTER_API_KEY", "copilot-task-parent");
    env.set("OPENROUTER_BASE_URL", "https://task-parent.test/v1");
    let parent_http = SequencedHttpClient::new([
        chat(
            "Task",
            json!({"kind":"Scout", "prompt":"Find the evidence"}),
        ),
        done(false),
    ]);
    let parent = crate::clients::openai_protocol::with_test_http_client(
        "copilot-task-parent",
        "https://task-parent.test/v1",
        DynHttpClient::new(parent_http.clone()),
        || {
            crate::clients::backends::openrouter::OpenRouterBackend::build(
                "gpt-4o",
                &HashMap::new(),
                &IndexMap::new(),
            )
            .unwrap()
        },
    );
    run(parent.as_ref(), root.path(), selector).await;
    let requests = child_http.requests();
    assert_eq!(
        requests.len(),
        3,
        "Task selection must pair its model and history policy in one discovery"
    );
    assert!(requests[0].uri.ends_with("/models"));
    for request in &requests[1..] {
        assert_completion(request, "gpt-6-luna", "/responses");
    }
    assert_continuation(&requests[2]);
    let requests = parent_http.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        body(&requests[1])["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["role"] == "tool"
                && message["content"]
                    .as_str()
                    .is_some_and(|s| s.contains(SUMMARY))),
        "parent must receive successful Task result"
    );
}
