use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use rig_core::completion::CompletionRequest;
use rig_core::http_client::middleware::HttpMiddleware;
use rig_core::http_client::{DynHttpClient, Exchange, Result as HttpResult};
use rig_core::providers::chatgpt::{self, auth::FileTokenStore};
use rig_core::test_utils::{CapturedHttpRequest, MockHttpResponse, SequencedHttpClient};
use rig_core::wasm_compat::WasmBoxedFuture;
use serde_json::json;

use super::ChatGptBackend;
use crate::clients::backend::{Backend, RunParams};
use crate::clients::chatgpt_auth::{store_dir, ACCESS_TOKEN_ENV};
use crate::clients::interactive::InteractiveSession;
use crate::events::CorrId;
use crate::test_support::EnvGuard;

const TASK_SPEC: &str = "chatgpt/gpt-5.3-codex";

fn done_response() -> MockHttpResponse {
    MockHttpResponse::success_typed(include_str!("done.sse"), "text/event-stream")
}

fn isolated_env(root: &Path) -> EnvGuard {
    let mut env = EnvGuard::lock();
    env.set("GREMLINS_SANDBOX_ROOT", root);
    env.remove(ACCESS_TOKEN_ENV);
    env
}

fn build(http: DynHttpClient) -> Arc<dyn Backend> {
    ChatGptBackend::build_with("gpt-5.4", &HashMap::new(), &IndexMap::new(), http).unwrap()
}

fn write_record(path: &Path, token: &str, account: Option<&str>) {
    let record = json!({"access_token": token, "account_id": account, "expires_at": i64::MAX});
    fs::write(path, record.to_string()).unwrap();
}

fn seed_oauth() -> PathBuf {
    let dir = store_dir();
    fs::create_dir_all(&dir).unwrap();
    let path = FileTokenStore::new(dir).path("chatgpt");
    write_record(&path, "first-token", Some("first-account"));
    path
}

fn assert_request(request: &CapturedHttpRequest, model: &str, token: &str, account: Option<&str>) {
    assert_eq!(
        request.uri,
        format!("{}/responses", chatgpt::DIALECT.base_url)
    );
    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
    assert_eq!(body["model"], model);
    assert_eq!(body["stream"], true);
    assert_eq!(
        request.headers["authorization"].to_str().unwrap(),
        format!("Bearer {token}")
    );
    assert_eq!(
        request
            .headers
            .get("chatgpt-account-id")
            .map(|v| v.to_str().unwrap()),
        account
    );
}

async fn run(backend: &dyn Backend, cwd: &Path) {
    let prompt = "Say hello";
    let params = RunParams {
        prompt: prompt.into(),
        prepopulated_conversation: crate::conversation::new_blank_conversation(prompt, false, None),
        cwd: Some(cwd.to_owned()),
        ..RunParams::empty(CorrId::new().with_run("chatgpt-run-test"))
    };
    let completed = tokio::time::timeout(
        Duration::from_secs(10),
        backend.run(params, InteractiveSession::unattached()),
    )
    .await
    .expect("timed out waiting for Responses run")
    .unwrap();
    assert_eq!(completed.exit_code, 0);
    assert_eq!(completed.text_result.as_deref(), Some("Hello from ChatGPT"));
}

#[tokio::test]
async fn run_uses_env_bearer_and_completes_from_responses_stream() {
    let root = tempfile::tempdir().unwrap();
    let mut env = isolated_env(root.path());
    env.set(ACCESS_TOKEN_ENV, "env-token");
    let config_dir = root.path().join("config");
    fs::create_dir(&config_dir).unwrap();
    fs::write(
        config_dir.join("providers.yaml"),
        "chatgpt:\n  token: file-token\n",
    )
    .unwrap();

    let http = SequencedHttpClient::new([done_response()]);
    let backend = build(DynHttpClient::new(http.clone()));
    run(backend.as_ref(), root.path()).await;
    let requests = http.requests();
    assert_eq!(requests.len(), 1);
    assert_request(&requests[0], "gpt-5.4", "env-token", None);
}

#[tokio::test]
async fn same_task_model_uses_current_sign_in_and_stops_sending_after_removal() {
    let root = tempfile::tempdir().unwrap();
    let http = SequencedHttpClient::new([done_response(), done_response(), done_response()]);
    let (backend, path) = {
        let _env = isolated_env(root.path());
        let path = seed_oauth();
        (build(DynHttpClient::new(http.clone())), path)
    };
    let model = backend.make_model(TASK_SPEC).await.unwrap().unwrap();
    let send = || async {
        model
            .stream(CompletionRequest::new("Say hello"))?
            .finish()
            .await
    };

    for (token, account) in [
        ("second-token", Some("second-account")),
        ("third-token", Some("third-account")),
        ("no-account-token", None),
    ] {
        write_record(&path, token, account);
        send().await.unwrap();
        assert_request(
            http.requests().last().unwrap(),
            "gpt-5.3-codex",
            token,
            account,
        );
    }

    fs::remove_file(path).unwrap();
    let error = send().await.unwrap_err().to_string();
    assert!(error.contains("gremlins auth chatgpt login"), "{error}");
    let error = backend.make_model(TASK_SPEC).await.unwrap_err().to_string();
    assert!(error.contains("gremlins auth chatgpt login"), "{error}");
    assert_eq!(
        http.requests().len(),
        3,
        "signed-out requests must not reach the transport"
    );
}

struct ExpireSignInOnResponse(PathBuf);

impl HttpMiddleware for ExpireSignInOnResponse {
    fn after_response<'a>(
        &'a self,
        _: Exchange<'a>,
        _: http::StatusCode,
        _: &'a http::HeaderMap,
    ) -> WasmBoxedFuture<'a, HttpResult<()>> {
        Box::pin(async {
            let record = fs::read_to_string(&self.0).unwrap();
            let mut record: serde_json::Value = serde_json::from_str(&record).unwrap();
            if record["access_token"] == "first-token" {
                record["expires_at"] = json!(0);
                record["refresh_token"] = json!("refresh");
                fs::write(&self.0, record.to_string()).unwrap();
            }
            Ok(())
        })
    }
}

fn glob_response() -> MockHttpResponse {
    let first_turn = json!({
        "type": "response.completed", "response": {
            "status": "completed", "id": "resp_glob", "model": "gpt-5.4", "output": [{
                "type": "function_call", "id": "fc_glob", "call_id": "call_glob",
                "name": "Glob", "arguments": r#"{"pattern":"*.txt"}"#, "status": "completed"
            }]
        }
    });
    MockHttpResponse::success_typed(format!("data: {first_turn}\n\n"), "text/event-stream")
}

fn assert_cache_identity(first: &CapturedHttpRequest, second: &CapturedHttpRequest) -> String {
    let first_body: serde_json::Value = serde_json::from_slice(&first.body).unwrap();
    let second_body: serde_json::Value = serde_json::from_slice(&second.body).unwrap();
    let key = first_body["prompt_cache_key"].as_str().unwrap();
    assert!(!key.is_empty());
    assert_eq!(second_body["prompt_cache_key"], key);
    for request in [first, second] {
        assert_eq!(request.headers["session-id"].to_str().unwrap(), key);
        assert!(!request.headers.contains_key("session_id"));
    }
    key.to_owned()
}

#[tokio::test]
async fn oauth_run_refreshes_expired_sign_in_on_next_tool_turn() {
    let root = tempfile::tempdir().unwrap();
    let _env = isolated_env(root.path());
    let path = seed_oauth();
    let http = SequencedHttpClient::new([
        glob_response(),
        MockHttpResponse::success(r#"{"access_token":"next-token","refresh_token":"rotated"}"#),
        done_response(),
    ]);
    let backend = build(
        DynHttpClient::new(http.clone()).with_middleware(ExpireSignInOnResponse(path.clone())),
    );
    run(backend.as_ref(), root.path()).await;

    let requests = http.requests();
    assert_eq!(requests.len(), 3);
    assert_request(
        &requests[0],
        "gpt-5.4",
        "first-token",
        Some("first-account"),
    );
    assert_eq!(requests[1].uri, "https://auth.openai.com/oauth/token");
    assert!(!requests[1].headers.contains_key("authorization"));
    assert_request(&requests[2], "gpt-5.4", "next-token", None);
    assert_cache_identity(&requests[0], &requests[2]);
    let record: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(record["refresh_token"], "rotated");
    let body: serde_json::Value = serde_json::from_slice(&requests[2].body).unwrap();
    assert!(
        body["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["type"] == "function_call_output"),
        "second request must continue the tool turn, not replay the prompt"
    );
}

#[tokio::test]
async fn run_honors_explicit_raw_prompt_cache_key_on_each_tool_turn() {
    let root = tempfile::tempdir().unwrap();
    let mut env = isolated_env(root.path());
    env.set(ACCESS_TOKEN_ENV, "env-token");
    let http = SequencedHttpClient::new([glob_response(), done_response()]);
    let key = "explicit-agent-cache-key";
    let params = IndexMap::from([("prompt_cache_key".into(), key.into())]);
    let backend = ChatGptBackend::build_with(
        "gpt-5.4",
        &HashMap::new(),
        &params,
        DynHttpClient::new(http.clone()),
    )
    .unwrap();

    run(backend.as_ref(), root.path()).await;

    let requests = http.requests();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        assert_request(request, "gpt-5.4", "env-token", None);
    }
    assert_eq!(assert_cache_identity(&requests[0], &requests[1]), key);
    assert!(!result_text(&requests[1], "call_glob").is_empty());
}

const REPORT: &str = "artifact://report.txt";
const EMPTY: &str = "artifact://empty.txt";
const OPTIONAL: &str = "artifact://notes.txt";
const DIAGNOSTIC: &str = "DISTINCTIVE-RETRY-DIAGNOSTIC";

fn producer_definition(
    model: &str,
    configure: impl FnOnce(crate::builders::AgentBuilder) -> crate::builders::AgentBuilder,
) -> crate::definition::StaticDefinition {
    use crate::builders::{AgentBuilder, DefinitionBuilder, SequenceBuilder};
    let producer = AgentBuilder::new("inner")
        .output("report", REPORT)
        .output("empty", EMPTY)
        .output("notes?", OPTIONAL)
        .prompt("report={report}\nempty={empty}\nnotes={notes}");
    let seq = SequenceBuilder::new("outer")
        .stage(configure(producer).build().unwrap())
        .build()
        .unwrap();
    DefinitionBuilder::new("nested", crate::model_uri::ModelURI::parse(model).unwrap())
        .stage(seq)
        .build()
        .unwrap()
}

fn proposed_done(summary: &str, turn: usize) -> MockHttpResponse {
    let sse = include_str!("done.sse")
        .replace("Hello from ChatGPT", summary)
        .replace("_1\"", &format!("_{turn}\""));
    MockHttpResponse::success_typed(sse, "text/event-stream")
}

fn result_text(request: &CapturedHttpRequest, call_id: &str) -> String {
    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
    body["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "function_call_output" && item["call_id"] == call_id)
        .and_then(|item| item["output"].as_str())
        .unwrap_or_else(|| panic!("missing tool result for {call_id}: {}", body["input"]))
        .to_owned()
}

// Act as the scripted producer between the first rejection and the next Done.
// Read its actual write destinations from the interpolated model prompt, not
// from the assessor (which must not have run yet) or the rejection message.
struct WriteAfterReminder {
    http: SequencedHttpClient,
    state: std::sync::Weak<dyn crate::executor::state::StateStore + Send + Sync>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
    main_state_dir: PathBuf,
}

impl HttpMiddleware for WriteAfterReminder {
    fn after_response<'a>(
        &'a self,
        _: Exchange<'a>,
        _: http::StatusCode,
        _: &'a http::HeaderMap,
    ) -> WasmBoxedFuture<'a, HttpResult<()>> {
        Box::pin(async move {
            let requests = self.http.requests();
            let state = self.state.upgrade().expect("run still owns the state");
            for uri in [REPORT, EMPTY, OPTIONAL] {
                assert!(!state.is_registered(uri).await, "premature commit of {uri}");
            }
            if requests.len() != 2 {
                return Ok(());
            }
            assert_eq!(self.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            let reminder = result_text(&requests[1], "call_1");
            let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
            let prompt = body["input"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|item| item["content"][0]["text"].as_str())
                .find(|text| text.lines().any(|line| line.starts_with("report=")))
                .unwrap();
            for (key, uri, contents) in [
                ("report", REPORT, Some("produced")),
                ("empty", EMPTY, Some("")),
                ("notes", OPTIONAL, None),
            ] {
                let prefix = format!("{key}=");
                let path = Path::new(
                    prompt
                        .lines()
                        .find_map(|line| line.strip_prefix(&prefix))
                        .unwrap(),
                );
                assert!(
                    path.is_absolute() && path.ends_with(uri.trim_start_matches("artifact://"))
                );
                assert!(
                    !path.starts_with(&self.main_state_dir),
                    "not a checkout: {path:?}"
                );
                assert!(!path.exists(), "presence check created {path:?}");
                assert_eq!(
                    reminder.contains(path.to_str().unwrap()) || reminder.contains(uri),
                    contents.is_some(),
                    "{reminder}"
                );
                if let Some(text) = contents {
                    tokio::fs::write(path, text).await.unwrap();
                }
            }
            Ok(())
        })
    }
}

async fn run_producer(
    fx: &crate::test_support::GitSandbox,
    definition: &crate::definition::StaticDefinition,
    model: &str,
    summaries: &[&str],
    calls: Arc<std::sync::atomic::AtomicUsize>,
) -> (crate::executor::gremlin::Gremlin, Vec<CapturedHttpRequest>) {
    use crate::clients::client::{install_test_backend, Client};
    use crate::events::{subscribe_run, EventKind};
    use crate::executor::gremlin::{Gremlin, GremlinConfig};

    let mut gremlin = Gremlin::init(
        "gr-producer",
        fx.definition_path(),
        definition,
        &HashMap::new(),
        None,
        &GremlinConfig {
            ephemeral: true,
            ..Default::default()
        },
    )
    .unwrap();
    // A same-named file outside the producer's artifact checkout must not satisfy Done.
    fs::write(gremlin.cwd().join("report.txt"), "decoy").unwrap();
    let http = SequencedHttpClient::new(
        summaries
            .iter()
            .enumerate()
            .map(|(i, s)| proposed_done(s, i + 1)),
    );
    seed_oauth();
    let transport = DynHttpClient::new(http.clone()).with_middleware(WriteAfterReminder {
        http: http.clone(),
        state: Arc::downgrade(&gremlin.state.store_handle()),
        calls,
        main_state_dir: gremlin.state.state_dir().canonicalize().unwrap(),
    });
    let spec = Client::parse(model).unwrap();
    let backend =
        ChatGptBackend::build_with(spec.model(), &HashMap::new(), &IndexMap::new(), transport)
            .unwrap();
    install_test_backend(&spec.to_string(), backend);
    let (_subscription, mut events) = subscribe_run(gremlin.id.as_str());
    let exit = tokio::time::timeout(Duration::from_secs(30), gremlin.run(None))
        .await
        .expect("producer timed out")
        .unwrap();
    assert_eq!(exit, 0);
    let mut completions = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let EventKind::Done { summary, .. } = event.kind() {
            completions.push(summary.clone());
        }
    }
    assert_eq!(completions, [*summaries.last().unwrap()]);
    assert_eq!(http.requests().len(), summaries.len());
    assert_eq!(
        gremlin.state.content(REPORT, None).await.unwrap(),
        "produced"
    );
    assert_eq!(gremlin.state.content(EMPTY, None).await.unwrap(), "");
    assert!(!gremlin.state.is_registered(OPTIONAL).await);
    (gremlin, http.requests())
}

#[tokio::test]
async fn nested_native_done_check_retries_same_conversation_through_public_run() {
    use crate::builders::DoneVerdict;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let fx = crate::test_support::GitSandbox::new();
    if fx.is_skipped() {
        return;
    }
    let model = "chatgpt/gpt-done-check";
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let contexts = observed.clone();
    let definition = producer_definition(model, |agent| {
        agent.done_check(move |ctx| {
            let n = seen.fetch_add(1, Ordering::SeqCst);
            assert_eq!(ctx.summary, ["review", "accepted"][n]);
            assert!(!ctx.cancel.is_cancelled());
            assert_eq!(ctx.outputs.len(), 2);
            for (key, uri, contents) in [("report", REPORT, "produced"), ("empty", EMPTY, "")] {
                let output = ctx.outputs.iter().find(|o| o.key == key).unwrap();
                assert_eq!(output.uri, uri);
                assert_eq!(fs::read_to_string(&output.path).unwrap(), contents);
            }
            contexts.lock().unwrap().push(ctx);
            async move {
                if n == 0 {
                    DoneVerdict::Retry(DIAGNOSTIC.into())
                } else {
                    DoneVerdict::Accept
                }
            }
        })
    });
    let (gremlin, requests) = run_producer(
        &fx,
        &definition,
        model,
        &["missing", "review", "accepted"],
        calls.clone(),
    )
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(result_text(&requests[2], "call_2").contains(DIAGNOSTIC));
    let missing = result_text(&requests[1], "call_1");
    let committed_report = PathBuf::from(gremlin.state.data_uri(REPORT).await.unwrap());
    let committed_empty = PathBuf::from(gremlin.state.data_uri(EMPTY).await.unwrap());
    for ctx in observed.lock().unwrap().iter() {
        assert_eq!(ctx.cwd, gremlin.cwd());
        for output in &ctx.outputs {
            let committed = if output.uri == REPORT {
                &committed_report
            } else {
                &committed_empty
            };
            assert_ne!(
                &output.path, committed,
                "assessor saw the main registry path"
            );
            assert!(output
                .path
                .ends_with(output.uri.trim_start_matches("artifact://")));
            assert!(missing.contains(output.path.to_str().unwrap()));
        }
    }
}

fn reload(definition: &crate::definition::StaticDefinition) -> crate::definition::StaticDefinition {
    use crate::definition::{GremlinDefinition, StaticDefinition};
    StaticDefinition::deserialize_owned(&definition.serialize().unwrap()).unwrap()
}

fn init_gremlin(
    fx: &crate::test_support::GitSandbox,
    id: &str,
    definition: &crate::definition::StaticDefinition,
) -> crate::executor::gremlin::Gremlin {
    use crate::executor::gremlin::{Gremlin, GremlinConfig};
    let gremlin = Gremlin::init(
        id,
        fx.definition_path(),
        definition,
        &HashMap::new(),
        None,
        &GremlinConfig {
            ephemeral: true,
            ..Default::default()
        },
    )
    .unwrap();
    // A same-named file outside the producer's artifact checkout must not satisfy Done.
    fs::write(gremlin.cwd().join("report.txt"), "decoy").unwrap();
    gremlin
}

/// Runs the gremlin against `transport`; returns the run result (stringified
/// error) and the summaries of every emitted completion.
async fn drive(
    gremlin: &mut crate::executor::gremlin::Gremlin,
    model: &str,
    transport: DynHttpClient,
) -> (Result<i32, String>, Vec<String>) {
    use crate::clients::client::{install_test_backend, Client};
    use crate::events::{subscribe_run, EventKind};
    seed_oauth();
    let spec = Client::parse(model).unwrap();
    let backend =
        ChatGptBackend::build_with(spec.model(), &HashMap::new(), &IndexMap::new(), transport)
            .unwrap();
    install_test_backend(&spec.to_string(), backend);
    let (_subscription, mut events) = subscribe_run(gremlin.id.as_str());
    let result = tokio::time::timeout(Duration::from_secs(30), gremlin.run(None))
        .await
        .expect("run timed out")
        .map_err(|e| e.to_string());
    let mut completions = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let EventKind::Done { summary, .. } = event.kind() {
            completions.push(summary.clone());
        }
    }
    (result, completions)
}

#[tokio::test]
async fn no_outputs_and_no_command_complete_without_executables() {
    use crate::builders::{AgentBuilder, DefinitionBuilder, SequenceBuilder};
    let fx = crate::test_support::GitSandbox::new();
    assert!(!fx.is_skipped(), "git sandbox setup must succeed");
    let model = "chatgpt/gpt-dsl-bare";
    let seq = SequenceBuilder::new("outer")
        .stage(AgentBuilder::new("inner").prompt("go").build().unwrap())
        .build()
        .unwrap();
    let definition = reload(
        &DefinitionBuilder::new("nested", crate::model_uri::ModelURI::parse(model).unwrap())
            .stage(seq)
            .build()
            .unwrap(),
    );
    let mut gremlin = init_gremlin(&fx, "gr-bare", &definition);
    let empty = tempfile::tempdir().unwrap();
    gremlin
        .env
        .insert("PATH".into(), empty.path().display().to_string());
    let http = SequencedHttpClient::new([proposed_done("finished", 1)]);
    let (result, completions) = drive(&mut gremlin, model, DynHttpClient::new(http.clone())).await;
    assert_eq!(result, Ok(0));
    assert_eq!(completions, ["finished"]);
    assert_eq!(http.requests().len(), 1);
}

#[tokio::test]
async fn standalone_reloaded_dsl_agent_checks_checkout_files() {
    let fx = crate::test_support::GitSandbox::new();
    assert!(!fx.is_skipped(), "git sandbox setup must succeed");
    let model = "chatgpt/gpt-standalone-dsl";
    let definition = reload(&producer_definition(model, |agent| agent));
    let (_, requests) = run_producer(
        &fx,
        &definition,
        model,
        &["missing", "accepted"],
        Default::default(),
    )
    .await;
    let reminder = result_text(&requests[1], "call_1");
    assert!(!reminder.contains("artifact://"), "{reminder}");
}

// ── shared `implement` stage: baseline resolution ──────────────────────────

const IMPLEMENT_DEFINITION: &str = r#"{
  prompt_dir: "prompts",
  bootstrap: {
    source: { plan: { type: "filepath" } },
    launch_cmds: [
      'gremlins:bind_artifact("artifact://plan.md", plan)',
      'SHA=$(git -C "$GREMLINS_PROJECT_ROOT" rev-parse HEAD) && git -C "$GREMLINS_PROJECT_ROOT" worktree add --detach "$GREMLIN_WORKDIR" "$SHA" && echo "$SHA" > "$GREMLINS_STATE_DIR/artifacts/base_sha"',
    ],
    cli_out: { base_sha: "artifact://base_sha" },
  },
  default_model: "chatgpt/gpt-implement-nudge",
  "stage-definitions": { "check-and-fix": "check-and-fix" },
  stages: [
    {
      name: "implement-and-qa",
      type: "implement-and-qa",
      options: { verify_cmds: "true" },
    },
  ],
}"#;

/// A disposable project carrying the checked-in `.gremlins` definitions.
fn implement_project(definition: &str) -> crate::test_support::GitSandbox {
    let fx = crate::test_support::GitSandbox::with_definition(definition);
    assert!(!fx.is_skipped(), "git sandbox setup must succeed");
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.gremlins");
    let overlay = fx.repo_path().join(".gremlins");
    for dir in ["stages", "prompts", "bin"] {
        let copied = std::process::Command::new("cp")
            .arg("-R")
            .arg(source.join(dir))
            .arg(&overlay)
            .status()
            .unwrap();
        assert!(copied.success());
    }
    for (key, value) in [("user.name", "Test"), ("user.email", "test@example.com")] {
        let set = crate::test_support::git(fx.repo_path(), &["config", key, value]);
        assert!(set.status.success());
    }
    fs::write(fx.repo_path().join("plan.txt"), "do the thing\n").unwrap();
    fs::write(fx.repo_path().join("feature.txt"), "zero\n").unwrap();
    crate::test_support::git(fx.repo_path(), &["add", "."]);
    let commit = crate::test_support::git(fx.repo_path(), &["commit", "-qm", "project"]);
    assert!(commit.status.success());
    fx
}

/// Collects every stage object satisfying `matches` anywhere in a definition.
fn collect_stages<'a>(
    json: &'a serde_json::Value,
    matches: &dyn Fn(&serde_json::Value) -> bool,
    found: &mut Vec<&'a serde_json::Value>,
) {
    match json {
        serde_json::Value::Object(map) => {
            if matches(json) {
                found.push(json);
            }
            map.values().for_each(|v| collect_stages(v, matches, found));
        }
        serde_json::Value::Array(items) => {
            items.iter().for_each(|v| collect_stages(v, matches, found))
        }
        _ => {}
    }
}

/// The baseline artifact URI declared under `interpolation.<side>.baseline`.
fn baseline_key(stage: &serde_json::Value, side: &str) -> String {
    let declared = stage["interpolation"][side]["baseline"].as_str().unwrap();
    declared
        .strip_prefix("content(\"")
        .and_then(|rest| rest.strip_suffix("\")"))
        .unwrap_or(declared)
        .to_owned()
}

#[test]
fn callers_resolve_baseline_producer_and_consumer_to_one_key() {
    let fx = implement_project(IMPLEMENT_DEFINITION);
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.gremlins");
    let overlay = fx.repo_path().join(".gremlins");
    // (definition, namespaces of its implement-and-qa invocations)
    let callers: [(&str, &[&str]); 4] = [
        ("local", &[""]),
        ("gh", &[""]),
        ("drag-optimizer", &["drag/"]),
        ("undrag", &["", "drag/"]),
    ];
    for (name, namespaces) in &callers {
        let path = overlay.join(format!("{name}.json5"));
        fs::copy(source.join(format!("{name}.json5")), &path).unwrap();
        let def =
            crate::definition::StaticDefinition::from_json5_file(&path, Some("cmd/true"), None)
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        let json = def.to_expanded_json();
        let (mut captures, mut implements) = (Vec::new(), Vec::new());
        // Stage names are de-duplicated on expansion, so find the consumer by
        // its `done_check` rather than its name.
        collect_stages(
            &json,
            &|stage| stage["name"] == "capture-implement-baseline",
            &mut captures,
        );
        collect_stages(
            &json,
            &|stage| {
                stage["options"]["done_check"]
                    .as_str()
                    .is_some_and(|check| check.contains("tree_snapshot check"))
            },
            &mut implements,
        );
        assert_eq!(captures.len(), namespaces.len(), "{name}");
        assert_eq!(implements.len(), namespaces.len(), "{name}: {json}");

        let mut seen = Vec::new();
        let consumed_keys: Vec<String> = implements
            .iter()
            .map(|s| baseline_key(s, "inputs"))
            .collect();
        for capture in &captures {
            let produced = baseline_key(capture, "outputs");
            let consumed = consumed_keys
                .iter()
                .find(|key| **key == produced)
                .unwrap_or_else(|| panic!("{name}: no consumer for {produced}"));
            assert_eq!(&produced, consumed);
            assert!(produced.contains("{loop_iter}"), "{name}: {produced}");
            seen.push(produced);
        }
        let mut expected: Vec<String> = namespaces
            .iter()
            .map(|ns| format!("artifact://{ns}{{loop_iter}}/implement-baseline"))
            .collect();
        let (mut seen_sorted, mut distinct) = (seen.clone(), seen.clone());
        seen_sorted.sort();
        expected.sort();
        assert_eq!(seen_sorted, expected, "{name}");
        distinct.sort();
        distinct.dedup();
        assert_eq!(distinct.len(), seen.len(), "{name}: keys must be distinct");
    }
}
