//! Tests for the supervisor module.

mod markdown_launch;
mod resume_context;
mod resume_dispatch;
mod resume_history;
mod resume_model;
mod resume_runtime_default;
mod run_log_level;

use super::chat::{add_usage_stats, usage_stats_from_state};
use super::{
    create_chat_gremlin, handle_artifact, handle_chat_model, handle_compact, handle_launch,
    handle_model, parallel_runtime_keys, resolve_chat_env, resolve_filepath_source_values,
};
use crate::clients::client::{Client, ModelURI};
use crate::events::UsageStats;
use crate::schemas::bootstrap::{InputSource, InputSources};
use crate::test_support::Sandbox;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

use super::session_task::SessionTaskHandle;

fn model(spec: &str) -> ModelURI {
    ModelURI::parse(spec).unwrap()
}

type TestRegistry = Arc<super::run_registry::RunRegistry>;

/// Spawn a run registry backed by a throwaway state root. Call sites bind the
/// result to `actor_tx` out of history; it is the shared registry the old
/// actor used to own.
async fn spawn_test_actor() -> (TestRegistry, tokio::sync::watch::Sender<bool>) {
    let (shutdown_tx, _shutdown_rx) = watch::channel(false);
    let registry = Arc::new(super::run_registry::RunRegistry::new(shutdown_tx.clone()));
    (registry, shutdown_tx)
}

/// Spawn a session task backed by the given state root.
fn spawn_session_for(
    registry: TestRegistry,
    state_root: &std::path::Path,
    session_id: &str,
) -> SessionTaskHandle {
    super::session_task::spawn_session_task(
        state_root.to_path_buf(),
        session_id.to_string(),
        registry,
        None,
    )
}

/// Create a session task and return its id and mailbox handle.
async fn create_session(registry: &TestRegistry) -> (String, SessionTaskHandle) {
    let session_id = format!("sess-{}", crate::executor::state::token_hex(8));
    let state_root = std::env::temp_dir().join(format!("gremlins-session-{session_id}"));
    let task = spawn_session_for(Arc::clone(registry), &state_root, &session_id);
    (session_id, task)
}

/// Tear a session down and wait for the drain to finish.
async fn teardown_session(session_task: &SessionTaskHandle) {
    session_task.teardown(true).await;
}

/// After a soft interrupt, `current_turn` stays installed with `done ==
/// true` and `interrupted == true`.  If a stop path then removes the
/// parked gremlin without clearing `current_turn`, the next chat must
/// not loop forever in [`reusable_chat_gremlin_id`] waiting on a
/// turn that already completed.
#[tokio::test]
async fn reusable_chat_gremlin_id_returns_none_when_done_turn_has_no_gremlin() {
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let (_session_id, session_task) = create_session(&actor_tx).await;

    let (_tx, rx) = watch::channel(true); // already completed
    let turn = super::CurrentTurn {
        id: "grem-1".to_string(),
        turn: Some("1".to_string()),
        cancel: super::CancelToken::new(),
        done: rx,
        hard: Arc::new(AtomicBool::new(false)),
    };
    session_task.set_current_turn(turn).await;
    // gremlin was stopped externally — chat_gremlins is empty

    let result = tokio::time::timeout(
        Duration::from_secs(2),
        super::reusable_chat_gremlin_id(&session_task),
    )
    .await;

    match result {
        Ok(None) => {} // expected: no gremlin, no infinite loop
        Ok(Some(id)) => panic!("expected None, got Some({id:?})"),
        Err(_elapsed) => panic!(
            "reusable_chat_gremlin_id hung waiting on a completed turn with no parked gremlin"
        ),
    }
}

#[test]
fn parallel_runtime_keys_classifies_markers_relative_to_target() {
    let stages = vec![
        crate::builders::exec::ExecBuilder::new("first")
            .cmds(vec!["true".to_string()])
            .build()
            .unwrap(),
        crate::builders::composite::ParallelBuilder::new("group")
            .stage(
                crate::builders::exec::ExecBuilder::new("child-a")
                    .cmds(vec!["true".to_string()])
                    .build()
                    .unwrap(),
            )
            .stage(
                crate::builders::exec::ExecBuilder::new("child-b")
                    .cmds(vec!["true".to_string()])
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap(),
        crate::builders::exec::ExecBuilder::new("last")
            .cmds(vec!["true".to_string()])
            .build()
            .unwrap(),
    ];

    // Resuming at the group re-runs it: its completion markers (with the
    // loop-iteration scope prefix) and child-prefixed bindings are dropped.
    let at_group = parallel_runtime_keys(&stages, "group");
    assert!(at_group.is_rerun("artifact://1/group/done/child-a"));
    assert!(at_group.is_rerun("artifact://1/group/done/child-b"));
    assert!(at_group.is_rerun("artifact://child-a/report.md"));
    assert!(!at_group.is_rerun("artifact://project/README.md"));

    // Resuming at a later stage keeps the already-complete group's keys.
    let at_last = parallel_runtime_keys(&stages, "last");
    assert!(!at_last.is_rerun("artifact://1/group/done/child-a"));
    assert!(!at_last.is_rerun("artifact://child-a/report.md"));
    assert!(!at_last.is_rerun("artifact://project/README.md"));
}

#[test]
fn add_usage_stats_sums_baseline_and_prompt_totals() {
    let baseline = UsageStats {
        prompt_tokens: Some(10),
        completion_tokens: Some(20),
        cached_input_tokens: Some(30),
        cache_creation_input_tokens: Some(40),
        reasoning_tokens: Some(50),
        turns: 2,
    };
    let delta = UsageStats {
        prompt_tokens: Some(5),
        completion_tokens: Some(6),
        cached_input_tokens: Some(7),
        cache_creation_input_tokens: Some(8),
        reasoning_tokens: Some(9),
        turns: 1,
    };

    let total = add_usage_stats(&baseline, &delta);

    assert_eq!(total.prompt_tokens, Some(15));
    assert_eq!(total.completion_tokens, Some(26));
    assert_eq!(total.cached_input_tokens, Some(37));
    assert_eq!(total.cache_creation_input_tokens, Some(48));
    assert_eq!(total.reasoning_tokens, Some(59));
    assert_eq!(total.turns, 3);
}

#[test]
fn add_usage_stats_propagates_mixed_absence_and_presence() {
    let baseline = UsageStats {
        prompt_tokens: Some(10),
        completion_tokens: None,
        cached_input_tokens: Some(0),
        cache_creation_input_tokens: None,
        reasoning_tokens: Some(50),
        turns: 1,
    };
    let delta = UsageStats {
        prompt_tokens: None,
        completion_tokens: Some(6),
        cached_input_tokens: None,
        cache_creation_input_tokens: Some(8),
        reasoning_tokens: Some(0),
        turns: 1,
    };

    let total = add_usage_stats(&baseline, &delta);

    assert_eq!(total.prompt_tokens, Some(10));
    assert_eq!(total.completion_tokens, Some(6));
    assert_eq!(total.cached_input_tokens, Some(0));
    assert_eq!(total.cache_creation_input_tokens, Some(8));
    assert_eq!(total.reasoning_tokens, Some(50));
    assert_eq!(total.turns, 2);
}

#[test]
fn add_usage_stats_none_plus_none_stays_none() {
    let baseline = UsageStats {
        prompt_tokens: None,
        completion_tokens: None,
        cached_input_tokens: None,
        cache_creation_input_tokens: None,
        reasoning_tokens: None,
        turns: 1,
    };
    let delta = UsageStats {
        prompt_tokens: None,
        completion_tokens: None,
        cached_input_tokens: None,
        cache_creation_input_tokens: None,
        reasoning_tokens: None,
        turns: 2,
    };

    let total = add_usage_stats(&baseline, &delta);

    assert_eq!(total.prompt_tokens, None);
    assert_eq!(total.completion_tokens, None);
    assert_eq!(total.cached_input_tokens, None);
    assert_eq!(total.cache_creation_input_tokens, None);
    assert_eq!(total.reasoning_tokens, None);
    assert_eq!(total.turns, 3);
}

#[test]
fn usage_stats_from_state_reads_persisted_usage_and_defaults_missing_state() {
    let state = serde_json::json!({
        "prompt_tokens": 11,
        "completion_tokens": 12,
        "cached_input_tokens": 13,
        "cache_creation_input_tokens": 14,
        "reasoning_tokens": 15,
        "turns": 3
    });

    let stats = usage_stats_from_state(Some(&state));

    assert_eq!(stats.prompt_tokens, Some(11));
    assert_eq!(stats.completion_tokens, Some(12));
    assert_eq!(stats.cached_input_tokens, Some(13));
    assert_eq!(stats.cache_creation_input_tokens, Some(14));
    assert_eq!(stats.reasoning_tokens, Some(15));
    assert_eq!(stats.turns, 3);

    let stats = usage_stats_from_state(None);

    assert_eq!(stats.prompt_tokens, None);
    assert_eq!(stats.completion_tokens, None);
    assert_eq!(stats.cached_input_tokens, None);
    assert_eq!(stats.cache_creation_input_tokens, None);
    assert_eq!(stats.reasoning_tokens, None);
    assert_eq!(stats.turns, 0);
}

#[test]
fn resolve_chat_env_prefers_request_env() {
    let request = serde_json::json!({
        "env": {"GREMLINS_CHAT_ENV": "from-tui", "ignored": 42}
    });
    let base = HashMap::from([("PATH".to_string(), "/usr/bin".to_string())]);

    let resolved = resolve_chat_env(&request, &base);

    assert_eq!(
        resolved.get("GREMLINS_CHAT_ENV").map(String::as_str),
        Some("from-tui")
    );
    assert!(!resolved.contains_key("ignored"));
    assert!(!resolved.contains_key("PATH"));
}

#[test]
fn resolve_chat_env_falls_back_to_base_snapshot() {
    let request = serde_json::json!({});
    let base = HashMap::from([("PATH".to_string(), "/usr/bin".to_string())]);

    let resolved = resolve_chat_env(&request, &base);

    assert_eq!(resolved, base);
}

#[test]
fn resolve_filepath_source_values_resolves_relative_against_project_root() {
    let tmp = tempfile::TempDir::new().unwrap();
    let project_root = tmp.path().join("project");
    std::fs::create_dir_all(&project_root).unwrap();
    std::fs::write(project_root.join("plan.md"), "plan").unwrap();

    let source = InputSources::new(HashMap::from([
        (
            "plan".to_string(),
            InputSource::new("plan".to_string(), vec!["filepath".to_string()], true, None).unwrap(),
        ),
        (
            "message".to_string(),
            InputSource::new(
                "message".to_string(),
                vec!["string".to_string()],
                true,
                None,
            )
            .unwrap(),
        ),
    ]));
    let inputs = HashMap::from([
        ("plan".to_string(), "plan.md".to_string()),
        ("message".to_string(), "keep me".to_string()),
    ]);

    let resolved = resolve_filepath_source_values(&source, &inputs, &project_root);

    assert_eq!(
        resolved.get("plan").map(String::as_str),
        Some(project_root.join("plan.md").to_string_lossy().as_ref())
    );
    assert_eq!(resolved.get("message").map(String::as_str), Some("keep me"));
}

#[test]
fn resolve_filepath_source_values_passes_absolute_values_through() {
    let tmp = tempfile::TempDir::new().unwrap();
    let project_root = tmp.path().join("project");
    std::fs::create_dir_all(&project_root).unwrap();
    let absolute = tmp.path().join("plan.md");
    std::fs::write(&absolute, "absolute plan").unwrap();

    let source = InputSources::new(HashMap::from([(
        "plan".to_string(),
        InputSource::new("plan".to_string(), vec!["filepath".to_string()], true, None).unwrap(),
    )]));

    let with_absolute =
        HashMap::from([("plan".to_string(), absolute.to_string_lossy().into_owned())]);
    let resolved = resolve_filepath_source_values(&source, &with_absolute, &project_root);
    assert_eq!(
        resolved.get("plan").map(String::as_str),
        Some(absolute.to_string_lossy().as_ref())
    );
}

#[test]
fn resolve_filepath_source_values_preserves_mixed_inline_text() {
    let tmp = tempfile::TempDir::new().unwrap();
    let project_root = tmp.path().join("project");
    std::fs::create_dir_all(&project_root).unwrap();

    let source = InputSources::new(HashMap::from([(
        "plan".to_string(),
        InputSource::new(
            "plan".to_string(),
            vec!["filepath".to_string(), "string".to_string()],
            true,
            None,
        )
        .unwrap(),
    )]));

    let inputs = HashMap::from([("plan".to_string(), "write more tests".to_string())]);
    let resolved = resolve_filepath_source_values(&source, &inputs, &project_root);

    assert_eq!(
        resolved.get("plan").map(String::as_str),
        Some("write more tests"),
        "mixed-type values that are not existing files must stay verbatim"
    );
}

#[test]
fn resolve_filepath_source_values_preserves_missing_relative() {
    let tmp = tempfile::TempDir::new().unwrap();
    let project_root = tmp.path().join("project");
    std::fs::create_dir_all(&project_root).unwrap();

    let source = InputSources::new(HashMap::from([(
        "plan".to_string(),
        InputSource::new("plan".to_string(), vec!["filepath".to_string()], true, None).unwrap(),
    )]));

    let with_missing = HashMap::from([("plan".to_string(), "missing.md".to_string())]);
    let resolved = resolve_filepath_source_values(&source, &with_missing, &project_root);

    // The original value is preserved for the diagnostic...
    assert_eq!(resolved.get("plan").map(String::as_str), Some("missing.md"));
    // ...but validation checks existence only under `project_root`, so a
    // same-named file in the daemon cwd can never satisfy it.
    let error =
        crate::schemas::bootstrap::validate_source_values_under(&source, &resolved, &project_root)
            .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("expected an existing file, got \"missing.md\""),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn handle_launch_resolves_relative_filepath_against_project_root() {
    let sandbox = Sandbox::with_config(Some(r#"{"default-model": "cmd/echo"}"#));
    let project_root = sandbox.path().join("project");
    std::fs::create_dir_all(&project_root).unwrap();
    std::fs::write(project_root.join("plan.md"), "plan").unwrap();

    let definition_path = project_root.join(".gremlins").join("demo.json");
    std::fs::create_dir_all(definition_path.parent().unwrap()).unwrap();
    std::fs::write(
        &definition_path,
        r#"{
  "default_model": "cmd/echo",
  "bootstrap": {
    "source": {
      "plan": { "type": "filepath", "optional": true }
    }
  },
  "stages": []
}
"#,
    )
    .unwrap();

    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let request = |plan: &str| {
        serde_json::json!({
            "op": "launch",
            "definition": definition_path.to_string_lossy(),
            "args": ["--plan", plan],
            "project_root": project_root.to_string_lossy(),
        })
    };

    // A relative `filepath` value that exists under `project_root` (but not
    // the daemon cwd) must validate and launch successfully.
    let resp = handle_launch(&request("plan.md"), &actor_tx).await;
    assert_eq!(
        resp.get("type").and_then(Value::as_str),
        Some("ok"),
        "relative filepath under project_root must launch: {resp}"
    );
    let id = resp["id"].as_str().unwrap().to_string();
    let _ = actor_tx.stop_run(&id).await;
    super::lifecycle::reap_client_for(&id);

    // A relative `filepath` value that exists nowhere under `project_root`
    // must fail validation with the existing error; the daemon cwd is not
    // allowed to satisfy it.
    let resp = handle_launch(&request("missing.md"), &actor_tx).await;
    assert_eq!(resp.get("type").and_then(Value::as_str), Some("error"));
    let message = resp
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default();
    assert!(
        message.contains("expected an existing file, got \"missing.md\""),
        "missing file diagnostic must preserve the caller's value: {message}"
    );
}

#[tokio::test]
async fn handle_artifact_returns_error_for_missing_id() {
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let resp = handle_artifact(&serde_json::json!({"op": "artifact"}), &actor_tx).await;
    assert_eq!(resp.get("type").and_then(Value::as_str), Some("error"));
    assert!(resp
        .get("message")
        .and_then(Value::as_str)
        .is_some_and(|e| e.contains("missing 'id' field")));
}

#[tokio::test]
async fn handle_artifact_returns_error_for_invalid_id() {
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let resp = handle_artifact(
        &serde_json::json!({"op": "artifact", "id": "../etc"}),
        &actor_tx,
    )
    .await;
    assert_eq!(resp.get("type").and_then(Value::as_str), Some("error"));
    assert!(resp
        .get("message")
        .and_then(Value::as_str)
        .is_some_and(|e| e.contains("invalid gremlin id")));
}

#[tokio::test]
async fn model_op_show_set_clear_round_trip() {
    let _sandbox = Sandbox::with_config(Some(
        r#"default-model: "cmd/default"
tui-model: "cmd/tui"
model-profiles:
  fast:
    model: cmd/echo
    task-models:
      Implement: profile/worker
  worker:
    model: cmd/worker
  broken:
    model: cmd/echo
    task-models:
      Scout: profile/missing
default-task-models:
  Implement: cmd/global
  Scout: cmd/scout
"#,
    ));

    let show = handle_model(&serde_json::json!({"op": "model"})).await;
    assert_eq!(show.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(show["model"], "cmd/tui");
    assert_eq!(show["source"], "tui-model");

    assert_eq!(show["profile"], Value::Null);
    assert_eq!(
        show["task_models"],
        serde_json::json!({
            "Implement": "cmd/global", "Scout": "cmd/scout"
        })
    );

    let set = handle_model(&serde_json::json!({"op": "model", "model": "  profile/fast  "})).await;
    assert_eq!(set.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(set["model"], "cmd/echo");
    assert_eq!(set["source"], "tui.json");
    assert_eq!(set["profile"], "fast");
    assert_eq!(
        set["task_models"],
        serde_json::json!({
            "Implement": "cmd/worker", "Scout": "cmd/scout"
        })
    );
    let override_path = crate::config::resolve_user_config_root(None).join("tui.json");
    let saved = std::fs::read(&override_path).unwrap();
    let persisted: Value = serde_json::from_slice(&saved).unwrap();
    assert_eq!(persisted["model"], "profile/fast");

    let show_after_set = handle_model(&serde_json::json!({"op": "model"})).await;
    assert_eq!(show_after_set["model"], "cmd/echo");
    assert_eq!(show_after_set, set);
    assert_eq!(std::fs::read(&override_path).unwrap(), saved);

    let missing = handle_model(&serde_json::json!({
        "op": "model", "model": "profile/missing"
    }))
    .await;
    assert_eq!(missing["type"], "error");
    assert_eq!(std::fs::read(&override_path).unwrap(), saved);
    assert_eq!(handle_model(&serde_json::json!({"op": "model"})).await, set);

    let broken = handle_model(&serde_json::json!({
        "op": "model", "model": "profile/broken"
    }))
    .await;
    assert_eq!(broken["type"], "error");
    assert!(broken["message"].as_str().unwrap().contains("missing"));
    assert_eq!(std::fs::read(&override_path).unwrap(), saved);
    assert_eq!(handle_model(&serde_json::json!({"op": "model"})).await, set);

    let clear = handle_model(&serde_json::json!({"op": "model", "clear": true})).await;
    assert_eq!(clear.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(clear["model"], "cmd/tui");
    assert_eq!(clear["source"], "tui-model");
    assert_eq!(clear["profile"], Value::Null);
    assert_eq!(clear["task_models"], show["task_models"]);

    let override_path = crate::config::resolve_user_config_root(None).join("tui.json");
    assert!(!override_path.exists());
}

#[tokio::test]
async fn model_op_reports_profile_from_winning_settings_layer() {
    for (settings, source) in [
        ("default-model: profile/fast\n", "default-model"),
        (
            "default-model: cmd/default\ntui-model: profile/fast\n",
            "tui-model",
        ),
    ] {
        let settings = format!("{settings}model-profiles:\n  fast:\n    model: cmd/echo\n");
        let _sandbox = Sandbox::with_config(Some(&settings));
        let response = handle_model(&serde_json::json!({"op": "model"})).await;
        assert_eq!(response["type"], "ok");
        assert_eq!(response["model"], "cmd/echo");
        assert_eq!(response["source"], source);
        assert_eq!(response["profile"], "fast");
        assert_eq!(response.get("task_models"), Some(&Value::Null));
    }
}

#[tokio::test]
async fn model_op_unconfigured_reports_null_fields() {
    let _sandbox = Sandbox::with_config(Some(""));
    let response = handle_model(&serde_json::json!({"op": "model"})).await;
    assert_eq!(response["type"], "ok");
    for field in ["model", "source", "profile", "task_models"] {
        assert_eq!(response.get(field), Some(&Value::Null), "{field}");
    }
}

#[tokio::test]
async fn model_op_invalid_spec_does_not_create_override() {
    let _sandbox = Sandbox::with_config(Some(r#"default-model: "cmd/default""#));
    let override_path = crate::config::resolve_user_config_root(None).join("tui.json");

    let resp = handle_model(&serde_json::json!({"op": "model", "model": "not-a-model"})).await;
    assert_eq!(resp.get("type").and_then(Value::as_str), Some("error"));
    assert!(!override_path.exists());
}

#[tokio::test]
async fn model_op_unknown_provider_does_not_create_override() {
    let _sandbox = Sandbox::with_config(Some(r#"default-model: "cmd/default""#));
    let override_path = crate::config::resolve_user_config_root(None).join("tui.json");

    let resp = handle_model(&serde_json::json!({"op": "model", "model": "fake/m"})).await;
    assert_eq!(resp.get("type").and_then(Value::as_str), Some("error"));
    assert!(!override_path.exists());
}

#[tokio::test]
async fn model_op_unknown_profile_does_not_create_override() {
    let _sandbox = Sandbox::with_config(Some(r#"default-model: "cmd/default""#));
    let override_path = crate::config::resolve_user_config_root(None).join("tui.json");

    let resp = handle_model(&serde_json::json!({"op": "model", "model": "profile/nope"})).await;
    assert_eq!(resp.get("type").and_then(Value::as_str), Some("error"));
    assert!(!override_path.exists());
}

#[test]
fn model_parser_reserves_profile_provider() {
    for spec in ["profile/foo", "model://profile/foo"] {
        let err = Client::parse(spec).unwrap_err();
        assert!(
            err.contains("reserved profile-reference prefix"),
            "{spec:?} -> {err:?}"
        );
    }

    let err = Client::parse("profile:foo").unwrap_err();
    assert!(err.contains("expected 'provider/model'"), "{err:?}");
}

#[tokio::test]
async fn handle_artifact_returns_unknown_gremlin_for_missing_state() {
    let _sandbox = Sandbox::new();
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let resp = handle_artifact(
        &serde_json::json!({"op": "artifact", "id": "gr-missing", "list": true}),
        &actor_tx,
    )
    .await;
    assert_eq!(resp.get("type").and_then(Value::as_str), Some("error"));
    assert!(resp
        .get("message")
        .and_then(Value::as_str)
        .is_some_and(|e| e.contains("unknown gremlin")));
}

#[tokio::test]
async fn handle_artifact_lists_keys_and_reads_content_from_persisted_state() {
    let _sandbox = Sandbox::new();
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let mut initial = serde_json::Map::new();
    initial.insert("id".into(), Value::String("gr-1".into()));
    let store =
        crate::executor::state::FileSystemStateStore::create("gr-1", &initial, false).unwrap();
    store
        .write_into_registry(
            &crate::artifacts::uri::Uri::parse("artifact://out").unwrap(),
            "hello from artifact",
        )
        .await
        .unwrap();

    let list_resp = handle_artifact(
        &serde_json::json!({"op": "artifact", "id": "gr-1", "list": true}),
        &actor_tx,
    )
    .await;
    assert_eq!(list_resp.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(
        list_resp
            .get("keys")
            .and_then(Value::as_array)
            .map(|keys| { keys.iter().filter_map(Value::as_str).collect::<Vec<_>>() }),
        Some(vec!["artifact://out"])
    );

    let content_resp = handle_artifact(
        &serde_json::json!({"op": "artifact", "id": "gr-1", "artifact": "artifact://out"}),
        &actor_tx,
    )
    .await;
    assert_eq!(content_resp.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(
        content_resp.get("content").and_then(Value::as_str),
        Some("hello from artifact")
    );
}

#[tokio::test]
async fn handle_artifact_reads_live_run_map_store() {
    let _sandbox = Sandbox::new();
    let (actor_tx, _shutdown) = spawn_test_actor().await;

    // Ephemeral store — its state lives in a TempDir, unreachable via
    // config::state_root(), so this exercises the run-map branch that makes
    // the op work for live/ephemeral chat gremlins.
    let tmp = tempfile::TempDir::new().unwrap();
    let project_root = tmp.path().join("proj");
    std::fs::create_dir_all(&project_root).unwrap();

    let gremlin = create_chat_gremlin(
        "chat-test",
        &model("cmd/echo"),
        "helpful",
        &project_root,
        &HashMap::new(),
    )
    .unwrap();
    let id = gremlin.id.to_string();
    let store = gremlin.state.store_handle();
    store
        .write_into_registry(
            &crate::artifacts::uri::Uri::parse("artifact://live").unwrap(),
            "live artifact",
        )
        .await
        .unwrap();

    // Register the gremlin so the actor installs a live run-map entry, then
    // park it in the session (the actor hands it back for that purpose).
    let (_session_id, session_task) = create_session(&actor_tx).await;
    let gremlin = actor_tx
        .register_chat_gremlin(id.clone(), gremlin, super::CancelToken::new())
        .await;
    session_task.add_chat_id(&id).await;
    session_task.reinsert_gremlin(&id, gremlin).await;

    let list_resp = handle_artifact(
        &serde_json::json!({"op": "artifact", "id": id, "list": true}),
        &actor_tx,
    )
    .await;
    assert_eq!(list_resp.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(
        list_resp
            .get("keys")
            .and_then(Value::as_array)
            .map(|keys| { keys.iter().filter_map(Value::as_str).collect::<Vec<_>>() }),
        Some(vec!["artifact://live"])
    );
    let content_resp = handle_artifact(
        &serde_json::json!({"op": "artifact", "id": id, "artifact": "artifact://live"}),
        &actor_tx,
    )
    .await;
    assert_eq!(content_resp.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(
        content_resp.get("content").and_then(Value::as_str),
        Some("live artifact")
    );

    // Clean up the run-map entry and session so they do not leak.
    let _ = actor_tx.stop_run(&id).await;
    teardown_session(&session_task).await;
}

#[tokio::test]
async fn handle_artifact_returns_error_for_unbound_artifact() {
    let _sandbox = Sandbox::new();
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let mut initial = serde_json::Map::new();
    initial.insert("id".into(), Value::String("gr-2".into()));
    let _store =
        crate::executor::state::FileSystemStateStore::create("gr-2", &initial, false).unwrap();

    let resp = handle_artifact(
        &serde_json::json!({"op": "artifact", "id": "gr-2", "artifact": "artifact://missing"}),
        &actor_tx,
    )
    .await;
    assert_eq!(resp.get("type").and_then(Value::as_str), Some("error"));
    assert!(resp
        .get("message")
        .and_then(Value::as_str)
        .is_some_and(|e| e.contains("artifact not bound")));
}

#[tokio::test]
async fn chat_model_reports_null_when_no_gremlin_exists() {
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let (_session_id, session_task) = create_session(&actor_tx).await;

    let resp = handle_chat_model(&serde_json::json!({}), &session_task).await;

    assert_eq!(resp["type"], "ok");
    assert!(resp["model"].is_null());
}

#[tokio::test]
async fn stop_session_chat_gremlin_removes_ownership_and_cancels_turn() {
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let (session_id, session_task) = create_session(&actor_tx).await;

    let cancel = super::CancelToken::new();
    let (done_tx, done_rx) = watch::channel(false);
    let _done_tx = Arc::new(done_tx);
    let turn = super::CurrentTurn {
        id: "chat-stop".to_string(),
        turn: Some("1".to_string()),
        cancel: cancel.clone(),
        done: done_rx,
        hard: Arc::new(AtomicBool::new(false)),
    };
    session_task.set_current_turn(turn).await;
    session_task.add_chat_id("chat-stop").await;

    let sessions: super::SessionRegistry = Arc::new(Mutex::new(HashMap::from([(
        session_id,
        session_task.clone(),
    )])));
    super::stop_session_chat_gremlin("chat-stop", &actor_tx, &sessions).await;

    assert!(cancel.is_cancelled());
    let ids = session_task.get_chat_ids().await;
    assert!(!ids.iter().any(|id| id == "chat-stop"));
}

/// The handle's `finished` flag is authoritative for task liveness: the sender
/// clone held by the session keeps `is_closed()` false in the steady state, but
/// when the task exits it first sets `finished` and *then* drops the receiver.
/// This test verifies the flag is independent of the channel state.
#[tokio::test]
async fn chat_handle_finished_flag_tracks_task_exit_independently_of_sender() {
    let (prompt_tx, prompt_rx) = mpsc::channel::<super::chat::PromptMsg>(1);
    let finished = Arc::new(AtomicBool::new(false));
    let handle = super::chat::ChatGremlinHandle {
        id: "chat-finished".to_string(),
        prompt_tx,
        cancel: super::CancelToken::new(),
        finished: finished.clone(),
    };

    // In the steady state the sender clone on the handle is open.
    assert!(!handle.prompt_tx.is_closed());
    assert!(!handle.is_finished());

    // The task sets finished before dropping its receiver.
    finished.store(true, Ordering::Relaxed);
    assert!(handle.is_finished());
    // The sender may still appear open because the receiver hasn't been
    // dropped yet — finished is the authoritative signal.
    assert!(!handle.prompt_tx.is_closed());

    drop(prompt_rx);
    // Now the sender sees closure too, but callers should still consult
    // finished, not is_closed().
    assert!(handle.prompt_tx.is_closed());
    assert!(handle.is_finished());
}

/// The chat gremlin must anchor against the caller-supplied project root:
/// it is recorded in `state.json` and `gremlin.cwd()` resolves to it even
/// though the gremlin has no worktree.
#[test]
fn create_chat_gremlin_seeds_project_root() {
    let _sandbox = Sandbox::new();
    let tmp = tempfile::TempDir::new().unwrap();
    let project_root = tmp.path().join("operator-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let state_root = tmp.path().join("state");
    std::fs::create_dir_all(&state_root).unwrap();

    let gremlin = create_chat_gremlin(
        "chat-pr",
        &model("cmd/echo"),
        "you are helpful",
        &project_root,
        &HashMap::new(),
    )
    .unwrap();

    assert_eq!(
        gremlin.state.read_str("project_root"),
        project_root.to_string_lossy().into_owned(),
        "state.json must record the operator's project root"
    );
    assert_eq!(
        gremlin.cwd(),
        project_root,
        "gremlin.cwd() must resolve to the project root"
    );
    assert!(
        gremlin.workdir.is_none(),
        "chat gremlins must not have a worktree"
    );
}

/// The chat gremlin's `env` must be seeded from the resolved environment
/// map (the TUI's environment, or the daemon's base env when absent).
#[test]
fn create_chat_gremlin_seeds_environment() {
    let _sandbox = Sandbox::new();
    let tmp = tempfile::TempDir::new().unwrap();
    let project_root = tmp.path().join("operator-project");
    std::fs::create_dir_all(&project_root).unwrap();
    let state_root = tmp.path().join("state");
    std::fs::create_dir_all(&state_root).unwrap();

    let env = HashMap::from([
        ("PATH".to_string(), "/custom/bin".to_string()),
        ("HOME".to_string(), "/home/operator".to_string()),
    ]);

    let gremlin = create_chat_gremlin(
        "chat-env",
        &model("cmd/echo"),
        "you are helpful",
        &project_root,
        &env,
    )
    .unwrap();

    assert_eq!(
        gremlin.env, env,
        "gremlin.env must be seeded from the resolved environment map"
    );
}

#[tokio::test]
async fn create_chat_gremlin_persists_state_log_and_artifacts_after_drop() {
    use crate::executor::gremlin::Gremlin;

    let sandbox = Sandbox::new();
    let gremlin = create_chat_gremlin(
        "chat-persist",
        &model("cmd/echo"),
        "helpful",
        sandbox.path(),
        &HashMap::new(),
    )
    .unwrap();
    let dir = gremlin.state.state_dir();
    assert_eq!(
        dir,
        crate::executor::state::attempt_dir_path("chat-persist", 1)
    );
    {
        let mut log = gremlin
            .state
            .store_ref()
            .append_stream("log")
            .await
            .unwrap();
        log.write(b"persisted log\n").await.unwrap();
        log.close().await.unwrap();
    }
    std::fs::write(dir.join("artifacts/turn.json"), b"conversation").unwrap();
    drop(gremlin);

    let reopened = Gremlin::from("chat-persist").unwrap();
    assert_eq!(reopened.state.read_str("kind"), "chat");
    assert_eq!(std::fs::read(dir.join("log")).unwrap(), b"persisted log\n");
    assert_eq!(
        std::fs::read(dir.join("artifacts/turn.json")).unwrap(),
        b"conversation"
    );
}

#[tokio::test]
async fn reserve_chat_id_skips_disk_state_after_registry_restart() {
    let _sandbox = Sandbox::new();
    let (registry, _) = spawn_test_actor().await;
    let first = registry.reserve_chat_id().await.unwrap();
    assert_eq!(first, "chat-0001");
    let initial = serde_json::json!({"id": first, "kind": "chat"})
        .as_object()
        .unwrap()
        .clone();
    let state = crate::executor::state::StateData::new(&first, &initial, false).unwrap();
    let bytes = std::fs::read(state.state_dir().join("state.json")).unwrap();
    drop(registry);
    let (registry, _) = spawn_test_actor().await;
    assert_eq!(registry.reserve_chat_id().await.unwrap(), "chat-0002");
    assert_eq!(
        std::fs::read(state.state_dir().join("state.json")).unwrap(),
        bytes
    );
    // An incomplete first attempt must not be overwritten either.
    std::fs::create_dir_all(crate::executor::state::attempt_dir_path("chat-0003", 1)).unwrap();
    assert_eq!(registry.reserve_chat_id().await.unwrap(), "chat-0004");
    let later = crate::executor::state::attempt_dir_path("chat-0005", 2);
    std::fs::create_dir_all(&later).unwrap();
    std::fs::write(later.join("state.json"), br#"{"id":"chat-0005"}"#).unwrap();
    assert_eq!(registry.reserve_chat_id().await.unwrap(), "chat-0006");
    let empty = crate::executor::state::attempt_dir_path("chat-0007", 7);
    std::fs::create_dir_all(&empty).unwrap();
    assert_eq!(registry.reserve_chat_id().await.unwrap(), "chat-0008");
    assert_eq!(std::fs::read_dir(&empty).unwrap().count(), 0);
}

// ── handle_compact ──────────────────────────────────────────

#[tokio::test]
async fn handle_compact_empty_session_errors() {
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let (_session_id, session_task) = create_session(&actor_tx).await;
    let resp = handle_compact(&serde_json::Value::Null, &session_task).await;
    assert_eq!(resp["type"], "error");
    assert!(resp["message"]
        .as_str()
        .unwrap()
        .contains("no active chat session"));
}

#[tokio::test]
async fn handle_compact_parked_gremlin_no_history_returns_nothing_to_compact() {
    let _sandbox = Sandbox::new();
    let tmp = tempfile::TempDir::new().unwrap();
    let project_root = tmp.path().join("proj");
    std::fs::create_dir_all(&project_root).unwrap();

    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let (_session_id, session_task) = create_session(&actor_tx).await;

    let gremlin = create_chat_gremlin(
        "chat-cmp",
        &model("cmd/echo"),
        "helpful",
        &project_root,
        &HashMap::new(),
    )
    .unwrap();
    let id = gremlin.id.to_string();
    let gremlin = actor_tx
        .register_chat_gremlin(id.clone(), gremlin, super::CancelToken::new())
        .await;
    session_task.add_chat_id(&id).await;
    session_task.reinsert_gremlin(&id, gremlin).await;

    let resp = handle_compact(&serde_json::Value::Null, &session_task).await;
    // Fresh chat gremlin has no conversation history, so there is nothing
    // to compact.
    assert_eq!(resp["type"], "ok");
    assert_eq!(resp["compacted"], false);
    assert_eq!(resp["reason"], "nothing to compact");
    teardown_session(&session_task).await;
}

#[tokio::test]
async fn handle_compact_id_in_ids_but_not_gremlins_errors() {
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let (_session_id, session_task) = create_session(&actor_tx).await;

    session_task.add_chat_id("ghost-id").await;
    // chat_gremlins intentionally left empty

    let resp = handle_compact(&serde_json::Value::Null, &session_task).await;
    assert_eq!(resp["type"], "error");
    assert!(resp["message"]
        .as_str()
        .unwrap()
        .contains("chat gremlin not found"));
}

// ---------------------------------------------------------------------------
// Registry invariant tests (replacing actor-guaranteed serialization)
// ---------------------------------------------------------------------------

/// Idle shutdown fires even when the runs lock is write-contended at the
/// instant `connection_down` fires. The fallback task retries the read.
#[tokio::test]
async fn registry_idle_shutdown_with_contended_write_lock() {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let registry = Arc::new(super::run_registry::RunRegistry::new(shutdown_tx));

    // Bump connection count to 1.
    registry.connection_up();
    assert!(!shutdown_rx.has_changed().unwrap_or(false));

    // Hold the runs write lock while dropping the connection.
    let lock = registry.lock_runs_for_test().await;
    let registry_clone = Arc::clone(&registry);
    let handle = tokio::spawn(async move {
        registry_clone.connection_down();
    });

    // Give connection_down a moment to try_read and fail.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !shutdown_rx.has_changed().unwrap_or(false),
        "shutdown must not fire while write lock is held"
    );

    // Release the write lock; the fallback task should now succeed.
    drop(lock);
    let _ = handle.await;

    // Wait for the fallback.
    let changed = tokio::time::timeout(Duration::from_secs(2), shutdown_rx.wait_for(|v| *v)).await;
    assert!(
        changed.is_ok(),
        "idle shutdown must fire after write lock is released"
    );
}

#[tokio::test]
async fn exists_scopes_are_per_invocation_and_revocable() {
    let _sandbox = Sandbox::new();
    let (registry, _shutdown) = spawn_test_actor().await;
    let mut initial = serde_json::Map::new();
    initial.insert("id".into(), Value::String("gr-1".into()));
    crate::executor::state::FileSystemStateStore::create("gr-1", &initial, false).unwrap();

    let uri = "artifact://out.txt";
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let open = |dir: &tempfile::TempDir| {
        registry
            .open_pending_scope(
                "gr-1",
                dir.path().to_path_buf(),
                [(uri.to_string(), dir.path().join("out.txt"))],
            )
            .unwrap()
    };
    let (guard_a, guard_b) = (open(&a), open(&b));
    std::fs::write(a.path().join("out.txt"), "").unwrap();

    let ask = |token: String, id: &'static str, uri: &'static str| {
        let registry = Arc::clone(&registry);
        async move {
            let req = serde_json::json!({
                "op": "artifact", "id": id, "exists": [uri], "scope": token,
            });
            handle_artifact(&req, &registry).await
        }
    };
    let missing = |resp: &Value| resp["missing"].as_array().map(|m| m.len());

    let resp = ask(guard_a.token().into(), "gr-1", "artifact://out.txt").await;
    assert_eq!(missing(&resp), Some(0), "{resp}");
    let resp = ask(guard_b.token().into(), "gr-1", "artifact://out.txt").await;
    assert_eq!(missing(&resp), Some(1), "{resp}");
    let ordinary = handle_artifact(
        &serde_json::json!({"op": "artifact", "id": "gr-1", "exists": [uri]}),
        &registry,
    )
    .await;
    assert_eq!(missing(&ordinary), Some(1));

    for resp in [
        ask(guard_a.token().into(), "gr-1", "artifact://undeclared").await,
        ask(guard_a.token().into(), "gr-other", "artifact://out.txt").await,
        ask("guess".into(), "gr-1", "artifact://out.txt").await,
    ] {
        assert_eq!(resp["type"], "error", "{resp}");
    }

    let token_a = guard_a.token().to_string();
    drop(guard_a);
    let resp = ask(token_a, "gr-1", "artifact://out.txt").await;
    assert_eq!(resp["type"], "error", "{resp}");
    let resp = ask(guard_b.token().into(), "gr-1", "artifact://out.txt").await;
    assert_eq!(missing(&resp), Some(1));
}

#[tokio::test]
async fn artifact_exists_handler_validates_the_entire_request() {
    let _sandbox = Sandbox::new();
    let (registry, _shutdown) = spawn_test_actor().await;
    let initial = serde_json::Map::from_iter([("id".into(), "gr-1".into())]);
    crate::executor::state::FileSystemStateStore::create("gr-1", &initial, false).unwrap();
    let req = serde_json::json!({"id": "gr-1", "exists": ["artifact://b", "artifact://a", "artifact://b"]});
    let result = handle_artifact(&req, &registry).await;
    assert_eq!(
        result["missing"],
        serde_json::json!(["artifact://b", "artifact://a"])
    );

    for (field, value) in [
        ("exists", serde_json::json!([])),
        ("exists", serde_json::json!(["artifact://missing", 3])),
        (
            "exists",
            serde_json::json!(["artifact://missing", "artifact://../escape"]),
        ),
        ("exists", serde_json::json!(["artifact:///absolute"])),
        ("exists", serde_json::json!(["http://other"])),
        ("scope", Value::Null),
        ("artifact", "artifact://read".into()),
        ("list", true.into()),
        ("put", "".into()),
        ("json_path", "key".into()),
    ] {
        let mut invalid = req.clone();
        invalid[field] = value;
        let result = handle_artifact(&invalid, &registry).await;
        assert_eq!(result["type"], "error", "{invalid}: {result}");
        assert!(result.get("missing").is_none());
    }
}

#[test]
fn log_level_dispatch_wraps_query_and_rejection() {
    use crate::executor::{daemon_log_level, socket};
    use serde_json::json;
    use tokio::io::BufReader;

    // Keep the query expectation stable while the parser test changes the level.
    let _lock = daemon_log_level::TEST_LEVEL_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let level = daemon_log_level::current().to_string().to_lowercase();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let (registry, _shutdown) = spawn_test_actor().await;
            let sessions = Arc::new(Mutex::new(HashMap::new()));
            let (client, server) = tokio::net::UnixStream::pair().unwrap();
            let (_read, write) = server.into_split();
            let writer = super::SharedWriter::new(write);
            let mut reader = BufReader::new(client);

            for (request, expected) in [
                (
                    json!({"op": "log_level"}),
                    json!({"type": "ok", "level": level}),
                ),
                (
                    json!({"op": "log_level", "level": "trace"}),
                    json!({
                        "type": "error",
                        "message": "accepted log levels: off, error, warn, info, debug"
                    }),
                ),
            ] {
                super::dispatch_op("log_level", &request, &registry, &writer, &sessions).await;
                let response = tokio::time::timeout(
                    Duration::from_secs(5),
                    socket::read_json_line(&mut reader),
                )
                .await
                .expect("log-level dispatch must send a response")
                .unwrap()
                .unwrap();
                assert_eq!(response, expected);
            }
        });
}

#[tokio::test]
async fn global_socket_rejects_removed_query_ops() {
    use crate::executor::socket;
    use tokio::io::BufReader;

    tokio::time::timeout(Duration::from_secs(5), async {
        let (registry, _shutdown) = spawn_test_actor().await;
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let sessions = Arc::new(Mutex::new(HashMap::new()));
        let connection = tokio::spawn(super::handle_connection(server, registry, sessions));
        let (read, mut write) = client.into_split();
        let mut read = BufReader::new(read);
        for request in [
            serde_json::json!({"op": "ls"}),
            serde_json::json!({"op": "info", "id": "gr-x"}),
            serde_json::json!({"op": "definition", "id": "gr-x"}),
        ] {
            let op = request["op"].as_str().unwrap();
            socket::write_json_line(&mut write, &request).await.unwrap();
            // After the first reply, the global socket also streams bus events
            // emitted by concurrently running tests. They may precede a reply.
            let response = loop {
                let frame = socket::read_json_line(&mut read).await.unwrap().unwrap();
                if frame.get("event").is_some() || frame["type"] == "event_lagged" {
                    continue;
                }
                break frame;
            };
            assert_eq!(
                response,
                super::error_response(&format!("unknown op: {op:?}"))
            );
        }
        drop(write);
        drop(read);
        connection.await.unwrap();
    })
    .await
    .expect("removed query ops must return unknown op errors");
}

#[tokio::test]
async fn global_socket_rejects_log_and_keeps_connection_open() {
    use crate::executor::socket;
    use tokio::io::BufReader;

    tokio::time::timeout(Duration::from_secs(5), async {
        let (registry, _shutdown) = spawn_test_actor().await;
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let sessions = Arc::new(Mutex::new(HashMap::new()));
        let connection = tokio::spawn(super::handle_connection(server, registry, sessions));
        let (read, mut write) = client.into_split();
        let mut read = BufReader::new(read);
        socket::write_json_line(&mut write, &serde_json::json!({"op":"log", "id":"gr-log"}))
            .await
            .unwrap();
        assert_eq!(
            socket::read_json_line(&mut read).await.unwrap().unwrap(),
            super::error_response("unknown op: \"log\"")
        );
        let barrier_id = format!("gr-log-barrier-{}", crate::executor::state::token_hex(8));
        crate::events::emit_corr_event(
            &crate::events::CorrId::new().with_run(&barrier_id),
            crate::events::EventKind::LogLine {
                level: crate::events::LogLevel::Info,
                line: "must not stream".into(),
            },
        );
        crate::events::emit_corr_event(
            &crate::events::CorrId::new().with_run(&barrier_id),
            crate::events::EventKind::StageTransition {
                stage: "work".into(),
                sub_stage: None,
            },
        );
        socket::write_json_line(&mut write, &serde_json::json!({"op":"version"}))
            .await
            .unwrap();
        let version_reply = super::ok_response(serde_json::json!({"version": crate::VERSION}));
        let mut saw_version = false;
        let mut saw_barrier = false;
        while !saw_version || !saw_barrier {
            let frame = socket::read_json_line(&mut read).await.unwrap().unwrap();
            assert_ne!(
                frame["event"]["type"], "log_line",
                "log lines must not stream"
            );
            saw_version |= frame == version_reply;
            saw_barrier |= frame["event"]["type"] == "stage_transition"
                && frame["corr_id"] == format!("r:{barrier_id}");
        }
        // The lifecycle frame proves the forwarder processed the preceding log
        // event while the connection was open, regardless of reply ordering.
        drop(write);
        drop(read);
        connection.await.unwrap();
    })
    .await
    .expect("log rejection must keep the request loop running");
}

#[tokio::test]
async fn session_socket_forwards_lifecycle_but_not_log_lines() {
    use crate::events::{emit_corr_event, CorrId, EventKind};
    use crate::executor::socket;
    use tokio::io::BufReader;

    let (registry, _shutdown) = spawn_test_actor().await;
    let (client, server) = tokio::net::UnixStream::pair().unwrap();
    let sessions = Arc::new(Mutex::new(HashMap::new()));
    let connection = tokio::spawn(super::handle_connection(server, registry, sessions));
    let (read, mut write) = client.into_split();
    let mut read = BufReader::new(read);
    // A non-version request opens the event gate after its response.
    socket::write_json_line(&mut write, &serde_json::json!({"op":"unknown"}))
        .await
        .unwrap();
    assert_eq!(
        socket::read_json_line(&mut read).await.unwrap().unwrap()["type"],
        "error"
    );

    let id = "A";
    emit_corr_event(
        &CorrId::new().with_run(id),
        EventKind::LogLine {
            level: crate::events::LogLevel::Info,
            line: "not a socket frame".into(),
        },
    );
    emit_corr_event(
        &CorrId::new().with_run(id),
        EventKind::StreamChunk {
            text: "not a control frame".into(),
        },
    );
    emit_corr_event(
        &CorrId::new().with_run(id),
        EventKind::RunStarted {
            definition: "test".into(),
            stage: "work".into(),
        },
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = socket::read_json_line(&mut read).await.unwrap().unwrap();
            let record = crate::log_record::LogRecord::decode(&frame.to_string()).unwrap();
            if record.corr_id.run() != Some(id) {
                continue;
            }
            assert!(!matches!(
                record.event,
                EventKind::LogLine { .. } | EventKind::StreamChunk { .. }
            ));
            if matches!(record.event, EventKind::RunStarted { .. }) {
                break;
            }
        }
    })
    .await
    .expect("lifecycle event must be forwarded");
    // The lifecycle event is an ordering barrier: the earlier log event
    // would already have been received if the forwarder had sent it.
    drop(write);
    drop(read);
    connection.await.unwrap();
}
