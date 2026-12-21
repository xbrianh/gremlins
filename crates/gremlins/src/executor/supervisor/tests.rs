//! Tests for the supervisor module.

mod idle_shutdown;
mod markdown_launch;
mod resume_context;
mod resume_dispatch;
mod resume_history;
mod resume_model;
mod resume_runtime_default;
mod run_log_level;

use super::{
    create_chat_gremlin, handle_artifact, handle_chat_model, handle_compact, handle_launch,
    handle_model, handle_status, parallel_runtime_keys, resolve_chat_env,
    resolve_filepath_source_values,
};
use crate::clients::client::Client;
use crate::executor::state::contracts::StateStore;
use crate::model_uri::ModelURI;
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
    assert!(session_task.add_chat_id("grem-1").await);
    assert!(session_task.set_current_turn(turn).await);
    assert!(session_task.remove_chat_id("grem-1").await);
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
fn resolve_chat_env_prefers_request_env() {
    let request = serde_json::json!({
        "env": {
            "GREMLINS_CHAT_ENV": "from-tui",
            "GREMLINS_BIN": "/stale/tui/gremlins",
            "ignored": 42
        }
    });
    let base = HashMap::from([("PATH".to_string(), "/usr/bin".to_string())]);

    let resolved = resolve_chat_env(&request, &base);

    assert_eq!(
        resolved.get("GREMLINS_CHAT_ENV").map(String::as_str),
        Some("from-tui")
    );
    assert!(!resolved.contains_key("GREMLINS_BIN"));
    assert!(!resolved.contains_key("ignored"));
    assert!(!resolved.contains_key("PATH"));
}

#[test]
fn resolve_chat_env_falls_back_to_base_snapshot() {
    let request = serde_json::json!({});
    let base = HashMap::from([
        ("PATH".to_string(), "/usr/bin".to_string()),
        (
            "GREMLINS_BIN".to_string(),
            "/stale/daemon/gremlins".to_string(),
        ),
    ]);

    let resolved = resolve_chat_env(&request, &base);

    assert_eq!(resolved.get("PATH").map(String::as_str), Some("/usr/bin"));
    assert!(!resolved.contains_key("GREMLINS_BIN"));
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
    let sandbox = Sandbox::with_config(Some(r#"{"default-model": "openai/echo"}"#));
    let project_root = sandbox.path().join("project");
    std::fs::create_dir_all(&project_root).unwrap();
    std::fs::write(project_root.join("plan.md"), "plan").unwrap();

    let definition_path = project_root.join(".gremlins").join("demo.json");
    std::fs::create_dir_all(definition_path.parent().unwrap()).unwrap();
    std::fs::write(
        &definition_path,
        r#"{
  "default_model": "openai/echo",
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
    actor_tx.stop_and_reap(&id).await;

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
    let sandbox = Sandbox::with_config(Some(
        r#"default-model: "openai/default"
tui-model: "openai/tui"
model-profiles:
  fast:
    model: openai/echo
    task-models:
      Implement: profile/worker
  worker:
    model: openai/worker
  broken:
    model: openai/echo
    task-models:
      Scout: profile/missing
default-task-models:
  Implement: openai/global
  Scout: openai/scout
"#,
    ));

    let project_root = sandbox.path();
    let show =
        handle_model(&serde_json::json!({"op": "model", "project_root": project_root})).await;
    assert_eq!(show.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(show["model"], "openai/tui");
    assert_eq!(show["source"], "tui-model");

    assert_eq!(show["profile"], Value::Null);
    assert_eq!(
        show["task_models"],
        serde_json::json!({
            "Implement": "openai/global", "Scout": "openai/scout"
        })
    );

    let set = handle_model(&serde_json::json!({"op": "model", "project_root": project_root, "model": "  profile/fast  "})).await;
    assert_eq!(set.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(set["model"], "openai/echo");
    assert_eq!(set["source"], "tui.json");
    assert_eq!(set["profile"], "fast");
    assert_eq!(
        set["task_models"],
        serde_json::json!({
            "Implement": "openai/worker", "Scout": "openai/scout"
        })
    );
    let override_path = crate::config::resolve_user_config_root(None).join("tui.json");
    let saved = std::fs::read(&override_path).unwrap();
    let persisted: Value = serde_json::from_slice(&saved).unwrap();
    let project_key = project_root.canonicalize().unwrap();
    let project_key = project_key.to_str().unwrap();
    assert_eq!(persisted["projects"][project_key], "profile/fast");

    let show_after_set =
        handle_model(&serde_json::json!({"op": "model", "project_root": project_root})).await;
    assert_eq!(show_after_set["model"], "openai/echo");
    assert_eq!(show_after_set, set);
    assert_eq!(std::fs::read(&override_path).unwrap(), saved);

    let missing = handle_model(&serde_json::json!({
        "op": "model", "project_root": project_root, "model": "profile/missing"
    }))
    .await;
    assert_eq!(missing["type"], "error");
    assert_eq!(std::fs::read(&override_path).unwrap(), saved);
    assert_eq!(
        handle_model(&serde_json::json!({"op": "model", "project_root": project_root})).await,
        set
    );

    let broken = handle_model(&serde_json::json!({
        "op": "model", "project_root": project_root, "model": "profile/broken"
    }))
    .await;
    assert_eq!(broken["type"], "error");
    assert!(broken["message"].as_str().unwrap().contains("missing"));
    assert_eq!(std::fs::read(&override_path).unwrap(), saved);
    assert_eq!(
        handle_model(&serde_json::json!({"op": "model", "project_root": project_root})).await,
        set
    );

    let clear = handle_model(
        &serde_json::json!({"op": "model", "project_root": project_root, "clear": true}),
    )
    .await;
    assert_eq!(clear.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(clear["model"], "openai/tui");
    assert_eq!(clear["source"], "tui-model");
    assert_eq!(clear["profile"], Value::Null);
    assert_eq!(clear["task_models"], show["task_models"]);

    let persisted: Value = serde_json::from_slice(&std::fs::read(&override_path).unwrap()).unwrap();
    assert!(persisted["projects"].get(project_key).is_none());
}

#[tokio::test]
async fn model_op_overrides_are_isolated_by_project() {
    let sandbox = Sandbox::with_config(Some("tui-model: openai/user\n"));
    let first = sandbox.join("first-project");
    let second = sandbox.join("second-project");
    for (root, model) in [(&first, "openai/first"), (&second, "openai/second")] {
        std::fs::create_dir_all(root.join(".gremlins")).unwrap();
        std::fs::write(
            root.join(".gremlins/settings.yaml"),
            format!("tui-model: {model}\n"),
        )
        .unwrap();
    }
    let first_show = serde_json::json!({"op": "model", "project_root": first});
    let second_show = serde_json::json!({"op": "model", "project_root": second});
    let first_settings = handle_model(&first_show).await;
    let second_settings = handle_model(&second_show).await;
    assert_eq!(first_settings["type"], "ok");
    assert_eq!(first_settings["model"], "openai/first");
    assert_eq!(first_settings["source"], "tui-model");
    assert_eq!(second_settings["type"], "ok");
    assert_eq!(second_settings["model"], "openai/second");
    assert_eq!(second_settings["source"], "tui-model");

    let first_set = handle_model(&serde_json::json!({
        "op": "model", "project_root": first, "model": "openai/first-override"
    }))
    .await;
    assert_eq!(first_set["type"], "ok");
    assert_eq!(first_set["model"], "openai/first-override");
    assert_eq!(first_set["source"], "tui.json");
    assert_eq!(handle_model(&first_show).await, first_set);
    assert_eq!(handle_model(&second_show).await, second_settings);

    let second_set = handle_model(&serde_json::json!({
        "op": "model", "project_root": second, "model": "openai/second-override"
    }))
    .await;
    assert_eq!(second_set["type"], "ok");
    assert_eq!(second_set["model"], "openai/second-override");
    assert_eq!(second_set["source"], "tui.json");
    // Writing another project must merge, not replace, the override file.
    assert_eq!(handle_model(&first_show).await, first_set);
    assert_eq!(handle_model(&second_show).await, second_set);

    let cleared = handle_model(&serde_json::json!({
        "op": "model", "project_root": first, "clear": true
    }))
    .await;
    assert_eq!(cleared, first_settings);
    assert_eq!(handle_model(&first_show).await, first_settings);
    assert_eq!(handle_model(&second_show).await, second_set);
}

#[tokio::test]
async fn model_op_reports_profile_from_winning_settings_layer() {
    for (settings, source) in [
        ("default-model: profile/fast\n", "default-model"),
        (
            "default-model: openai/default\ntui-model: profile/fast\n",
            "tui-model",
        ),
    ] {
        let settings = format!("{settings}model-profiles:\n  fast:\n    model: openai/echo\n");
        let _sandbox = Sandbox::with_config(Some(&settings));
        let response = handle_model(&serde_json::json!({"op": "model"})).await;
        assert_eq!(response["type"], "ok");
        assert_eq!(response["model"], "openai/echo");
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
    let sandbox = Sandbox::with_config(Some(r#"default-model: "openai/default""#));
    let override_path = crate::config::resolve_user_config_root(None).join("tui.json");

    let resp = handle_model(
        &serde_json::json!({"op": "model", "project_root": sandbox.path(), "model": "not-a-model"}),
    )
    .await;
    assert_eq!(resp.get("type").and_then(Value::as_str), Some("error"));
    assert!(!override_path.exists());
}

#[tokio::test]
async fn model_op_unknown_provider_does_not_create_override() {
    let sandbox = Sandbox::with_config(Some(r#"default-model: "openai/default""#));
    let override_path = crate::config::resolve_user_config_root(None).join("tui.json");

    let resp = handle_model(
        &serde_json::json!({"op": "model", "project_root": sandbox.path(), "model": "fake/m"}),
    )
    .await;
    assert_eq!(resp.get("type").and_then(Value::as_str), Some("error"));
    assert!(!override_path.exists());
}

#[tokio::test]
async fn model_op_unknown_profile_does_not_create_override() {
    let sandbox = Sandbox::with_config(Some(r#"default-model: "openai/default""#));
    let override_path = crate::config::resolve_user_config_root(None).join("tui.json");

    let resp = handle_model(&serde_json::json!({"op": "model", "project_root": sandbox.path(), "model": "profile/nope"})).await;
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
async fn handle_artifact_put_waits_for_claim_and_round_trips_persisted_binding() {
    let _sandbox = Sandbox::new();
    let (actor_tx, _shutdown) = spawn_test_actor().await;
    let mut initial = serde_json::Map::new();
    initial.insert("id".into(), Value::String("gr-1".into()));
    initial.insert("status".into(), Value::String("done".into()));
    crate::executor::state::FileSystemStateStore::create("gr-1", &initial, false).unwrap();
    let claim = actor_tx.acquire_id_lock("gr-1").await;
    let request = serde_json::json!({
        "op": "artifact", "id": "gr-1", "artifact": "artifact://out",
        "put": "hello from artifact"
    });
    let put = handle_artifact(&request, &actor_tx);
    tokio::pin!(put);
    assert!(futures::poll!(&mut put).is_pending());
    drop(claim);
    let response = put.await;
    assert_eq!(response["type"], "ok");
    assert_eq!(response["id"], "gr-1");
    assert_eq!(response["artifact"], "artifact://out");
    let path = std::path::Path::new(response["path"].as_str().expect("put returns a path"));
    assert!(path.is_absolute());
    assert_eq!(path.file_name().and_then(|name| name.to_str()), Some("out"));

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
async fn removal_waits_for_claim_runs_cleanup_and_publishes_once() {
    let sandbox = Sandbox::new();
    let (registry, _shutdown) = spawn_test_actor().await;
    let registered = create_chat_gremlin(
        "remove-registered",
        &model("openai/echo"),
        "helpful",
        sandbox.path(),
        &HashMap::new(),
        Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let registered_id = registered.id.to_string();
    let registered = registry
        .register_chat_gremlin(registered_id.clone(), registered, super::CancelToken::new())
        .await;
    let rejected = super::handle_rm(
        &serde_json::json!({"id": registered_id, "purge": true}),
        &registry,
    )
    .await;
    assert_eq!(rejected["type"], "error");
    assert_eq!(
        rejected["message"],
        format!("gremlin {registered_id} is running — use `gremlins stop {registered_id}` first")
    );
    let _ = registry.stop_run(&registered_id).await;
    drop(registered);

    let id = "remove-serialized";
    let workspace = sandbox.join("remove-workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    let marker = sandbox.join("cleanup-observed-workspace");
    let initial = serde_json::json!({
        "id": id, "status": "stopped", "workdir": workspace,
    });
    let state =
        crate::executor::state::StateData::new(id, initial.as_object().unwrap(), false).unwrap();
    let state_dir = state.state_dir();
    let definition = serde_json::json!({
        "default_model": "unavailable/cleanup-needs-no-client",
        "stages": [],
        "land": {"clean_cmds": [format!(
            "test -d '{}' && test -f '{}' && test -f '{}' && touch '{}'",
            workspace.display(), state_dir.join("state.json").display(),
            state_dir.join("closed").display(), marker.display()
        )]}
    });
    crate::executor::gremlin::publication::initialize(
        state.store_handle().as_ref(),
        &serde_json::to_vec(&definition).unwrap(),
    )
    .unwrap();
    drop(state);
    let (subscription, mut events) = crate::events::subscribe_run(id);
    let claim = registry.acquire_id_lock(id).await;
    let request = serde_json::json!({"id": id, "purge": false});
    let removal = super::handle_rm(&request, &registry);
    tokio::pin!(removal);
    assert!(futures::poll!(&mut removal).is_pending());
    assert!(workspace.exists());
    assert!(!marker.exists());
    drop(claim);
    let response = removal.await;
    assert_eq!(response["type"], "ok");
    assert_eq!(response["removed"], true);
    assert!(
        marker.exists(),
        "clean commands observe assets before teardown"
    );
    assert!(!workspace.exists());
    assert!(state_dir.join("state.json").is_file());
    assert!(state_dir.join("closed").is_file());

    drop(subscription);
    let mut removed = 0;
    while let crate::events::Recv::Event(event) = events.recv().await {
        if matches!(event.kind(), crate::events::EventKind::RunRemoved {}) {
            removed += 1;
        }
    }
    assert_eq!(removed, 1);

    let purged = super::handle_rm(&serde_json::json!({"id": id, "purge": true}), &registry).await;
    assert_eq!(purged["removed"], true);
    assert!(!state_dir.exists());
}

#[tokio::test]
async fn handle_artifact_reads_live_run_map_store() {
    let _sandbox = Sandbox::new();
    let (actor_tx, _shutdown) = spawn_test_actor().await;

    // Keep distinct disk and registered backings for the same run id.
    let tmp = tempfile::TempDir::new().unwrap();
    let project_root = tmp.path().join("proj");
    std::fs::create_dir_all(&project_root).unwrap();

    let mut gremlin = create_chat_gremlin(
        "chat-test",
        &model("openai/echo"),
        "helpful",
        &project_root,
        &HashMap::new(),
        std::sync::Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let id = gremlin.id.to_string();
    let persisted = gremlin.state.store_handle();
    let disk_definition = serde_json::json!({"default_model": "openai/echo", "stages": [
        {"name": "persisted-only", "type": "exec", "options": {"cmds": ["true"]}}
    ]});
    crate::executor::gremlin::publication::initialize(
        persisted.as_ref(),
        &serde_json::to_vec(&disk_definition).unwrap(),
    )
    .unwrap();
    persisted
        .write_bound_bytes(
            &crate::artifacts::uri::Uri::parse("artifact://disk").unwrap(),
            b"persisted artifact",
        )
        .await
        .unwrap();
    let initial = serde_json::json!({"id": id, "status": "stopped", "model": "openai/echo"});
    let live =
        crate::executor::state::StateData::new(&id, initial.as_object().unwrap(), true).unwrap();
    let definition = serde_json::json!({"default_model": "openai/echo", "stages": [
        {"name": "registered-only", "type": "exec", "options": {"cmds": ["true"]}}
    ]});
    crate::executor::gremlin::publication::initialize(
        live.store_handle().as_ref(),
        &serde_json::to_vec(&definition).unwrap(),
    )
    .unwrap();
    gremlin.state = live;
    let store = gremlin.state.store_handle();
    let live_display = store.state_uri_display();
    store
        .write_bound_bytes(
            &crate::artifacts::uri::Uri::parse("artifact://live").unwrap(),
            br#"{"message":"live artifact"}"#,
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

    let status = handle_status(&serde_json::json!({"id": id}), &actor_tx).await;
    assert_eq!(status["status"], "running");
    assert_eq!(status["state_dir"], live_display);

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
        &serde_json::json!({"op": "artifact", "id": id, "artifact": "artifact://live", "json_path": "message"}),
        &actor_tx,
    )
    .await;
    assert_eq!(content_resp.get("type").and_then(Value::as_str), Some("ok"));
    assert_eq!(
        content_resp.get("content").and_then(Value::as_str),
        Some("live artifact")
    );

    let exists = handle_artifact(
        &serde_json::json!({"id": id, "exists": ["artifact://live", "artifact://disk"]}),
        &actor_tx,
    )
    .await;
    assert_eq!(exists["missing"], serde_json::json!(["artifact://disk"]));
    let resolved = super::store::read_definition(&id, &actor_tx).await.unwrap();
    assert_eq!(
        resolved.to_expanded_json()["stages"][0]["name"],
        "registered-only"
    );

    // Clean up the run-map entry and session so they do not leak.
    let _ = actor_tx.stop_run(&id).await;
    teardown_session(&session_task).await;
    let disk = handle_artifact(&serde_json::json!({"id": id, "list": true}), &actor_tx).await;
    assert_eq!(disk["keys"], serde_json::json!(["artifact://disk"]));
    let resolved = super::store::read_definition(&id, &actor_tx).await.unwrap();
    assert_eq!(
        resolved.to_expanded_json()["stages"][0]["name"],
        "persisted-only"
    );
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
    assert!(session_task.add_chat_id("chat-stop").await);
    assert!(session_task.set_current_turn(turn).await);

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
    let (prompt_tx, prompt_rx) = mpsc::channel::<super::prompt_msg::PromptMsg>(1);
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
        &model("openai/echo"),
        "you are helpful",
        &project_root,
        &HashMap::new(),
        std::sync::Arc::new(crate::config::Config::default()),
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
        &model("openai/echo"),
        "you are helpful",
        &project_root,
        &env,
        std::sync::Arc::new(crate::config::Config::default()),
    )
    .unwrap();

    assert_eq!(
        gremlin.env, env,
        "gremlin.env must be seeded from the resolved environment map"
    );
}

#[tokio::test]
async fn create_chat_gremlin_persists_state_log_and_artifacts_after_drop() {
    use crate::executor::gremlin::GremlinView;

    let sandbox = Sandbox::new();
    let gremlin = create_chat_gremlin(
        "chat-persist",
        &model("openai/echo"),
        "helpful",
        sandbox.path(),
        &HashMap::new(),
        std::sync::Arc::new(crate::config::Config::default()),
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

    let reopened = GremlinView::from("chat-persist").unwrap();
    assert_eq!(reopened.status_view().kind, "chat");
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

    let spec = "openai/compact-empty-chat";
    crate::clients::client::install_test_backend(
        &model(spec).to_string(),
        std::sync::Arc::new(crate::test_support::ClosureBackend::new(
            "compact-empty-chat",
            |_| panic!("empty history must not run a model"),
        )),
    );
    let gremlin = create_chat_gremlin(
        "chat-cmp",
        &model(spec),
        "helpful",
        &project_root,
        &HashMap::new(),
        std::sync::Arc::new(crate::config::Config::default()),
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

struct CompactTestBackend {
    model: String,
    scripted: crate::clients::agent::scripted::ScriptedBackend,
}

#[async_trait::async_trait]
impl crate::clients::backend::Backend for CompactTestBackend {
    async fn run(
        &self,
        params: crate::clients::backend::RunParams,
        interactive: crate::clients::InteractiveSession,
    ) -> Result<crate::clients::protocol::CompletedRun, crate::clients::backend::ClientError> {
        self.scripted.run(params, interactive).await
    }

    fn name(&self) -> &'static str {
        "anthropic"
    }

    fn model(&self) -> &str {
        &self.model
    }

    fn resolved_params(&self) -> Option<crate::clients::params::ResolvedParams> {
        Some(Default::default())
    }

    fn build_model(
        &self,
        spec: &str,
    ) -> Option<rig_core::driver::DynModel<rig_core::operation::Completion>> {
        self.scripted.build_model(spec)
    }
}

async fn compact_short_chat(summary: &str, succeeds: bool) {
    use crate::clients::agent::scripted::{named_mock, scripted_turn, ScriptedBackend};
    use crate::clients::client::install_test_backend;
    use crate::executor::chat_conversation::{
        persist_chat_conversation_turn, read_chat_conversation,
    };
    use rig_core::completion::Message;
    use rig_core::test_utils::MockStreamEvent;

    let sandbox = Sandbox::new();
    let model_name = format!("compact-{}", uuid::Uuid::new_v4());
    let uri = model(&format!("anthropic/{model_name}"));
    let scripted = named_mock(
        &model_name,
        [scripted_turn([MockStreamEvent::text(summary)])],
    );
    let transport = scripted.transport.clone();
    install_test_backend(
        &uri.to_string(),
        Arc::new(CompactTestBackend {
            model: model_name,
            scripted: ScriptedBackend(scripted),
        }),
    );
    let (registry, _shutdown) = spawn_test_actor().await;
    let (_, session) = create_session(&registry).await;
    let gremlin = create_chat_gremlin(
        "chat-compact-short",
        &uri,
        "helpful",
        sandbox.path(),
        &HashMap::new(),
        Arc::new(crate::config::Config::default()),
    )
    .unwrap();
    let original = vec![
        Message::user("short question"),
        Message::assistant("short answer"),
    ];
    let store = gremlin.state.store_handle();
    persist_chat_conversation_turn(store.as_ref(), 1, &original[..1])
        .await
        .unwrap();
    persist_chat_conversation_turn(store.as_ref(), 2, &original[1..])
        .await
        .unwrap();
    let id = gremlin.id.to_string();
    let gremlin = registry
        .register_chat_gremlin(id.clone(), gremlin, super::CancelToken::new())
        .await;
    session.add_chat_id(&id).await;
    session.reinsert_gremlin(&id, gremlin).await;

    let response = handle_compact(&Value::Null, &session).await;
    if succeeds {
        assert_eq!(response["type"], "ok", "{response}");
        assert_eq!(response["strategy"], "Local");
        assert_eq!(response["server_decision"]["kind"], "skipped");
        assert_eq!(
            response["server_decision"]["reason"],
            "backend provider=anthropic does not support compaction"
        );
        assert_eq!(response["messages_compacted"], 2);
        assert_eq!(
            read_chat_conversation(store.as_ref(), None).await,
            vec![Message::assistant(summary)]
        );
    } else {
        assert_eq!(response["type"], "error", "{response}");
        assert_eq!(response["message"], "compaction failed: empty summary; server skipped: backend provider=anthropic does not support compaction");
        assert_eq!(read_chat_conversation(store.as_ref(), None).await, original);
    }
    assert_eq!(transport.requests().len(), 1);
    teardown_session(&session).await;
}

#[tokio::test]
async fn handle_compact_after_chat_model_switch_uses_new_backend() {
    use super::{chat::handle_chat, rpc::ReplyWriter};
    use crate::clients::agent::scripted::{named_mock, reply_turn, scripted_turn, ScriptedBackend};
    use crate::clients::client::install_test_backend;
    use rig_core::test_utils::MockStreamEvent;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, BufReader};

    let suffix = uuid::Uuid::new_v4();
    let old_name = format!("compact-old-{suffix}");
    let new_name = format!("compact-new-{suffix}");
    let old_spec = format!("anthropic/{old_name}");
    let new_spec = format!("anthropic/{new_name}");
    let sandbox = Sandbox::with_config(Some(&format!("tui-model: {old_spec}\n")));
    let summary = "handoff from both chat turns using the new model";
    let old_script = named_mock(&old_name, [reply_turn("old model answer", "done")]);
    let new_script = named_mock(
        &new_name,
        [
            reply_turn("new model answer", "done"),
            scripted_turn([MockStreamEvent::text(summary)]),
        ],
    );
    for (name, spec, script) in [
        (&old_name, &old_spec, &old_script),
        (&new_name, &new_spec, &new_script),
    ] {
        install_test_backend(
            &model(spec).to_string(),
            Arc::new(CompactTestBackend {
                model: name.clone(),
                scripted: ScriptedBackend(script.clone()),
            }),
        );
    }
    let (registry, _shutdown) = spawn_test_actor().await;
    let (_, session) = create_session(&registry).await;
    let (server, client) = tokio::net::UnixStream::pair().unwrap();
    let (_, output) = server.into_split();
    let writer = ReplyWriter::new(output);
    let mut replies = BufReader::new(client).lines();
    let mut chat_id = None;

    for (index, script) in [&old_script, &new_script].into_iter().enumerate() {
        if index == 1 {
            let switched = handle_model(&json!({
                "model": new_spec, "project_root": sandbox.path()
            }))
            .await;
            assert_eq!(switched["type"], "ok", "{switched}");
        }
        handle_chat(
            &json!({
                "text": format!("question {index}"),
                "turn": format!("compact-switch-{index}"),
                "project_root": sandbox.path()
            }),
            &writer,
            &registry,
            &session,
        )
        .await;
        let response: Value =
            serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(response["type"], "ok", "{response}");
        let id = response["chat_run_id"].as_str().unwrap().to_owned();
        assert_eq!(chat_id.get_or_insert(id.clone()), &id);
        tokio::time::timeout(Duration::from_secs(10), async {
            while script.requests().is_empty() || !session.is_idle_for_chat().await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("scripted chat turn must finish");
        assert_eq!(script.requests().len(), 1);
    }

    let response = handle_compact(&Value::Null, &session).await;
    assert_eq!(response["type"], "ok", "{response}");
    assert_eq!(
        old_script.requests().len(),
        1,
        "old backend must not compact"
    );
    let requests = new_script.requests();
    assert_eq!(
        requests.len(),
        2,
        "new backend must handle chat and compact"
    );
    teardown_session(&session).await;
}

#[tokio::test]
async fn handle_compact_short_chat_persists_summary_only() {
    compact_short_chat("short chat handoff", true).await;
}

#[tokio::test]
async fn handle_compact_short_chat_local_failure_reports_both_reasons() {
    compact_short_chat("   ", false).await;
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
    let store =
        crate::executor::state::FileSystemStateStore::create("gr-1", &initial, false).unwrap();
    store
        .write_bound_bytes(
            &crate::artifacts::uri::Uri::parse("artifact://present").unwrap(),
            b"present",
        )
        .await
        .unwrap();
    let req = serde_json::json!({"id": "gr-1", "exists": ["artifact://b", "artifact://present", "artifact://a", "artifact://b"]});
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
