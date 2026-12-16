use super::*;
use crate::executor::gremlin::definition_read::{definition_bytes_from_store, DefinitionReadError};
use crate::executor::gremlin::Gremlin;
use crate::executor::state::StateStore;
use crate::executor::state::{BlobMode, FileSystemStateStore};
use crate::test_support::Sandbox;
use serde_json::json;
use std::io::Write;

fn create(id: &str, extra: Value) -> FileSystemStateStore {
    let mut tree =
        json!({"id": id, "status": "running", "kind": "test", "started_at": "2026-01-01"})
            .as_object()
            .unwrap()
            .clone();
    tree.extend(extra.as_object().unwrap().clone());
    FileSystemStateStore::create(id, &tree, false).unwrap()
}

#[test]
fn active_invocations_missing_or_malformed_map_is_empty() {
    let _sandbox = Sandbox::new();
    for (index, extra) in [
        json!({}),
        json!({"active_invocations": null}),
        json!({"active_invocations": []}),
        json!({"active_invocations": "bad"}),
        json!({"active_invocations": 42}),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("gr-active-legacy-{index}");
        create(&id, extra);
        assert!(Gremlin::from(&id).unwrap().active_invocations().is_empty());
    }
}

#[test]
fn active_invocations_skip_malformed_entries_and_sort_read_only_after_reopening() {
    let _sandbox = Sandbox::new();
    let store = create(
        "gr-active-sort",
        json!({
            "definition_path": "/missing/pipeline.json",
            "active_invocations": {
                "a": {"stage": "zebra", "stage_type": "exec"},
                "z": {"stage": "alpha", "stage_type": "agent"},
                "b": {"stage": "middle", "stage_type": "exec"},
                "": {"stage": "empty-key", "stage_type": "exec"},
                "empty-name": {"stage": "", "stage_type": "exec"},
                "empty-type": {"stage": "x", "stage_type": ""},
                "missing-name": {"stage_type": "exec"},
                "missing-type": {"stage": "x"},
                "wrong-name": {"stage": 1, "stage_type": "exec"},
                "wrong-type": {"stage": "x", "stage_type": false},
                "wrong-key": {"stage_name": "legacy", "stage_type": "exec"},
                "null": null, "array": [], "string": "bad"
            }
        }),
    );
    let before = store.state_tree();
    let expected = [
        ("a", "zebra", "exec"),
        ("b", "middle", "exec"),
        ("z", "alpha", "agent"),
    ]
    .into_iter()
    .map(
        |(id, name, kind)| crate::executor::gremlin::ActiveInvocation {
            stage_run_id: id.into(),
            stage: name.into(),
            stage_type: kind.into(),
        },
    )
    .collect::<Vec<_>>();
    for _ in 0..2 {
        let gremlin = Gremlin::from("gr-active-sort").unwrap();
        assert!(gremlin.definition.is_stub());
        assert_eq!(gremlin.active_invocations(), expected);
        let view = gremlin.status_view();
        assert!(!view.info_json().contains_key("active_invocations"));
        assert!(!view.common_json().contains_key("active_invocations"));
        assert!(gremlin.definition.is_stub());
        assert_eq!(store.state_tree(), before);
    }
    let gremlin = Gremlin::from("gr-active-sort").unwrap();
    store.patch(&[], json!({"active_invocations": {}}).as_object().unwrap());
    assert!(gremlin.active_invocations().is_empty());
}

#[test]
fn active_invocations_filter_terminal_and_orphan_status() {
    let _sandbox = Sandbox::new();
    let mut child = std::process::Command::new("sh")
        .args(["-c", "exit 0"])
        .spawn()
        .unwrap();
    let dead_pid = child.id();
    child.wait().unwrap();
    for (index, (status, pid, finished, visible)) in [
        ("running", Value::Null, false, true),
        ("running", json!(dead_pid), false, false),
        // A marker suppresses orphan detection; retain the recorded running status.
        ("running", json!(dead_pid), true, true),
        ("done", Value::Null, true, false),
        ("failed", Value::Null, false, false),
        ("stopped", Value::Null, false, false),
        ("orphan", Value::Null, false, false),
        ("", Value::Null, false, false),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("gr-active-status-{index}");
        let store = create(
            &id,
            json!({
                "status": status, "pid": pid,
                "active_invocations": {"run": {"stage": "test", "stage_type": "exec"}}
            }),
        );
        if finished {
            std::fs::write(store.root_dir().join(state::FINISHED_MARKER), "").unwrap();
        }
        let before = store.state_tree();
        let gremlin = Gremlin::from(&id).unwrap();
        assert_eq!(
            gremlin.active_invocations().len(),
            usize::from(visible),
            "{id}"
        );
        assert_eq!(store.state_tree(), before);
    }
}

#[test]
fn usage_reads_all_six_counts_and_cost_for_persisted_and_live_status() {
    let tree = json!({
        "token_usage": {
            "prompt_tokens": 101, "completion_tokens": 52, "reasoning_tokens": 23,
            "cached_input_tokens": 74, "cache_creation_input_tokens": 35, "turns": 6
        },
        "total_cost_usd": 1.25
    });
    let tree = tree.as_object().unwrap();
    let expected = RunUsage {
        revision: 0,
        prompt_tokens: Some(101),
        completion_tokens: Some(52),
        reasoning_tokens: Some(23),
        cached_input_tokens: Some(74),
        cache_creation_input_tokens: Some(35),
        turns: Some(6),
        cost_usd: Some(1.25),
    };
    for view in [
        GremlinStatus::from_tree("usage", tree, PathBuf::new()),
        GremlinStatus::live("usage", tree, PathBuf::new(), None),
    ] {
        assert_eq!(view.usage, expected);
    }
}

#[test]
fn usage_leaves_missing_reasoning_unknown() {
    let tree = json!({"token_usage": {"prompt_tokens": 0, "completion_tokens": 12}});
    let view = GremlinStatus::from_tree("usage", tree.as_object().unwrap(), PathBuf::new());
    assert_eq!(
        view.usage,
        RunUsage {
            prompt_tokens: Some(0),
            completion_tokens: Some(12),
            ..RunUsage::default()
        }
    );
}

#[test]
fn usage_rejects_invalid_counts() {
    for raw in [
        Value::Null,
        json!("invalid"),
        json!([]),
        json!({
            "prompt_tokens": -1, "completion_tokens": "12", "reasoning_tokens": 1.5,
            "cached_input_tokens": null, "cache_creation_input_tokens": true, "turns": {}
        }),
    ] {
        let tree = json!({"token_usage": raw, "total_cost_usd": "1.25"});
        let view = GremlinStatus::from_tree("usage", tree.as_object().unwrap(), PathBuf::new());
        assert_eq!(view.usage, RunUsage::default());
    }
    let tree = Map::new();
    assert_eq!(
        GremlinStatus::from_tree("usage", &tree, PathBuf::new()).usage,
        RunUsage::default()
    );
}

#[test]
fn usage_cost_is_independent_of_token_counts() {
    let tree = json!({"total_cost_usd": 0.0});
    let view = GremlinStatus::from_tree("usage", tree.as_object().unwrap(), PathBuf::new());
    assert_eq!(
        view.usage,
        RunUsage {
            cost_usd: Some(0.0),
            ..RunUsage::default()
        }
    );
}

#[test]
fn status_view_is_typed_and_preserves_output_keys() {
    let _sandbox = Sandbox::new();
    let store = create(
        "gr-status",
        json!({"definition_path": "/gone/pipeline.json", "project_root": "/project", "workdir": "/work", "exit_code": 7, "pid": 123, "ended_at": "end", "attempt": "0002", "token_usage": {"prompt_tokens": 5}, "total_cost_usd": 1.25}),
    );
    std::fs::write(store.root_dir().join(state::FINISHED_MARKER), "").unwrap();
    let gremlin = Gremlin::from("gr-status").unwrap();
    assert!(gremlin.definition.is_stub());
    let view = gremlin.status_view();
    assert_eq!(view.status, "running");
    assert_eq!(list_runs()[0].view.status, "running");
    assert_eq!(view.common_json()["status"], "running");
    assert_eq!(view.definition, "pipeline");
    assert_eq!(view.exit_code(), Some(7));
    assert_eq!(view.pid(), Some(123));
    assert_eq!(view.ended_at(), Some("end"));
    assert_eq!(view.total_cost_usd, Some(1.25));
    assert_eq!(view.artifact_dir(), store.root_dir().join("artifacts"));
    assert_eq!(view.log_file(), store.root_dir().join("log"));
    assert_eq!(
        view.info_json()["log_file"],
        view.log_file().to_string_lossy().as_ref()
    );
    let common = view.common_json();
    assert_eq!(common.len(), 17);
    for output in [view.common_json(), view.info_json()] {
        assert_eq!(output["pid"], 123);
        assert_eq!(output["exit_code"], 7);
        assert_eq!(output["ended_at"], "end");
    }
    assert_eq!(
        common["artifact_dir"],
        store
            .root_dir()
            .join("artifacts")
            .to_string_lossy()
            .as_ref()
    );
    assert!(!common.contains_key("bail_info"));
    assert_eq!(view.info_json().len(), 19);
    assert_eq!(view.info_json()["bail_info"], Value::Null);
    assert!(gremlin.definition.is_stub());
    store.patch(
        &[],
        json!({"status": "done", "exit_code": 7})
            .as_object()
            .unwrap(),
    );
    std::fs::write(store.root_dir().join("finished"), b"").unwrap();
    let terminal = gremlin.status_view();
    assert_eq!(terminal.status, "done");
    assert_eq!(terminal.exit_code(), Some(7));
}

#[test]
fn persisted_status_reports_only_unfinished_abandoned_processes_as_orphan() {
    let _sandbox = Sandbox::new();
    let mut child = std::process::Command::new("sh")
        .args(["-c", "exit 0"])
        .spawn()
        .unwrap();
    let dead_pid = child.id();
    child.wait().unwrap();
    for (index, (extra, finished, expected)) in [
        (json!({"pid": dead_pid}), false, "orphan"),
        (
            json!({"pid": std::process::id(), "pid_recorded_at": state::now_stamp()}),
            false,
            "running",
        ),
        (
            json!({"pid": std::process::id(), "pid_recorded_at": "1970-01-01T00:00:00Z"}),
            false,
            if cfg!(any(target_os = "linux", target_os = "macos")) {
                "orphan"
            } else {
                "running"
            },
        ),
        (json!({"pid": null}), false, "running"),
        (json!({}), false, "running"),
        (json!({"pid": dead_pid, "status": "done"}), true, "done"),
        (json!({"pid": dead_pid}), true, "running"),
        (
            json!({"pid": dead_pid, "status": "stopped"}),
            false,
            "stopped",
        ),
        (
            json!({"pid": std::process::id(), "pid_recorded_at": "invalid"}),
            false,
            "running",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("gr-process-{index}");
        let store = create(&id, extra);
        if finished {
            std::fs::write(store.root_dir().join(state::FINISHED_MARKER), "").unwrap();
        }
        let before = store.state_tree();
        assert_eq!(
            Gremlin::from(&id).unwrap().status_view().status,
            expected,
            "{id}"
        );
        let listing = list_runs()
            .into_iter()
            .find(|run| run.view.id == id)
            .unwrap();
        assert_eq!(listing.view.status, expected, "{id}");
        assert_eq!(store.state_tree(), before);
    }
}

#[cfg(unix)]
#[test]
fn persisted_status_preserves_running_when_finished_marker_lookup_fails() {
    let _sandbox = Sandbox::new();
    let store = create(
        "gr-marker-error",
        json!({"pid": std::process::id(), "started_at": "1970-01-01T00:00:00Z"}),
    );
    let marker = store.root_dir().join(state::FINISHED_MARKER);
    std::os::unix::fs::symlink(state::FINISHED_MARKER, &marker).unwrap();
    assert!(marker.try_exists().is_err());
    assert_eq!(
        Gremlin::from("gr-marker-error")
            .unwrap()
            .status_view()
            .status,
        "running"
    );
}

#[test]
fn definition_bytes_revision_is_authoritative_and_unrevisioned_alias_is_exact() {
    let _sandbox = Sandbox::new();
    let store = create("gr-definition", json!({}));
    // Unrevisioned stores use the alias verbatim, including whitespace.
    let legacy = br#"{ "stages": [] }"#;
    store
        .open("definition.json", BlobMode::Write)
        .unwrap()
        .write_all(legacy)
        .unwrap();
    let gremlin = Gremlin::from("gr-definition").unwrap();
    assert_eq!(gremlin.definition_bytes().unwrap(), legacy);
    let committed = br#"{"stages":[]}"#;
    store.initialize_definition(committed).unwrap();
    store
        .open("definition.json", BlobMode::Write)
        .unwrap()
        .write_all(b"stale")
        .unwrap();
    assert_eq!(gremlin.definition_bytes().unwrap(), committed);
    assert_eq!(definition_bytes_from_store(&store).unwrap(), committed);
    for revision in [Value::Null, json!(42), json!("missing"), json!("")] {
        store.patch(
            &[],
            json!({"definition_revision": revision})
                .as_object()
                .unwrap(),
        );
        assert!(gremlin.definition_bytes().is_err());
    }
}

#[tokio::test]
async fn definition_snapshot_reads_saved_sequence_without_loading_runtime() {
    use crate::definition::{ExecutorStage, GremlinDefinition};

    let _sandbox = Sandbox::new();
    let store = create("gr-snapshot", json!({}));
    let saved = json!({
        "name": "saved", "default_model": "cmd/true",
        "stages": [
            {"name": "inspect", "type": "sequence", "body": [
                {"name": "plan", "type": "exec", "options": {"cmds": ["true"]}},
                {"name": "investigate", "type": "exec", "options": {"cmds": ["true"]}}
            ]},
            {"name": "publish", "type": "exec", "options": {"cmds": ["true"]}}
        ]
    });
    store
        .initialize_definition(&serde_json::to_vec(&saved).unwrap())
        .unwrap();
    store
        .open("definition.json", BlobMode::Write)
        .unwrap()
        .write_all(b"stale")
        .unwrap();
    let gremlin = Gremlin::from("gr-snapshot").unwrap();
    let before = store.state_tree();
    let mut definition = gremlin.definition_snapshot().unwrap();
    assert_eq!(definition.name(), "saved");
    let inspect = definition.next_stage().await.unwrap();
    assert_eq!(inspect.name(), "inspect");
    assert_eq!(inspect.stage_type(), "sequence");
    let expanded = definition.to_expanded_json();
    assert_eq!(expanded["stages"][0]["body"][0]["name"], "plan");
    assert_eq!(expanded["stages"][0]["body"][1]["name"], "investigate");
    assert_eq!(definition.next_stage().await.unwrap().name(), "publish");
    assert!(matches!(
        definition.next_stage().await.unwrap(),
        ExecutorStage::Done
    ));
    assert_eq!(
        gremlin
            .definition_snapshot()
            .unwrap()
            .next_stage()
            .await
            .unwrap()
            .name(),
        "inspect"
    );
    assert_eq!(store.state_tree(), before);
}

#[test]
fn definition_snapshot_rejects_corrupt_saved_bytes() {
    let _sandbox = Sandbox::new();
    let store = create("gr-corrupt-snapshot", json!({}));
    store.initialize_definition(b"not a definition").unwrap();
    let gremlin = Gremlin::from("gr-corrupt-snapshot").unwrap();
    assert_eq!(gremlin.definition_bytes().unwrap(), b"not a definition");
    let error = gremlin.definition_snapshot().unwrap_err();
    assert!(matches!(
        error,
        crate::executor::gremlin::DefinitionSnapshotError::Parse(_)
    ));
    assert!(error.to_string().starts_with("failed to parse definition:"));
}

#[test]
fn definition_errors_preserve_caller_specific_context() {
    for (error, persisted) in [
        (
            DefinitionReadError::Revision("missing".into()),
            "failed to read definition revision: missing",
        ),
        (
            DefinitionReadError::Open("missing".into()),
            "failed to open definition: missing",
        ),
        (
            DefinitionReadError::Read("missing".into()),
            "failed to read definition: missing",
        ),
    ] {
        assert_eq!(error.query_message(), "missing");
        assert_eq!(error.to_string(), persisted);
    }
    let error = DefinitionReadError::InvalidRevision;
    assert_eq!(
        error.query_message(),
        "invalid definition_revision: expected a string"
    );
    assert_eq!(error.to_string(), error.query_message());
}

#[test]
fn listings_select_latest_and_skip_closed_empty_and_corrupt() {
    let _sandbox = Sandbox::new();
    let old = create("gr-list", json!({"stage": "old"}));
    let latest = old.root_dir().with_file_name("gr-list-0002");
    std::fs::create_dir_all(&latest).unwrap();
    std::fs::write(latest.join("state.json"), json!({"id": "gr-list", "status": "running", "stage": "stale", "cursor": {"name":"new","type":"exec","done":false}, "started_at": "2026", "metadata": {"cli": {"launch_cmd": "gremlins launch test"}}}).to_string()).unwrap();
    let closed = create("gr-closed", json!({}));
    std::fs::write(closed.root_dir().join("closed"), "").unwrap();
    let empty = create("gr-empty", json!({}));
    std::fs::write(empty.root_dir().join("state.json"), "{}").unwrap();
    let corrupt = create("gr-corrupt", json!({}));
    std::fs::write(corrupt.root_dir().join("state.json"), "not json").unwrap();
    let runs = list_runs();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].view.stage, "new");
    assert_eq!(runs[0].view.status, "running");
    assert_eq!(runs[0].view.state_dir, latest);
    assert_eq!(runs[0].launch_cmd, "gremlins launch test");
}

#[test]
fn listings_and_info_project_active_nested_cursor_without_writing_state() {
    let _sandbox = Sandbox::new();
    let id = "gr-nested-cursor-status";
    let store = create(
        id,
        json!({
            "stage": "stale-stage",
            "sub_stage": "stale-sub-stage",
            "definition_path": "/missing/pipeline.json",
            "cursor": {
                "name": "pipeline", "type": "sequence", "done": false,
                "child": {
                    "name": "review", "type": "sequence", "done": false,
                    "child": {"name": "work", "type": "agent", "done": false}
                }
            }
        }),
    );
    let path = store.root_dir().join("state.json");
    let before = std::fs::read(&path).unwrap();
    let recorded: Value = serde_json::from_slice(&before).unwrap();
    assert_eq!(recorded["stage"], "stale-stage");
    assert_eq!(recorded["sub_stage"], "stale-sub-stage");

    for _ in 0..2 {
        let runs = list_runs();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].view.id, id);
        assert_eq!(runs[0].view.status, "running");
        assert_eq!(runs[0].view.stage, "work");
        assert_eq!(runs[0].view.info_json()["stage"], "work");
        assert_eq!(std::fs::read(&path).unwrap(), before);

        let gremlin = Gremlin::from(id).unwrap();
        let info = gremlin.status_view().info_json();
        assert_eq!(info["status"], "running");
        assert_eq!(info["stage"], "work");
        assert!(gremlin.definition.is_stub());
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

#[test]
fn invalid_optional_fields_preserve_recorded_json() {
    for recorded in [
        json!({"pid": -1, "exit_code": "oops", "ended_at": 42}),
        json!({"pid": u64::MAX, "exit_code": i64::MAX, "ended_at": false}),
        json!({"pid": "123", "exit_code": i64::MIN, "ended_at": {"raw": "end"}}),
        json!({"pid": 1.5, "exit_code": 2.5, "ended_at": ["end"]}),
    ] {
        let view =
            GremlinStatus::from_tree("gr-test", recorded.as_object().unwrap(), PathBuf::new());
        assert_eq!(view.pid(), None);
        assert_eq!(view.exit_code(), None);
        assert_eq!(view.ended_at(), None);
        for output in [view.common_json(), view.info_json()] {
            for key in ["pid", "exit_code", "ended_at"] {
                assert_eq!(output[key], recorded[key], "{key}");
            }
        }
    }
}

#[test]
fn missing_and_null_optional_fields_serialize_as_null() {
    for recorded in [
        json!({}),
        json!({"pid": null, "exit_code": null, "ended_at": null}),
    ] {
        let view =
            GremlinStatus::from_tree("gr-test", recorded.as_object().unwrap(), PathBuf::new());
        assert_eq!(view.pid(), None);
        assert_eq!(view.exit_code(), None);
        assert_eq!(view.ended_at(), None);
        for output in [view.common_json(), view.info_json()] {
            for key in ["pid", "exit_code", "ended_at", "token_usage"] {
                assert_eq!(output[key], Value::Null, "{key}");
            }
        }
    }
}

#[test]
fn optional_display_preserves_recorded_values() {
    for (value, expected) in [
        (Value::Null, ""),
        (json!(7), "7"),
        (json!("legacy"), "legacy"),
        (json!(false), "false"),
    ] {
        let tree = json!({"pid": value, "exit_code": value, "ended_at": value});
        let view =
            GremlinStatus::from_tree("gr-display", tree.as_object().unwrap(), PathBuf::new());
        assert_eq!(view.pid_display(), expected);
        assert_eq!(view.exit_code_display(), expected);
        assert_eq!(view.ended_at_display(), expected);
    }
}

#[test]
fn listing_does_not_read_bail_info() {
    let _sandbox = Sandbox::new();
    let old = create("gr-bail-list", json!({"attempt": "0001"}));
    std::fs::write(old.root_dir().join("bail_0001.json"), r#"{"detail":"old"}"#).unwrap();
    let latest = old.root_dir().with_file_name("gr-bail-list-0002");
    std::fs::create_dir_all(&latest).unwrap();
    std::fs::write(
        latest.join("state.json"),
        r#"{"id":"gr-bail-list","attempt":"0002"}"#,
    )
    .unwrap();
    std::fs::write(latest.join("bail_0002.json"), r#"{"detail":"latest"}"#).unwrap();
    let runs = list_runs();
    assert_eq!(runs[0].view.state_dir, latest);
    assert_eq!(runs[0].view.bail_info, None);
}

#[test]
fn live_forces_running_and_preserves_snapshot_and_bail() {
    let tree = json!({"status": "done", "stage": "stale", "cursor": {"name":"last","type":"exec","done":true}, "pid": "legacy", "exit_code": 7, "ended_at": "end", "unrelated": {"large": true}});
    let tree = tree.as_object().unwrap();
    let bail = json!({"detail": "live bail"}).as_object().unwrap().clone();
    let view = GremlinStatus::live("gr-live", tree, PathBuf::from("/state"), Some(bail.clone()));
    assert_eq!(view.status, "running");
    assert_eq!(tree["status"], "done");
    assert_eq!(view.stage, "last");
    assert_eq!(view.state_dir, PathBuf::from("/state"));
    assert_eq!(view.bail_info, Some(bail.clone()));
    assert_eq!(view.info_json()["bail_info"], Value::Object(bail));
    assert_eq!(view.pid(), None);
    assert_eq!(view.pid_display(), "legacy");
    assert_eq!(view.exit_code(), Some(7));
    assert_eq!(view.ended_at(), Some("end"));
    assert_eq!(view.common_json()["status"], "running");
    assert_eq!(view.recorded.len(), 3);
    for key in ["ended_at", "exit_code", "pid"] {
        assert_eq!(view.recorded[key], tree[key]);
    }
    assert!(GremlinStatus::live("gr-live", tree, PathBuf::new(), None)
        .bail_info
        .is_none());
}

#[test]
fn typed_accessors_accept_numeric_boundaries_without_coercion() {
    for code in [i32::MIN, 0, i32::MAX] {
        for pid in [0, u32::MAX] {
            let tree = json!({"exit_code": code, "pid": pid, "ended_at": ""});
            let view =
                GremlinStatus::from_tree("gr-bounds", tree.as_object().unwrap(), PathBuf::new());
            assert_eq!(view.exit_code(), Some(code));
            assert_eq!(view.pid(), Some(pid));
            assert_eq!(view.ended_at(), Some(""));
        }
    }
}

#[cfg(unix)]
#[test]
fn non_utf8_paths_serialize_lossily() {
    use std::os::unix::ffi::OsStringExt;
    let mut view = GremlinStatus::from_tree("gr-test", &Map::new(), PathBuf::new());
    view.state_dir = std::ffi::OsString::from_vec(b"/tmp/\xff".to_vec()).into();
    assert_eq!(view.artifact_dir(), view.state_dir.join("artifacts"));
    assert_eq!(view.log_file(), view.state_dir.join("log"));
    assert_eq!(
        view.common_json()["artifact_dir"],
        view.artifact_dir().to_string_lossy().as_ref()
    );
    assert_eq!(
        view.info_json()["log_file"],
        view.log_file().to_string_lossy().as_ref()
    );
}
