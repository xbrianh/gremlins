use super::*;
use crate::executor::gremlin::definition_read::DefinitionReadError;
use crate::executor::gremlin::GremlinView;
use crate::executor::state::contracts::StateStore;
use crate::executor::state::FileSystemStateStore;
use crate::test_support::Sandbox;
use serde_json::json;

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
        assert!(GremlinView::from(&id)
            .unwrap()
            .active_invocations()
            .is_empty());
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
        let gremlin = GremlinView::from("gr-active-sort").unwrap();
        assert_eq!(gremlin.active_invocations(), expected);
        let view = gremlin.status_view();
        assert!(!view.info_json().contains_key("active_invocations"));
        assert!(!view.common_json().contains_key("active_invocations"));
        assert_eq!(store.state_tree(), before);
    }
    let gremlin = GremlinView::from("gr-active-sort").unwrap();
    assert_eq!(gremlin.active_invocations(), expected);
    {
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert("status".into(), json!("done"));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            crate::executor::state::contracts::CheckpointWrite::Applied,
        );
    }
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
            std::fs::write(store.root_dir().join(state::contracts::FINISHED_MARKER), "").unwrap();
        }
        let before = store.state_tree();
        let gremlin = GremlinView::from(&id).unwrap();
        assert_eq!(
            gremlin.active_invocations().len(),
            usize::from(visible),
            "{id}"
        );
        assert_eq!(store.state_tree(), before);
    }

    const ID: &str = "gr-active-directoryless";
    const RESOLVER: &str = "active_invocations_directoryless";
    struct ResolverGuard;
    impl Drop for ResolverGuard {
        fn drop(&mut self) {
            state::StateData::unregister_backend_resolver(RESOLVER);
        }
    }
    let store = state::directoryless_store();
    store
        .write_state(
            json!({
                "id": ID, "status": "running", "pid": dead_pid,
                "active_invocations": {"run": {"stage": "test", "stage_type": "exec"}}
            })
            .as_object()
            .unwrap(),
        )
        .unwrap();
    let backing = store.clone();
    let _resolver = ResolverGuard;
    state::StateData::register_backend_resolver(RESOLVER, move |id| {
        (id == ID).then(|| Ok(Box::new(backing.clone()) as Box<dyn StateStore + Send + Sync>))
    });
    let view = GremlinView::from(ID).unwrap();
    assert!(view.active_invocations().is_empty());
    assert!(store.publish_blob_if_absent(FINISHED_MARKER, b"").unwrap());
    assert_eq!(
        view.active_invocations(),
        vec![ActiveInvocation {
            stage_run_id: "run".into(),
            stage: "test".into(),
            stage_type: "exec".into(),
        }]
    );
    assert_eq!(view.status_view().status, "orphan");
    let fresh = GremlinView::from(ID).unwrap().status_view();
    assert_eq!(fresh.status, "running");
    let displays = [
        store.state_uri_display(),
        store.artifact_uri_display(),
        store.blob_uri_display(RUN_LOG_BLOB),
    ];
    assert!(displays.iter().all(|display| !display.is_empty()));
    assert_ne!(displays[0], displays[1]);
    assert_ne!(displays[0], displays[2]);
    assert_ne!(displays[1], displays[2]);
    assert_eq!(fresh.state_dir, PathBuf::from(&displays[0]));
    assert_eq!(fresh.artifact_dir(), PathBuf::from(&displays[1]));
    assert_eq!(fresh.log_file(), PathBuf::from(&displays[2]));
    for output in [fresh.common_json(), fresh.info_json()] {
        assert_eq!(output["state_dir"], displays[0]);
        assert_eq!(output["artifact_dir"], displays[1]);
    }
    assert_eq!(fresh.info_json()["log_file"], displays[2]);
}

#[test]
fn usage_reads_all_six_counts_for_persisted_and_live_status() {
    let tree = json!({
        "token_usage": {
            "prompt_tokens": 101, "completion_tokens": 52, "reasoning_tokens": 23,
            "cached_input_tokens": 74, "cache_creation_input_tokens": 35, "turns": 6
        },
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
    };
    for view in [
        GremlinStatus::project(
            "usage",
            tree,
            "state:fixture".into(),
            "artifacts:fixture".into(),
            "blob:fixture-log".into(),
            "done".into(),
        ),
        GremlinStatus::live(
            "usage",
            tree,
            "state:live".into(),
            "artifacts:live".into(),
            "blob:live-log".into(),
            None,
        ),
    ] {
        assert_eq!(view.usage, expected);
    }
}

#[test]
fn usage_leaves_missing_reasoning_unknown() {
    let tree = json!({"token_usage": {"prompt_tokens": 0, "completion_tokens": 12}});
    let view = GremlinStatus::project(
        "usage",
        tree.as_object().unwrap(),
        "state:fixture".into(),
        "artifacts:fixture".into(),
        "blob:fixture-log".into(),
        "done".into(),
    );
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
        let tree = json!({"token_usage": raw});
        let view = GremlinStatus::project(
            "usage",
            tree.as_object().unwrap(),
            "state:fixture".into(),
            "artifacts:fixture".into(),
            "blob:fixture-log".into(),
            "done".into(),
        );
        assert_eq!(view.usage, RunUsage::default());
    }
    let tree = Map::new();
    assert_eq!(
        GremlinStatus::project(
            "usage",
            &tree,
            "state:fixture".into(),
            "artifacts:fixture".into(),
            "blob:fixture-log".into(),
            "done".into()
        )
        .usage,
        RunUsage::default()
    );
}

#[test]
fn status_view_is_typed_and_preserves_output_keys() {
    let _sandbox = Sandbox::new();
    let store = create(
        "gr-status",
        json!({"definition_path": "/gone/pipeline.json", "project_root": "/project", "workdir": "/work", "exit_code": 7, "pid": 123, "ended_at": "end", "attempt": "0002", "token_usage": {"prompt_tokens": 5}}),
    );
    std::fs::write(store.root_dir().join(state::contracts::FINISHED_MARKER), "").unwrap();
    let view = GremlinView::from("gr-status").unwrap().status_view();
    assert_eq!(view.status, "running");
    assert_eq!(list_runs()[0].view.status, "running");
    assert_eq!(view.common_json()["status"], "running");
    assert_eq!(view.definition, "pipeline");
    assert_eq!(view.exit_code(), Some(7));
    assert_eq!(view.pid(), Some(123));
    assert_eq!(view.ended_at(), Some("end"));
    assert_eq!(view.artifact_dir(), store.root_dir().join("artifacts"));
    assert_eq!(view.log_file(), store.root_dir().join("log"));
    assert_eq!(
        view.info_json()["log_file"],
        view.log_file().to_string_lossy().as_ref()
    );
    let common = view.common_json();
    assert_eq!(common.len(), 16);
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
    assert_eq!(view.info_json().len(), 18);
    assert_eq!(view.info_json()["bail_info"], Value::Null);
    {
        let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert("status".into(), json!("done"));
        candidate.insert("exit_code".into(), json!(7));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &bytes)
                .expect("replace fixture checkpoint"),
            crate::executor::state::contracts::CheckpointWrite::Applied,
        );
    }
    std::fs::write(store.root_dir().join("finished"), b"").unwrap();
    let terminal = GremlinView::from("gr-status").unwrap().status_view();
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
            std::fs::write(store.root_dir().join(state::contracts::FINISHED_MARKER), "").unwrap();
        }
        let before = store.state_tree();
        assert_eq!(
            GremlinView::from(&id).unwrap().status_view().status,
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
    let mut child = std::process::Command::new("sh")
        .args(["-c", "exit 0"])
        .spawn()
        .unwrap();
    let dead_pid = child.id();
    child.wait().unwrap();
    let store = create("gr-marker-error", json!({"pid": dead_pid}));
    let marker = store.root_dir().join(state::contracts::FINISHED_MARKER);
    std::os::unix::fs::symlink(state::contracts::FINISHED_MARKER, &marker).unwrap();
    assert!(marker.try_exists().is_err());
    assert_eq!(
        GremlinView::from("gr-marker-error")
            .unwrap()
            .status_view()
            .status,
        "running"
    );
    assert_eq!(list_runs()[0].view.status, "running");
}

#[test]
fn definition_bytes_revision_is_authoritative() {
    let _sandbox = Sandbox::new();
    let store = create("gr-definition", json!({}));
    let gremlin = GremlinView::from("gr-definition").unwrap();
    let committed = br#"{"stages":[]}"#;
    crate::executor::gremlin::publication::initialize(&store, committed).unwrap();
    std::fs::write(store.root_dir().join("definition.json"), b"stale").unwrap();
    assert_eq!(gremlin.definition_bytes().unwrap(), committed);
    for revision in [Value::Null, json!(42), json!("missing"), json!("")] {
        {
            let snapshot = store.read_checkpoint().expect("read fixture checkpoint");
            let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
            candidate.insert("definition_revision".into(), revision);
            let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
            assert_eq!(
                store
                    .replace_checkpoint(snapshot.version(), &bytes)
                    .expect("replace fixture checkpoint"),
                crate::executor::state::contracts::CheckpointWrite::Applied,
            );
        }
        assert!(gremlin.definition_bytes().is_err());
    }
}

#[tokio::test]
async fn definition_snapshot_reads_saved_sequence_without_loading_runtime() {
    use crate::definition::{ExecutorStage, GremlinDefinition};

    let _sandbox = Sandbox::new();
    let store = create("gr-snapshot", json!({}));
    let saved = json!({
        "name": "saved", "default_model": "openai/true",
        "stages": [
            {"name": "inspect", "type": "sequence", "body": [
                {"name": "plan", "type": "exec", "options": {"cmds": ["true"]}},
                {"name": "investigate", "type": "exec", "options": {"cmds": ["true"]}}
            ]},
            {"name": "publish", "type": "exec", "options": {"cmds": ["true"]}}
        ]
    });
    crate::executor::gremlin::publication::initialize(&store, &serde_json::to_vec(&saved).unwrap())
        .unwrap();
    std::fs::write(store.root_dir().join("definition.json"), b"stale").unwrap();
    let gremlin = GremlinView::from("gr-snapshot").unwrap();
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
    crate::executor::gremlin::publication::initialize(&store, b"not a definition").unwrap();
    let gremlin = GremlinView::from("gr-corrupt-snapshot").unwrap();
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
    {
        let (error, persisted) = (
            DefinitionReadError::Revision("missing".into()),
            "failed to read definition revision: missing",
        );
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
    for (id, contents, closed) in [
        ("gr-closed", r#"{"id":"gr-closed"}"#, true),
        ("gr-empty", "{}", false),
        ("gr-corrupt", "not json", false),
    ] {
        let old = create(id, json!({}));
        let winner = old.root_dir().with_file_name(format!("{id}-0002"));
        std::fs::create_dir_all(&winner).unwrap();
        std::fs::write(winner.join("state.json"), contents).unwrap();
        if closed {
            std::fs::write(winner.join("closed"), "").unwrap();
        }
    }
    let runs = list_runs();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].view.stage, "new");
    assert_eq!(runs[0].view.status, "running");
    assert_eq!(runs[0].view.state_dir, latest);
    assert_eq!(runs[0].launch_cmd, "gremlins launch test");
    assert_eq!(runs[0].root_stage, "new");

    create("gr-z-early", json!({"started_at": "2025"}));
    create("gr-a-early", json!({"started_at": "2025"}));
    assert_eq!(
        list_runs()
            .iter()
            .map(|run| run.view.id.as_str())
            .collect::<Vec<_>>(),
        ["gr-a-early", "gr-z-early", "gr-list"]
    );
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
        assert_eq!(runs[0].root_stage, "pipeline");
        assert_eq!(runs[0].view.info_json()["stage"], "work");
        assert_eq!(std::fs::read(&path).unwrap(), before);

        let info = GremlinView::from(id).unwrap().status_view().info_json();
        assert_eq!(info["status"], "running");
        assert_eq!(info["stage"], "work");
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
        let view = GremlinStatus::project(
            "gr-test",
            recorded.as_object().unwrap(),
            "state:fixture".into(),
            "artifacts:fixture".into(),
            "blob:fixture-log".into(),
            "done".into(),
        );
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
        let view = GremlinStatus::project(
            "gr-test",
            recorded.as_object().unwrap(),
            "state:fixture".into(),
            "artifacts:fixture".into(),
            "blob:fixture-log".into(),
            "done".into(),
        );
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
        let view = GremlinStatus::project(
            "gr-display",
            tree.as_object().unwrap(),
            "state:fixture".into(),
            "artifacts:fixture".into(),
            "blob:fixture-log".into(),
            "done".into(),
        );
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
    let view = GremlinStatus::live(
        "gr-live",
        tree,
        PathBuf::from("/state"),
        PathBuf::from("/independent-artifacts"),
        PathBuf::from("/independent-log"),
        Some(bail.clone()),
    );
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
    assert_eq!(view.common_json()["artifact_dir"], "/independent-artifacts");
    assert_eq!(view.info_json()["log_file"], "/independent-log");
    assert_eq!(view.recorded.len(), 3);
    for key in ["ended_at", "exit_code", "pid"] {
        assert_eq!(view.recorded[key], tree[key]);
    }
    assert!(GremlinStatus::live(
        "gr-live",
        tree,
        "state:live".into(),
        "artifacts:live".into(),
        "blob:live-log".into(),
        None
    )
    .bail_info
    .is_none());
}

#[test]
fn typed_accessors_accept_numeric_boundaries_without_coercion() {
    for code in [i32::MIN, 0, i32::MAX] {
        for pid in [0, u32::MAX] {
            let tree = json!({"exit_code": code, "pid": pid, "ended_at": ""});
            let view = GremlinStatus::project(
                "gr-bounds",
                tree.as_object().unwrap(),
                "state:fixture".into(),
                "artifacts:fixture".into(),
                "blob:fixture-log".into(),
                "done".into(),
            );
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
    let state_dir = std::ffi::OsString::from_vec(b"/tmp/\xff".to_vec()).into();
    let artifact_dir: PathBuf = std::ffi::OsString::from_vec(b"/artifacts/\xfe".to_vec()).into();
    let log_file: PathBuf = std::ffi::OsString::from_vec(b"/logs/\xfd".to_vec()).into();
    let view = GremlinStatus::project(
        "gr-test",
        &Map::new(),
        state_dir,
        artifact_dir.clone(),
        log_file.clone(),
        "done".into(),
    );
    assert_eq!(view.artifact_dir(), artifact_dir);
    assert_eq!(view.log_file(), log_file);
    assert_eq!(view.common_json()["state_dir"], "/tmp/\u{fffd}");
    assert_eq!(view.common_json()["artifact_dir"], "/artifacts/\u{fffd}");
    assert_eq!(view.info_json()["log_file"], "/logs/\u{fffd}");
}
