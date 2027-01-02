use super::*;
use crate::executor::gremlin::history;
use crate::executor::gremlin::GremlinView;
use crate::executor::store_fixtures::QueryDiskEvidence;
use crate::test_support::Sandbox;
use gremlins_state::contracts::StateStore;
use serde_json::json;

async fn create(id: &str, extra: Value) -> (Box<dyn StateStore>, QueryDiskEvidence) {
    let mut tree =
        json!({"id": id, "status": "running", "kind": "test", "started_at": "2026-01-01"})
            .as_object()
            .unwrap()
            .clone();
    tree.extend(extra.as_object().unwrap().clone());
    crate::executor::store_fixtures::status_query_fixture(id, &tree).await
}

async fn finish(store: &dyn StateStore) {
    let snapshot = store.read_checkpoint().await.unwrap();
    let mut tree = snapshot.decode_object().unwrap();
    tree.insert("finished".into(), json!(true));
    store
        .replace_checkpoint(
            snapshot.version().clone(),
            serde_json::to_vec(&tree).unwrap(),
            &super::super::checkpoint_summary(&tree),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn active_invocations_skip_malformed_entries_and_sort_read_only_after_reopening() {
    let _sandbox = Sandbox::new();
    let (store, _evidence) = create(
        "gr-active-sort",
        json!({
            "definition_path": "/missing/pipeline.json",
            "active_invocations": {
                "a": {"stage": "zebra", "stage_type": "exec"},
                "z": {"stage": "alpha", "stage_type": "agent"},
                "b": {"stage": "middle", "stage_type": "exec"},
            }
        }),
    )
    .await;
    let before = history::materialize(store.as_ref()).await.unwrap();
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
        let gremlin = GremlinView::from("gr-active-sort").await.unwrap();
        assert_eq!(gremlin.active_invocations().await.unwrap(), expected);
        assert_eq!(history::materialize(store.as_ref()).await.unwrap(), before);
    }
    let gremlin = GremlinView::from("gr-active-sort").await.unwrap();
    assert_eq!(gremlin.active_invocations().await.unwrap(), expected);
    {
        let snapshot = store
            .read_checkpoint()
            .await
            .expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert("status".into(), json!("done"));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(
                    snapshot.version().clone(),
                    bytes.to_vec(),
                    &super::super::checkpoint_summary(&candidate)
                )
                .await
                .expect("replace fixture checkpoint"),
            gremlins_state::contracts::CheckpointWrite::Applied,
        );
    }
    assert!(gremlin.active_invocations().await.unwrap().is_empty());
}

#[tokio::test]
async fn active_invocations_filter_terminal_and_orphan_status() {
    let _sandbox = Sandbox::new();
    let mut child = std::process::Command::new("sh")
        .args(["-c", "exit 0"])
        .spawn()
        .unwrap();
    let dead_pid = child.id();
    child.wait().unwrap();
    for (index, (status, pid, finished, visible)) in [
        ("running", Value::Null, false, true),
        ("done", Value::Null, true, false),
        ("failed", Value::Null, false, false),
        ("stopped", Value::Null, false, false),
        ("", Value::Null, false, false),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("gr-active-status-{index}");
        let (store, _evidence) = create(
            &id,
            json!({
                "status": status, "pid": pid,
                "active_invocations": {"run": {"stage": "test", "stage_type": "exec"}}
            }),
        )
        .await;
        if finished {
            finish(store.as_ref()).await;
        }
        let before = history::materialize(store.as_ref()).await.unwrap();
        let gremlin = GremlinView::from(&id).await.unwrap();
        assert_eq!(
            gremlin.active_invocations().await.unwrap().len(),
            usize::from(visible),
            "{id}"
        );
        assert_eq!(history::materialize(store.as_ref()).await.unwrap(), before);
    }

    let id = format!("gr-active-persisted-{}", uuid::Uuid::new_v4().simple());
    let id = id.as_str();
    let store = crate::executor::gremlin::persistent_fixture(id, &serde_json::Map::new()).await;
    let empty = store.read_checkpoint().await.unwrap();
    let checkpoint = json!({
        "id": id, "status": "running", "pid": dead_pid,
        "active_invocations": {"run": {"stage": "test", "stage_type": "exec"}}
    });
    store
        .replace_checkpoint(
            empty.version().clone(),
            serde_json::to_vec(&checkpoint).unwrap(),
            &super::super::checkpoint_summary(checkpoint.as_object().unwrap()),
        )
        .await
        .unwrap();
    let view = GremlinView::from(id).await.unwrap();
    assert!(view.active_invocations().await.unwrap().is_empty());
    finish(store.as_ref()).await;
    assert_eq!(
        view.active_invocations().await.unwrap(),
        vec![ActiveInvocation {
            stage_run_id: "run".into(),
            stage: "test".into(),
            stage_type: "exec".into(),
        }]
    );
    let fresh = GremlinView::from(id).await.unwrap().status_view();
    let displays = [
        store.state_uri_display(),
        store.artifact_uri_display(),
        store.blob_uri_display(crate::executor::run_log::RUN_LOG),
    ];
    assert_eq!(fresh.launch_command_display(), "");
    assert_eq!(fresh.state_dir.display(), displays[0]);
    assert_eq!(fresh.artifact_dir().display(), displays[1]);
    assert_eq!(fresh.log_file().display(), displays[2]);
    for output in [fresh.common_json(), fresh.info_json()] {
        assert_eq!(output["state_dir"], displays[0]);
        assert_eq!(output["artifact_dir"], displays[1]);
    }
    assert_eq!(fresh.info_json()["log_file"], displays[2]);
}

#[tokio::test]
async fn status_view_is_typed_and_preserves_output_keys() {
    let _sandbox = Sandbox::new();
    let (store, _evidence) = create(
        "gr-status",
        json!({"definition_path": "/gone/pipeline.json", "project_root": "/project", "workdir": "/work", "exit_code": 7, "pid": 123, "ended_at": "end", "attempt": "0002", "metadata": {"cli": {"launch_cmd": "gremlins launch pipeline"}}, "token_usage": {"prompt_tokens": 5}}),
    ).await;
    finish(store.as_ref()).await;
    let view = GremlinView::from("gr-status").await.unwrap().status_view();
    assert_eq!(view.definition, "pipeline");
    assert_eq!(view.launch_command_display(), "gremlins launch pipeline");
    assert_eq!(view.project_root, std::path::Path::new("/project"));
    let RunListing::Readable(listed) = list_runs(None)
        .await
        .unwrap()
        .into_iter()
        .find(|run| run.id() == "gr-status")
        .unwrap()
    else {
        panic!("expected readable listing");
    };
    assert_eq!(listed.project_root, view.project_root);
    let log_file = view.log_file();
    assert_eq!(view.info_json()["log_file"], log_file.display());
    let common = view.common_json();
    assert!(!common.contains_key("bail_info"));
    assert_eq!(view.info_json()["bail_info"], Value::Null);
    {
        let snapshot = store
            .read_checkpoint()
            .await
            .expect("read fixture checkpoint");
        let mut candidate = snapshot.decode_object().expect("decode fixture checkpoint");
        candidate.insert("status".into(), json!("done"));
        candidate.insert("exit_code".into(), json!(7));
        let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(
                    snapshot.version().clone(),
                    bytes.to_vec(),
                    &super::super::checkpoint_summary(&candidate)
                )
                .await
                .expect("replace fixture checkpoint"),
            gremlins_state::contracts::CheckpointWrite::Applied,
        );
    }
    finish(store.as_ref()).await;
    let terminal = GremlinView::from("gr-status").await.unwrap().status_view();
    assert_eq!(terminal.status, "done");
}

#[tokio::test]
async fn persisted_status_reports_only_unfinished_abandoned_processes_as_orphan() {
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
            json!({"pid": std::process::id(), "pid_recorded_at": crate::core::clock::now_stamp()}),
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
        let (store, _evidence) = create(&id, extra).await;
        if finished {
            finish(store.as_ref()).await;
        }
        let before = history::materialize(store.as_ref()).await.unwrap();
        assert_eq!(
            GremlinView::from(&id).await.unwrap().status_view().status,
            expected,
            "{id}"
        );
        let RunListing::Readable(listing) = list_runs(None)
            .await
            .unwrap()
            .into_iter()
            .find(|run| run.id() == id)
            .unwrap()
        else {
            panic!("expected readable listing");
        };
        assert_eq!(listing.status, expected, "{id}");
        assert_eq!(history::materialize(store.as_ref()).await.unwrap(), before);
    }
}

#[tokio::test]
async fn definition_snapshot_reads_saved_sequence_without_loading_runtime() {
    use crate::definition::{ExecutorStage, GremlinDefinition};

    let _sandbox = Sandbox::new();
    let (store, _evidence) = create("gr-snapshot", json!({})).await;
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
    crate::executor::gremlin::snapshot::save(store.as_ref(), &serde_json::to_vec(&saved).unwrap())
        .await
        .unwrap();
    let gremlin = GremlinView::from("gr-snapshot").await.unwrap();
    let before = history::materialize(store.as_ref()).await.unwrap();
    let mut definition = gremlin.definition_snapshot().await.unwrap();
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
            .await
            .unwrap()
            .next_stage()
            .await
            .unwrap()
            .name(),
        "inspect"
    );
    assert_eq!(history::materialize(store.as_ref()).await.unwrap(), before);
}

#[tokio::test]
async fn definition_snapshot_rejects_corrupt_saved_bytes() {
    let _sandbox = Sandbox::new();
    let (store, _evidence) = create("gr-corrupt-snapshot", json!({})).await;
    crate::executor::gremlin::snapshot::save(store.as_ref(), b"not a definition")
        .await
        .unwrap();
    let gremlin = GremlinView::from("gr-corrupt-snapshot").await.unwrap();
    assert_eq!(
        gremlin.definition_bytes().await.unwrap(),
        b"not a definition"
    );
    let error = gremlin.definition_snapshot().await.unwrap_err();
    assert!(matches!(
        error,
        crate::executor::gremlin::DefinitionSnapshotError::Parse(_)
    ));
    assert!(error.to_string().starts_with("failed to parse definition:"));
}

#[tokio::test]
async fn unreadable_successor_prevents_fallback_to_older_view() {
    let _sandbox = Sandbox::new();
    let (_store, older) = create("gr-unreadable-successor", json!({})).await;
    older.second_sibling(b"{malformed");

    assert!(matches!(
        GremlinView::from("gr-unreadable-successor").await,
        Err(crate::executor::RunError::State(_))
    ));
}

#[tokio::test]
async fn listings_filter_project_and_closed_from_latest_summaries_without_reading_checkpoints() {
    let _sandbox = Sandbox::new();
    let namespace = super::super::namespace();
    let mut child = std::process::Command::new("sh")
        .args(["-c", "exit 0"])
        .spawn()
        .unwrap();
    let dead_pid = child.id();
    child.wait().unwrap();
    let mut obstructions = Vec::new();
    for (key, project, stage, closed, finished) in [
        ("gr-alpha-0001", "b", "old", false, false),
        ("gr-alpha-0002", "a", "latest", false, false),
        ("gr-beta-0001", "a", "old", false, false),
        ("gr-beta-0002", "b", "other", false, true),
        ("gr-closed-0001", "a", "open", false, false),
        ("gr-closed-0002", "a", "closed", true, false),
    ] {
        let (id, _) = key.rsplit_once('-').unwrap();
        let tree = json!({
            "id": id, "status": "running", "started_at": "2026-01-01",
            "project": project, "closed": closed, "finished": finished,
            "pid": dead_pid, "project_root": format!("/projects/{project}"),
            "cursor": {"name": stage, "type": "exec", "done": false},
            "metadata": {"cli": {"launch_cmd": "gremlins launch test"}},
            "token_usage": {"prompt_tokens": 5},
            "usage_revision": 7
        });
        let tree = tree.as_object().unwrap();
        namespace
            .create(key, tree, &super::super::checkpoint_summary(tree))
            .await
            .unwrap();
        let attempt = gremlins_state::RawAttempt::new(crate::config::state_root(), key);
        obstructions.push(gremlins_state::obstruct(
            &attempt,
            gremlins_state::StoredObject::Checkpoint,
        ));
    }

    namespace
        .create(
            "gr-invalid-0001",
            json!({"id": "gr-invalid"}).as_object().unwrap(),
            &Map::new(),
        )
        .await
        .unwrap();

    for (project, expected) in [
        (Some("a"), vec!["gr-alpha", "gr-invalid"]),
        (Some("b"), vec!["gr-beta", "gr-invalid"]),
        (Some("nonmatching"), vec!["gr-invalid"]),
        (None, vec!["gr-alpha", "gr-beta", "gr-invalid"]),
    ] {
        let runs = list_runs(project).await.unwrap();
        assert_eq!(
            runs.iter().map(RunListing::id).collect::<Vec<_>>(),
            expected
        );
        for run in runs {
            let status = match run {
                RunListing::Readable(status) => status,
                RunListing::Unreadable { id, error } => {
                    assert_eq!(id, "gr-invalid");
                    assert!(!error.is_empty());
                    continue;
                }
            };
            assert_eq!(status.launch_cmd, "gremlins launch test");
            assert_eq!(status.started_at, "2026-01-01");
            assert_eq!(status.ended_at, "");
            assert_eq!(status.usage.prompt_tokens, Some(5));
            assert_eq!(status.usage.revision, 7);
            let (stage, status_name) = match status.id.as_str() {
                "gr-alpha" => ("latest", "orphan"),
                "gr-beta" => ("other", "running"),
                other => panic!("unexpected readable run: {other}"),
            };
            assert_eq!(status.root_stage, stage);
            assert_eq!(status.status, status_name);
        }
    }

    let attempt = gremlins_state::RawAttempt::new(crate::config::state_root(), "gr-beta-0002");
    obstructions.push(gremlins_state::obstruct(
        &attempt,
        gremlins_state::StoredObject::Summary,
    ));
    for project in [Some("a"), Some("nonmatching"), None] {
        let runs = list_runs(project).await.unwrap();
        assert!(runs.iter().any(|run| matches!(
            run,
            RunListing::Unreadable { id, error } if id == "gr-beta" && !error.is_empty()
        )));
    }
}

#[tokio::test]
async fn listings_and_info_project_active_nested_cursor_without_writing_state() {
    let _sandbox = Sandbox::new();
    let id = "gr-nested-cursor-status";
    let (_store, evidence) = create(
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
    )
    .await;
    let before = evidence.checkpoint_bytes();
    let recorded: Value = serde_json::from_slice(&before).unwrap();
    assert_eq!(recorded["stage"], "stale-stage");
    assert_eq!(recorded["sub_stage"], "stale-sub-stage");

    for _ in 0..2 {
        let runs = list_runs(None).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].id(), id);
        let RunListing::Readable(status) = &runs[0] else {
            panic!("expected readable listing");
        };
        assert_eq!(status.id, id);
        assert_eq!(status.status, "running");
        assert_eq!(status.root_stage, "pipeline");
        assert_eq!(evidence.checkpoint_bytes(), before);

        let info = GremlinView::from(id)
            .await
            .unwrap()
            .status_view()
            .info_json();
        assert_eq!(info["status"], "running");
        assert_eq!(info["stage"], "work");
        assert_eq!(evidence.checkpoint_bytes(), before);
    }
}

#[test]
fn optional_fields_echo_recorded_json() {
    for recorded in [
        json!({}),
        json!({"pid": null, "exit_code": null, "ended_at": null}),
        json!({"pid": -1, "exit_code": "oops", "ended_at": 42}),
        json!({"pid": "123", "exit_code": i64::MIN, "ended_at": {"raw": "end"}}),
    ] {
        let view = GremlinStatus::project(
            "gr-test",
            recorded.as_object().unwrap(),
            "state:fixture".into(),
            "artifacts:fixture".into(),
            "blob:fixture-log".into(),
            "done".into(),
            None,
        );
        for output in [view.common_json(), view.info_json()] {
            for key in ["pid", "exit_code", "ended_at", "token_usage"] {
                let expected = recorded.get(key).cloned().unwrap_or(Value::Null);
                assert_eq!(output[key], expected, "{key}");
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
            None,
        );
        assert_eq!(view.pid_display(), expected);
        assert_eq!(view.exit_code_display(), expected);
        assert_eq!(view.ended_at_display(), expected);
    }
}

#[tokio::test]
async fn live_forces_running_and_preserves_snapshot_and_bail() {
    let _sandbox = Sandbox::new();
    let (store, _evidence) = create(
        "gr-live",
        json!({"status": "done", "stage": "stale", "cursor": {"name":"last","type":"exec","done":true}, "pid": "legacy", "exit_code": 7, "ended_at": "end", "attempt": "live", "unrelated": {"large": true}}),
    ).await;
    let tree = store
        .read_checkpoint()
        .await
        .unwrap()
        .decode_object()
        .unwrap();
    super::super::stage_errors::record(store.as_ref(), "other", "live bail")
        .await
        .unwrap();
    let view = GremlinStatus::live("gr-live", &tree, store.as_ref())
        .await
        .unwrap();
    assert_eq!(view.status, "running");
    assert_eq!(view.stage, "last");
    assert_eq!(view.state_dir.display(), store.state_uri_display());
    assert_eq!(view.bail_info.as_ref().unwrap()["detail"], "live bail");
    assert_eq!(view.info_json()["bail_info"]["detail"], "live bail");
    assert_eq!(view.pid_display(), "legacy");
    assert_eq!(view.common_json()["status"], "running");
    assert_eq!(
        view.common_json()["artifact_dir"],
        store.artifact_uri_display()
    );
    assert_eq!(
        view.info_json()["log_file"],
        store
            .as_ref()
            .blob_uri_display(crate::executor::run_log::RUN_LOG)
    );
    super::super::stage_errors::clear(store.as_ref(), "live")
        .await
        .unwrap();
    assert!(GremlinStatus::live("gr-live", &tree, store.as_ref())
        .await
        .unwrap()
        .bail_info
        .is_none());
}
