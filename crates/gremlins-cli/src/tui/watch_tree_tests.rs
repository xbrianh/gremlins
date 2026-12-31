use super::*;
use gremlins::{definition::StaticDefinition, executor::gremlin::GremlinView};
use ratatui::backend::TestBackend;
use serde_json::{json, Value};
use std::{fs, process::Command, time::Duration};
use tokio::{io::BufReader, net::UnixListener};

type TestArea = LiveArea<TestBackend>;

fn definition_bytes() -> Vec<u8> {
    serde_json::to_vec(&json!({
        "name":"saved", "default_model":"openai/true",
        "stages":[
            {"name":"inspect", "type":"sequence", "body":[
                {"name":"plan", "type":"exec", "options":{"cmds":["true"]}},
                {"name":"investigate", "type":"exec", "options":{"cmds":["true"]}}
            ]},
            {"name":"publish", "type":"agent", "options":{"prompt":"Publish"}}
        ]
    }))
    .unwrap()
}

fn fixture() -> (App, TestArea) {
    let mut app = App::new("test-project".to_owned());
    app.on_run_started("run".into(), "saved".into(), String::new());
    app.on_run_started("other".into(), "saved".into(), String::new());
    app.show_runs();
    app.watch_selection = Some("run".into());
    app.watch_following = Some("run".into());
    app.watch_tree = Some(stage_tree::StageTree::new("run".into()));
    let mut live = LiveArea::with_backend(TestBackend::new(120, 40), 120, 40);
    live.show_runs();
    (app, live)
}

fn rendered(app: &App, live: &mut TestArea) -> String {
    screen_app::compose(live, app, None).unwrap();
    live.backend()
        .buffer()
        .content
        .iter()
        .map(|cell| cell.symbol())
        .collect()
}

fn frame(stage: &str, event: Value) -> Value {
    json!({"ts":1,"seq":1,"corr_id":format!("r:run:s:{stage}:x:inv:y:exec"),"event":event})
}

#[test]
fn down_moves_stage_cursor_only_while_following_and_live_records_do_not_feed_stream() {
    let (mut app, mut live) = fixture();
    app.watch_tree
        .as_mut()
        .unwrap()
        .load(&StaticDefinition::from_expanded_bytes(&definition_bytes()).unwrap());
    app.watch_cursor_move(1); // Down dispatches to the stage cursor.
    assert_eq!(app.watch_selection.as_deref(), Some("run"));
    assert_eq!(
        app.watch_tree.as_ref().unwrap().cursor,
        stage_tree::RowKey::Stage("inspect".into())
    );
    let boundary = frame(
        "publish",
        json!({"type":"stage_boundary","stage":"publish","stage_run_id":"inv","stage_type":"exec","active":true}),
    );
    apply_watch_frame(&mut app, &mut live, &boundary, 7, &Some(7));
    assert_eq!(
        app.watch_tree.as_ref().unwrap().cursor,
        stage_tree::RowKey::Stage("inspect".into())
    );
    assert_eq!(
        app.watch_tree.as_ref().unwrap().current_stage(),
        Some("publish")
    );
    let output = frame(
        "publish",
        json!({"type":"stream_chunk","text":"publish output outside cursor\n"}),
    );
    apply_watch_frame(&mut app, &mut live, &output, 7, &Some(7));
    let before = rendered(&app, &mut live);
    assert!(
        !before.contains("publish output outside cursor"),
        "{before}"
    );
    apply_watch_frame(
        &mut app,
        &mut live,
        &json!({"type":"lagged","message":"display fell behind"}),
        7,
        &Some(7),
    );
    assert!(rendered(&app, &mut live).contains("[lagged: display fell behind]"));
    app.watch_cursor_move(1);
    let after = rendered(&app, &mut live);
    assert!(!after.contains("publish output outside cursor"), "{after}");
    assert_eq!(app.watch_selection.as_deref(), Some("run"));
    app.watch_following = None;
    app.watch_tree = None;
    let ids = app.watch_ids();
    app.watch_selection = Some(ids[0].clone());
    app.watch_cursor_move(1);
    assert_eq!(app.watch_selection.as_ref(), Some(&ids[1]));
}

fn sequence_definition() -> StaticDefinition {
    StaticDefinition::from_expanded_bytes(
        &serde_json::to_vec(&json!({
            "name":"saved", "default_model":"openai/true", "stages":[
                {"name":"verify-chunk", "type":"sequence", "body":[
                    {"name":"cmd", "type":"exec", "options":{"cmds":["true"]}}
                ]}
            ]
        }))
        .unwrap(),
    )
    .unwrap()
}

fn sequence_boundary(path: &str, id: &str, active: bool, seconds: u64) -> Value {
    json!({"ts":seconds * 1000, "seq":seconds,
        "corr_id":format!("r:run:s:{path}:x:{id}"),
        "event":{"type":"stage_boundary", "stage":path, "stage_run_id":id,
            "stage_type":if path == "verify-chunk" { "sequence" } else { "exec" }, "active":active}})
}

fn sequence_lines(app: &App, live: &mut TestArea) -> Vec<String> {
    screen_app::compose(live, app, None).unwrap();
    live.backend()
        .buffer()
        .content
        .chunks(120)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .skip_while(|line| !line.contains('◷'))
        .skip(1)
        .take(app.watch_tree.as_ref().unwrap().rows.len())
        .collect()
}

#[test]
fn saved_sequence_repeated_execs_match_before_after_load_and_reconnect() {
    use stage_tree::{RowKey, StageTree, Status};
    let execution = |id: &str| RowKey::Execution {
        path: "verify-chunk.cmd".into(),
        stage_run_id: id.into(),
    };
    let base = chrono::Utc::now().timestamp() - 20;
    let mut events = [
        sequence_boundary("verify-chunk", "sequence", true, 1),
        sequence_boundary("verify-chunk.cmd", "first", true, 2),
        sequence_boundary("verify-chunk.cmd", "second", true, 4),
        sequence_boundary("verify-chunk.cmd", "second", false, 7),
        sequence_boundary("verify-chunk.cmd", "first", false, 10),
        sequence_boundary("verify-chunk", "sequence", false, 12),
    ];
    for event in &mut events {
        event["ts"] = json!(base * 1000 + event["ts"].as_i64().unwrap());
    }
    let mut snapshots = Vec::new();
    for preload in [false, true] {
        let (mut app, mut live) = fixture();
        let mut history = StageTree::new("run".into());
        history.load(&sequence_definition());
        if !preload {
            app.apply_watch_definition(
                true,
                "run",
                Ok(Box::new(sequence_definition())),
                Default::default(),
            );
        }
        let mut transitions = Vec::new();
        for (index, event) in events.iter().enumerate() {
            app.observe_lifecycle_frame(event);
            apply_watch_frame(&mut app, &mut live, event, 7, &Some(7));
            history.observe(event);
            if preload && index == 2 {
                assert_eq!(app.watch_tree.as_ref().unwrap().rows.len(), 1);
                assert_eq!(app.watch_tree.as_ref().unwrap().cursor, RowKey::Root);
                assert_eq!(app.watch_target(), Some(Target::from_run("run")));
                app.apply_watch_definition(
                    true,
                    "run",
                    Ok(Box::new(sequence_definition())),
                    store_queries::WatchHistory {
                        tries: None,
                        statuses: history.statuses(),
                    },
                );
            }
            if preload && index < 2 {
                continue;
            }
            let tree = app.watch_tree.as_ref().unwrap();
            let mut expected = vec![
                (RowKey::Root, 0),
                (RowKey::Stage("verify-chunk".into()), 1),
                (RowKey::Stage("verify-chunk.cmd".into()), 2),
            ];
            if index >= 2 {
                expected.extend([(execution("first"), 3), (execution("second"), 3)]);
            }
            assert_eq!(
                tree.rows
                    .iter()
                    .map(|r| (r.key.clone(), r.depth))
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(
                tree.cursor,
                if index >= 3 {
                    execution("first")
                } else {
                    RowKey::Root
                }
            );
            assert_eq!(
                tree.rows[1].status,
                if index == 5 {
                    Status::Done
                } else {
                    Status::Running
                }
            );
            assert_eq!(
                tree.rows[2].status,
                if index >= 3 {
                    Status::Done
                } else if index >= 1 {
                    Status::Running
                } else {
                    Status::Pending
                }
            );
            let before_render = chrono::Utc::now().timestamp() - base;
            let lines = sequence_lines(&app, &mut live);
            let after_render = chrono::Utc::now().timestamp() - base;
            let assert_duration = |row: usize, start: i64, end: Option<i64>| {
                let ends = end.map_or(before_render..=after_render, |end| end..=end);
                assert!(
                    ends.into_iter().any(|end| lines[row]
                        .split_whitespace()
                        .any(|cell| cell == format!("{}s", end - start))),
                    "{}",
                    lines[row]
                );
            };
            assert_duration(1, 1, (index == 5).then_some(12));
            if index < 2 {
                if index == 0 {
                    assert!(lines[2].split_whitespace().any(|cell| cell == "-"));
                } else {
                    assert_duration(2, 2, None);
                }
            }
            if index >= 2 {
                transitions.push(tree.rows.clone());
                assert_eq!(
                    tree.rows[3].status,
                    if index >= 4 {
                        Status::Done
                    } else {
                        Status::Running
                    }
                );
                assert_eq!(
                    tree.rows[4].status,
                    if index >= 3 {
                        Status::Done
                    } else {
                        Status::Running
                    }
                );
                assert_duration(3, 2, (index >= 4).then_some(10));
                assert_duration(4, 4, (index >= 3).then_some(7));
                app.watch_tree.as_mut().unwrap().cursor = execution("first");
                assert_eq!(
                    app.watch_target(),
                    Some(Target::invocation("run", "verify-chunk.cmd", "first"))
                );
            }
        }
        let before = app.watch_tree.as_ref().unwrap().rows.clone();
        apply_watch_frame(
            &mut app,
            &mut live,
            &json!({"type":"reconnected"}),
            7,
            &Some(7),
        );
        let generation = app.watch_tree.as_mut().unwrap().take_refresh().unwrap();
        app.apply_watch_boundaries(true, "run", generation, Ok(history.statuses()));
        assert_eq!(app.watch_tree.as_ref().unwrap().rows, before);
        assert_eq!(app.watch_tree.as_ref().unwrap().cursor, execution("first"));
        for id in ["first", "second"] {
            app.watch_tree.as_mut().unwrap().cursor = execution(id);
            assert_eq!(
                app.watch_target(),
                Some(Target::invocation("run", "verify-chunk.cmd", id))
            );
        }
        app.watch_tree.as_mut().unwrap().cursor = RowKey::Stage("verify-chunk.cmd".into());
        assert_eq!(app.watch_target(), None);
        app.watch_tree.as_mut().unwrap().cursor = RowKey::Stage("verify-chunk".into());
        assert_eq!(app.watch_target(), None);
        snapshots.push((
            transitions,
            app.watch_tree.as_ref().unwrap().rows.clone(),
            sequence_lines(&app, &mut live)
                .into_iter()
                .skip(1)
                .collect::<Vec<_>>(),
        ));
    }
    assert_eq!(snapshots[0], snapshots[1]);
}

#[test]
fn saved_definition_and_store_result_ownership() {
    const CHILD: &str = "GREMLINS_WATCH_TREE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let root = tempfile::tempdir().unwrap();
        let completed = root.path().join("completed");
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tui::watch_tree_tests::saved_definition_and_store_result_ownership",
                "--nocapture",
            ])
            .env(CHILD, &completed)
            .env("GREMLINS_SANDBOX_ROOT", root.path())
            .output()
            .unwrap();
        assert!(
            output.status.success() && completed.is_file(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        tokio::time::timeout(Duration::from_secs(10), store_results())
            .await
            .unwrap();
    });
    fs::write(std::env::var_os(CHILD).unwrap(), b"completed").unwrap();
}

async fn session() -> (Arc<DaemonSession>, tokio::task::JoinHandle<()>) {
    use gremlins::executor::socket;
    let root = gremlins::config::state_root();
    let control = UnixListener::bind(socket::socket_path(&root)).unwrap();
    let listener = UnixListener::bind(socket::session_socket_path(&root, "tree-owner")).unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = control.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let version = socket::read_json_line(&mut reader).await.unwrap().unwrap();
        assert_eq!(version["op"], "version");
        socket::write_json_line(reader.get_mut(), &json!({"version":gremlins::VERSION}))
            .await
            .unwrap();
        let create = socket::read_json_line(&mut reader).await.unwrap().unwrap();
        socket::write_json_line(reader.get_mut(), &json!({"type":"session_created","req_id":create["req_id"],"session_id":"tree-owner","chat_run_id":"reserved"})).await.unwrap();
        let (_stream, _) = listener.accept().await.unwrap();
        std::future::pending::<()>().await;
    });
    (
        Arc::new(DaemonSession::connect(false).await.unwrap()),
        server,
    )
}

async fn store_results() {
    gremlins::config::init_global().unwrap();
    let definition = StaticDefinition::from_expanded_bytes(&definition_bytes()).unwrap();
    gremlins::store_test_support::persist_saved_watch_tree(&definition);
    GremlinView::from("gr-tree")
        .await
        .unwrap()
        .definition_snapshot()
        .await
        .unwrap();
    let (session, server) = session().await;
    let (mut app, mut live) = fixture();
    app.on_run_started("gr-tree".into(), "saved".into(), String::new());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut seeds = watch_seed::WatchSeeds::default();
    let mut follow = WatchFollow::default();
    let mut apply = |app: &mut App, live: &mut TestArea, follow: &mut WatchFollow, event| {
        handle_store_result(
            event,
            app,
            live,
            &session,
            follow,
            &tx,
            &mut store_queries::StatusReads::default(),
            &mut seeds,
        );
    };
    start_watch_follow(
        &mut app,
        &mut live,
        &session,
        "gr-tree".into(),
        &mut follow,
        &tx,
    )
    .await;
    let held = rx.recv().await.unwrap();
    let store_queries::ResultEvent::WatchDefinition {
        subscription,
        ref id,
        ref definition,
        ..
    } = held
    else {
        panic!("expected definition result");
    };
    assert_eq!(id, "gr-tree");
    assert!(definition.is_ok());
    assert_eq!(follow.live_id(), Some(subscription));
    // Transport completion must not discard the outstanding successful read.
    follow.complete(subscription);
    assert_eq!(follow.live_id(), None);
    apply(&mut app, &mut live, &mut follow, held);
    assert!(app.watch_follow_error.is_none());
    assert_eq!(
        app.watch_tree
            .as_ref()
            .unwrap()
            .rows
            .iter()
            .map(|row| (row.path.as_str(), row.depth))
            .collect::<Vec<_>>(),
        [
            ("", 0),
            ("inspect", 1),
            ("inspect.plan", 2),
            ("inspect.investigate", 2),
            ("publish", 1)
        ]
    );
    for transition in ["close", "switch", "reopen"] {
        start_watch_follow(
            &mut app,
            &mut live,
            &session,
            "gr-tree".into(),
            &mut follow,
            &tx,
        )
        .await;
        let held = rx.recv().await.unwrap();
        let store_queries::ResultEvent::WatchDefinition {
            subscription,
            ref id,
            ref definition,
            ..
        } = held
        else {
            panic!("expected definition result");
        };
        assert_eq!(id, "gr-tree");
        assert!(definition.is_ok());
        let stale_error = store_queries::ResultEvent::WatchDefinition {
            subscription,
            id: id.clone(),
            definition: Err("stale error".into()),
            history: Default::default(),
        };
        if transition == "close" {
            close_watch_follow(&mut app, &mut live, &session, &mut follow);
            assert_eq!(follow.live_id(), None);
            assert!(app.watch_following.is_none());
            assert!(app.watch_tree.is_none());
        } else {
            let next = if transition == "switch" {
                "other"
            } else {
                "gr-tree"
            };
            start_watch_follow(&mut app, &mut live, &session, next.into(), &mut follow, &tx).await;
            // Hold the new owner's result too, leaving its tree unloaded.
            let current = rx.recv().await.unwrap();
            let store_queries::ResultEvent::WatchDefinition {
                subscription: current_subscription,
                id: current_id,
                ..
            } = current
            else {
                panic!("expected definition result");
            };
            assert_ne!(subscription, current_subscription);
            assert_eq!(current_id, next);
            assert_eq!(follow.live_id(), Some(current_subscription));
            assert_eq!(app.watch_following.as_deref(), Some(next));
        }
        for event in [held, stale_error] {
            apply(&mut app, &mut live, &mut follow, event);
            assert!(app.watch_follow_error.is_none(), "{transition}");
            assert!(!rendered(&app, &mut live).contains("stale error"));
            if transition == "close" {
                assert!(app.watch_tree.is_none());
            } else {
                assert_eq!(app.watch_tree.as_ref().unwrap().rows.len(), 1);
            }
        }
    }
    gremlins::store_test_support::corrupt_saved_watch_tree();
    let error = GremlinView::from("gr-tree")
        .await
        .unwrap()
        .definition_snapshot()
        .await
        .unwrap_err()
        .to_string();
    start_watch_follow(
        &mut app,
        &mut live,
        &session,
        "gr-tree".into(),
        &mut follow,
        &tx,
    )
    .await;
    let current = rx.recv().await.unwrap();
    let store_queries::ResultEvent::WatchDefinition {
        subscription,
        ref id,
        ref definition,
        ..
    } = current
    else {
        panic!("expected definition result");
    };
    assert_eq!(id, "gr-tree");
    assert_eq!(follow.live_id(), Some(subscription));
    assert_eq!(definition.as_ref().unwrap_err(), &error);
    apply(&mut app, &mut live, &mut follow, current);
    assert_eq!(app.watch_tree.as_ref().unwrap().rows.len(), 1);
    assert_eq!(app.watch_follow_error.as_deref(), Some(error.as_str()));
    assert!(rendered(&app, &mut live).contains("disconnected:"));
    session.close().await;
    server.abort();
}

#[test]
fn failed_tries_refresh_preserves_loaded_metadata_without_retry() {
    const CHILD: &str = "GREMLINS_TRIES_REFRESH_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let root = tempfile::tempdir().unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tui::watch_tree_tests::failed_tries_refresh_preserves_loaded_metadata_without_retry", "--nocapture"])
            .env(CHILD, "1")
            .env("GREMLINS_SANDBOX_ROOT", root.path())
            .output().unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(failed_tries_refresh());
}

async fn failed_tries_refresh() {
    gremlins::config::init_global().unwrap();
    let definition = StaticDefinition::from_expanded_bytes(
        &serde_json::to_vec(&json!({
            "name":"saved", "default_model":"openai/true", "stages":[
                {"name":"a", "type":"sequence", "body":[
                    {"name":"fork", "type":"parallel", "body":[
                        {"name":"x", "type":"exec", "options":{"cmds":["true"]}}]}]},
                {"name":"b", "type":"sequence", "body":[
                    {"name":"fork", "type":"parallel", "body":[
                        {"name":"y", "type":"exec", "options":{"cmds":["true"]}}]}]}
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    let (mut app, mut live) = fixture();
    app.apply_watch_definition(
        true,
        "run",
        Ok(Box::new(definition)),
        store_queries::WatchHistory {
            tries: Some(vec![
                gremlins::executor::gremlin::ParallelTry {
                    path: vec!["a".into(), "fork".into()],
                    group: "fork".into(),
                    ordinal: 1,
                },
                gremlins::executor::gremlin::ParallelTry {
                    path: vec!["b".into(), "fork".into()],
                    group: "fork".into(),
                    ordinal: 2,
                },
            ]),
            ..Default::default()
        },
    );
    let boundary = |run: &str| {
        json!({"ts":1,"seq":1,
            "corr_id":format!("r:{run}:s:x:x:inv:y:exec"),
            "event":{"type":"stage_boundary","stage":"x","stage_run_id":"inv","stage_type":"exec","active":true}})
    };
    let mut follow = WatchFollow::default();
    follow.install(7, Target::from_run("run"));
    let tree = app.watch_tree.as_mut().unwrap();
    tree.observe(&boundary("run.fork.3.unknown"));
    let (tx, mut rx) = mpsc::unbounded_channel();
    dispatch_watch_store_reads(&mut app, &mut follow, &tx);
    let (subscription, id, result) = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event = rx.recv().await.expect("store result channel closed");
            if let store_queries::ResultEvent::WatchTries {
                subscription,
                id,
                result,
            } = event
            {
                break (subscription, id, result);
            }
        }
    })
    .await
    .expect("tries refresh timed out");
    assert_eq!(subscription, 7);
    assert_eq!(id, "run");
    assert!(result.is_err());
    app.apply_watch_tries(true, &id, result);
    let tree = app.watch_tree.as_mut().unwrap();
    tree.observe(&boundary("run.fork.2.y"));
    assert!(tree.rows.iter().any(|row| row.path == "run.fork.2.y"));
    tree.observe(&boundary("run.fork.3.unknown"));
    dispatch_watch_store_reads(&mut app, &mut follow, &tx);
    drop(tx);
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
    {
        assert!(!matches!(
            event,
            store_queries::ResultEvent::WatchTries { .. }
        ));
    }
    assert!(rendered(&app, &mut live).contains(
        app.watch_follow_error
            .as_deref()
            .expect("visible tries read error")
    ));
}
