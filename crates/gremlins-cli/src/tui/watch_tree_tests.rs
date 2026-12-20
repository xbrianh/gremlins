use super::*;
use gremlins::{definition::StaticDefinition, executor::gremlin::Gremlin};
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
    let mut app = App::new();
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
        .load(&StaticDefinition::deserialize_owned(&definition_bytes()).unwrap());
    move_watch_cursor(&mut app, 1); // Down dispatches to the stage cursor.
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
    move_watch_cursor(&mut app, 1);
    let after = rendered(&app, &mut live);
    assert!(!after.contains("publish output outside cursor"), "{after}");
    assert_eq!(app.watch_selection.as_deref(), Some("run"));
    app.watch_following = None;
    app.watch_tree = None;
    let ids = app.watch_ids();
    app.watch_selection = Some(ids[0].clone());
    move_watch_cursor(&mut app, 1);
    assert_eq!(app.watch_selection.as_ref(), Some(&ids[1]));
}

#[test]
fn live_siblings_keep_exact_selection_and_follow_ownership() {
    use stage_tree::RowKey;
    let (mut app, mut live) = fixture();
    let selected_conversation = app.selected_target.clone();
    for source in ["run.branch.1.left", "run.branch.1.right"] {
        let mut boundary = frame(
            "review",
            json!({"type":"stage_boundary", "stage":"review",
            "stage_run_id":"same", "stage_type":"agent", "active":true}),
        );
        boundary["corr_id"] = json!(format!("r:{source}:s:review:x:same"));
        app.observe_lifecycle_frame(&boundary);
    }
    for source in ["run.branch.1.left", "run.branch.1.right"] {
        move_watch_cursor(&mut app, 1);
        assert_eq!(
            app.watch_target(),
            Some(Target::invocation(source, "review", "same"))
        );
        assert_eq!(app.selected_target, selected_conversation);
        let text = rendered(&app, &mut live);
        assert!(
            text.contains(&format!("stage: {source} review same")),
            "{text}"
        );
    }
    app.on_run_started("run.branch.1.left".into(), "branch".into(), String::new());
    assert!(!app.watch_tree.as_ref().unwrap().rows.iter().any(
        |row| matches!(&row.key, RowKey::Live { source, .. } if source == "run.branch.1.left")
    ));
    app.open_watch_follow("run.branch.1.left".into());
    move_watch_cursor(&mut app, 1);
    assert_eq!(
        app.watch_target(),
        Some(Target::invocation("run.branch.1.left", "review", "same"))
    );

    // An unlisted source can be followed with its existing live identity.
    let mut boundary = frame(
        "review",
        json!({"type":"stage_boundary", "stage":"review",
        "stage_run_id":"same", "stage_type":"agent", "active":true}),
    );
    boundary["corr_id"] = json!("r:orphan:s:review:x:same");
    app.observe_lifecycle_frame(&boundary);
    app.open_watch_follow("orphan".into());
    move_watch_cursor(&mut app, 1);
    assert_eq!(
        app.watch_target(),
        Some(Target::invocation("orphan", "review", "same"))
    );
    rendered(&app, &mut live);
    let leaf_line = live
        .backend()
        .buffer()
        .content
        .chunks(120)
        .map(|cells| cells.iter().map(|cell| cell.symbol()).collect::<String>())
        .find(|line| line.contains("▶ orphan review same"))
        .expect("orphan leaf is visible");
    let metrics = leaf_line.split_once("orphan review same").unwrap().1;
    assert!(!metrics.trim().is_empty(), "metric columns are visible");
    assert!(
        metrics.split_whitespace().all(|value| value == "-"),
        "{leaf_line}"
    );
    boundary["event"]["active"] = json!(false);
    app.observe_lifecycle_frame(&boundary);
    assert_eq!(app.watch_target(), Some(Target::from_run("orphan")));
    assert_eq!(app.watch_tree.as_ref().unwrap().cursor, RowKey::Root);
}

#[test]
fn live_selection_reconciles_while_definition_is_loading() {
    use stage_tree::{RowKey, Status};
    let (mut app, mut live) = fixture();
    let boundary = frame(
        "publish",
        json!({"type":"stage_boundary", "stage":"publish",
        "stage_run_id":"inv", "stage_type":"agent", "active":true}),
    );
    // Lifecycle identities arrive before the followed definition result.
    app.observe_lifecycle_frame(&boundary);
    move_watch_cursor(&mut app, 1);
    let target = Target::invocation("run", "publish", "inv");
    assert_eq!(app.watch_target(), Some(target.clone()));
    assert!(matches!(
        app.watch_tree.as_ref().unwrap().cursor,
        RowKey::Live { .. }
    ));
    app.apply_watch_definition(
        true,
        "run",
        Ok(Box::new(
            StaticDefinition::deserialize_owned(&definition_bytes()).unwrap(),
        )),
        store_queries::WatchHistory {
            tries: None,
            statuses: vec![(
                RowKey::Execution {
                    path: "publish".into(),
                    stage_run_id: "inv".into(),
                },
                Status::Running,
            )]
            .into(),
        },
    );
    assert_eq!(app.watch_target(), Some(target.clone()));
    assert_eq!(
        app.watch_tree.as_ref().unwrap().cursor,
        RowKey::Stage("publish".into())
    );
    assert!(!app
        .watch_tree
        .as_ref()
        .unwrap()
        .rows
        .iter()
        .any(|row| matches!(row.key, RowKey::Live { .. })));

    // Reopening with an unreadable definition retains the same live identity.
    app.open_watch_follow("run".into());
    move_watch_cursor(&mut app, 1);
    app.apply_watch_definition(
        true,
        "run",
        Err("definition unavailable".into()),
        Default::default(),
    );
    assert_eq!(app.watch_target(), Some(target));
    let text = rendered(&app, &mut live);
    assert!(text.contains("stream error"), "{text}");
    assert!(text.contains("▶ run publish inv"), "{text}");
    let mut ended = boundary;
    ended["event"]["active"] = json!(false);
    app.observe_lifecycle_frame(&ended);
    assert_eq!(app.watch_tree.as_ref().unwrap().cursor, RowKey::Root);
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
    let root = gremlins::config::state_root();
    let dir = root.join("gr-tree-0001");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("state.json"), json!({"id":"gr-tree"}).to_string()).unwrap();
    gremlins::executor::state::contracts::StateStore::initialize_definition(
        &gremlins::executor::state::FileSystemStateStore::from_path(dir.clone()),
        &definition_bytes(),
    )
    .unwrap();
    // Verify the persisted fixture before following its real run ID.
    Gremlin::from("gr-tree")
        .unwrap()
        .definition_snapshot()
        .unwrap();
    let (session, server) = session().await;
    let (mut app, mut live) = fixture();
    app.on_run_started("gr-tree".into(), "saved".into(), String::new());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut pending = false;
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
            &mut pending,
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
    let state: Value = serde_json::from_slice(&fs::read(dir.join("state.json")).unwrap()).unwrap();
    let revision = &state["definition_revision"];
    fs::write(
        dir.join("definition-revisions")
            .join(format!("{}.json", revision.as_str().unwrap())),
        b"corrupt definition",
    )
    .unwrap();
    let error = Gremlin::from("gr-tree")
        .unwrap()
        .definition_snapshot()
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
    assert!(rendered(&app, &mut live).contains("stream error"));
    session.close().await;
    server.abort();
}
