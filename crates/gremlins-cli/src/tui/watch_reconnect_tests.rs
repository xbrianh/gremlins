use super::*;
use gremlins::{definition::StaticDefinition, executor::gremlin::RunUsage};
use ratatui::{backend::TestBackend, buffer::Buffer, layout::Rect};
use serde_json::{json, Value};
use stage_tree::{RowKey, StageTree, Status, TreeStatuses};
use std::{ffi::OsString, sync::MutexGuard};

const RUN: &str = "gr-reconnect";
const SUB: u64 = 7;
const BASE: i64 = 1_767_268_800_000;

fn definition() -> StaticDefinition {
    StaticDefinition::deserialize_owned(
        &serde_json::to_vec(&json!({"default_model":"openai/true", "stages":[
            {"name":"sequence", "type":"sequence", "body":[
                {"name":"work", "type":"exec", "options":{"cmds":["true"]}}
            ]}
        ]}))
        .unwrap(),
    )
    .unwrap()
}

fn boundary(path: &str, invocation: &str, seconds: i64, active: bool) -> Value {
    json!({"ts":BASE + seconds * 1000, "seq":1,
        "corr_id":format!("r:{RUN}:s:{path}:x:{invocation}:y:exec"),
        "event":{"type":"stage_boundary", "stage":path,
            "stage_run_id":invocation, "stage_type":if path == "sequence" {"sequence"} else {"exec"},
            "active":active}})
}

fn fixture(loaded: bool) -> (App, LiveArea<TestBackend>) {
    let mut app = App::new();
    app.on_run_started(RUN.into(), "saved".into(), String::new());
    app.show_runs();
    app.watch_selection = Some(RUN.into());
    app.watch_following = Some(RUN.into());
    let mut tree = StageTree::new(RUN.into());
    if loaded {
        tree.load(&definition());
    }
    app.watch_tree = Some(tree);
    let mut live = LiveArea::with_backend(TestBackend::new(160, 30), 160, 30);
    live.show_runs();
    (app, live)
}

fn emit(app: &mut App, live: &mut LiveArea<TestBackend>, frame: &Value) {
    apply_watch_frame(app, live, frame, SUB, &Some(SUB));
}

fn notice(app: &mut App, live: &mut LiveArea<TestBackend>) {
    emit(app, live, &json!({"type":"reconnected"}));
}

fn request(app: &mut App) -> u64 {
    app.watch_tree.as_mut().unwrap().take_refresh().unwrap()
}

fn snapshot(records: &[Value]) -> TreeStatuses {
    // Match the scanner: collect boundaries before loading a definition.
    let mut tree = StageTree::new(RUN.into());
    for record in records {
        tree.observe(record);
    }
    tree.boundary_history()
}

#[tokio::test]
async fn resumed_watch_keeps_selection_and_receives_new_attempts() {
    for terminal in [
        json!({"type":"run_failed", "exit_code":1, "error":"failed"}),
        json!({"type":"run_stopped"}),
    ] {
        for completion_first in [true, false] {
            let (mut app, mut live) = fixture(true);
            let (session, _release) = DaemonSession::with_withheld_chat_events();
            let session = Arc::new(session);
            let (sender, _receiver) = mpsc::unbounded_channel();
            let mut seeds = watch_seed::WatchSeeds::default();
            let mut handle = Some(SUB);
            let mut selector = Some((SUB, Target::from_run(RUN)));
            let cursor = RowKey::Stage("sequence.work".into());
            app.watch_tree.as_mut().unwrap().cursor = cursor.clone();
            let record = |event| {
                gremlins::log_record::LogRecord::decode(
                    &json!({"ts":0,"seq":1,"corr_id":format!("r:{RUN}"),"event":event}).to_string(),
                )
                .unwrap()
            };
            bus_events::apply(&mut app, &mut seeds, record(terminal.clone()));
            if completion_first {
                complete_watch_follow(SUB, &mut handle);
                assert!(handle.is_none());
                assert!(app.watch_tree.is_some());
            }
            // The bus is also the entry point for resumes outside the TUI.
            let effects = bus_events::apply(
                &mut app,
                &mut seeds,
                record(json!({
                    "type":"run_started", "definition":"saved", "stage":"sequence.work"
                })),
            );
            assert!(effects.renew_follow);
            subscribe_watch_follow(
                &mut app,
                &mut live,
                &session,
                &mut handle,
                &mut selector,
                &sender,
            );
            let renewed = handle.unwrap();
            assert_ne!(renewed, SUB);
            complete_watch_follow(SUB, &mut handle);
            assert_eq!(handle, Some(renewed));
            apply_watch_frame(
                &mut app,
                &mut live,
                &json!({"type":"watched"}),
                renewed,
                &handle,
            );
            apply_watch_frame(
                &mut app,
                &mut live,
                &boundary("sequence.work", "resumed", 20, true),
                renewed,
                &handle,
            );
            let tree = app.watch_tree.as_ref().unwrap();
            assert_eq!(tree.cursor, cursor);
            assert_row(&app, &cursor, Status::Running, 30, "10s");
            assert_eq!(app.watch_selection.as_deref(), Some(RUN));
            complete_watch_follow(renewed, &mut handle);
            assert!(dismiss_non_chat_layer(
                &mut app,
                &mut live,
                &session,
                &mut handle
            ));
            assert!(app.watch_tree.is_none());
            assert!(app.watch_following.is_none());
            session.close().await;
        }
    }
}

fn execution(id: &str) -> RowKey {
    RowKey::Execution {
        path: "sequence.work".into(),
        stage_run_id: id.into(),
    }
}

fn assert_row(app: &App, key: &RowKey, status: Status, seconds: i64, duration: &str) {
    let tree = app.watch_tree.as_ref().unwrap();
    let index = tree.rows.iter().position(|row| &row.key == key).unwrap();
    assert_eq!(tree.rows[index].status, status, "{key:?}");
    let mut context = screen_app::render_context(app, "0");
    context.watch_tree = Some(tree);
    context.now = chrono::DateTime::from_timestamp_millis(BASE + seconds * 1000).unwrap();
    let area = Rect::new(0, 0, 180, tree.rows.len() as u16 + 1);
    let mut buffer = Buffer::empty(area);
    stage_tree::view::render(area, &mut buffer, &context);
    let line: String = (0..area.width)
        .map(|x| buffer[(x, index as u16 + 1)].symbol())
        .collect();
    assert!(
        line.split_whitespace().any(|cell| cell == duration),
        "{key:?}: {line}"
    );
}

struct Sandbox {
    _lock: MutexGuard<'static, ()>,
    _dir: tempfile::TempDir,
    previous: Option<OsString>,
}

impl Sandbox {
    fn new() -> Self {
        let lock = test_support::CONFIG_ENV_LOCK.lock().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let previous = std::env::var_os("GREMLINS_SANDBOX_ROOT");
        std::env::set_var("GREMLINS_SANDBOX_ROOT", dir.path());
        gremlins::config::clear_global();
        Self {
            _lock: lock,
            _dir: dir,
            previous,
        }
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        match &self.previous {
            Some(value) => std::env::set_var("GREMLINS_SANDBOX_ROOT", value),
            None => std::env::remove_var("GREMLINS_SANDBOX_ROOT"),
        }
        gremlins::config::clear_global();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn persisted_reconnect_boundaries_render_durations_without_duplicate_attempts() {
    let _sandbox = Sandbox::new();
    gremlins::config::init_global().unwrap();
    gremlins::store_test_support::persist_run(
        RUN,
        "running",
        "2026-01-01T12:00:00Z",
        RunUsage::default(),
    );
    let records = [
        boundary("sequence", "outer", 0, true),
        boundary("sequence.work", "first", 2, true),
        boundary("sequence.work", "first", 7, false),
        boundary("sequence.work", "retry", 9, true),
        boundary("sequence.work", "retry", 12, false),
        boundary("sequence", "outer", 15, false),
    ];
    let log = records
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    std::fs::write(
        gremlins::config::state_root().join(format!("{RUN}-0001/log")),
        log,
    )
    .unwrap();
    let (mut app, mut live) = fixture(true);
    emit(&mut app, &mut live, &records[0]);
    emit(&mut app, &mut live, &records[1]);
    app.watch_tree.as_mut().unwrap().cursor = RowKey::Stage("sequence.work".into());
    let (sender, mut receiver) = mpsc::unbounded_channel();
    for _ in 0..2 {
        notice(&mut app, &mut live);
        let generation = request(&mut app);
        store_queries::fetch_watch_boundaries(
            &sender,
            SUB,
            RUN.into(),
            generation,
            app.watch_tree.as_ref().unwrap().boundary_scanner(),
        );
        let result = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        let store_queries::ResultEvent::WatchBoundaries {
            subscription,
            id,
            generation: received,
            result,
        } = result
        else {
            panic!("expected boundary read");
        };
        assert!(result.is_ok(), "{result:?}");
        app.apply_watch_boundaries(subscription == SUB, &id, received, result);
        assert_eq!(
            app.watch_tree.as_ref().unwrap().cursor,
            RowKey::Stage("sequence.work".into())
        );
        assert_row(&app, &execution("first"), Status::Done, 30, "5s");
        assert_row(&app, &execution("retry"), Status::Done, 30, "3s");
        assert_row(
            &app,
            &RowKey::Stage("sequence.work".into()),
            Status::Done,
            30,
            "10s",
        );
        assert_row(
            &app,
            &RowKey::Stage("sequence".into()),
            Status::Done,
            30,
            "15s",
        );
        assert_eq!(
            app.watch_tree
                .as_ref()
                .unwrap()
                .rows
                .iter()
                .filter(|row| matches!(row.key, RowKey::Execution { .. }))
                .count(),
            2
        );
    }
}

#[test]
fn overlapping_reconnect_reads_preserve_live_boundaries_and_reject_stale_generation() {
    let (mut app, mut live) = fixture(false);
    emit(
        &mut app,
        &mut live,
        &boundary("sequence.work", "first", 2, true),
    );
    notice(&mut app, &mut live);
    notice(&mut app, &mut live);
    assert!(app.watch_tree.as_mut().unwrap().take_refresh().is_none());
    // Pre-definition notices coalesce; live timing starts at the notice, not load.
    emit(
        &mut app,
        &mut live,
        &boundary("sequence.work", "retry", 20, true),
    );
    app.apply_watch_definition(
        true,
        RUN,
        Ok(Box::new(definition())),
        store_queries::WatchHistory {
            tries: None,
            statuses: snapshot(&[
                boundary("sequence.work", "retry", 9, true),
                boundary("sequence.work", "retry", 12, false),
            ]),
        },
    );
    assert_row(
        &app,
        &RowKey::Stage("sequence.work".into()),
        Status::Running,
        30,
        "28s",
    );
    let a = request(&mut app);
    assert!(app.watch_tree.as_mut().unwrap().take_refresh().is_none());
    let stale = snapshot(&[boundary("sequence.work", "stale-only", 1, true)]);
    notice(&mut app, &mut live);
    let b = request(&mut app);
    let held = snapshot(&[
        boundary("sequence.work", "first", 2, true),
        boundary("sequence.work", "first", 7, false),
        boundary("sequence.work", "middle", 9, true),
        boundary("sequence.work", "middle", 12, false),
    ]);
    emit(
        &mut app,
        &mut live,
        &boundary("sequence.work", "retry", 20, true),
    );
    app.apply_watch_boundaries(true, RUN, b, Ok(held));
    assert_row(&app, &execution("first"), Status::Done, 30, "5s");
    assert_row(&app, &execution("middle"), Status::Done, 30, "3s");
    assert_row(&app, &execution("retry"), Status::Running, 30, "10s");
    assert_row(
        &app,
        &RowKey::Stage("sequence.work".into()),
        Status::Running,
        30,
        "28s",
    );
    app.apply_watch_boundaries(true, RUN, a, Ok(stale));
    assert!(!app
        .watch_tree
        .as_ref()
        .unwrap()
        .rows
        .iter()
        .any(|row| row.key == execution("stale-only")));
    assert_row(&app, &execution("retry"), Status::Running, 30, "10s");

    notice(&mut app, &mut live);
    let c = request(&mut app);
    let open = snapshot(&[boundary("sequence.work", "retry", 20, true)]);
    emit(
        &mut app,
        &mut live,
        &boundary("sequence.work", "retry", 27, false),
    );
    app.apply_watch_boundaries(true, RUN, c, Ok(open));
    assert_row(&app, &execution("retry"), Status::Done, 30, "7s");
    assert_row(&app, &execution("retry"), Status::Done, 60, "7s");
}
