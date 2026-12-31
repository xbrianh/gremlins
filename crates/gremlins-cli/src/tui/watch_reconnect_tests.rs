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
    StaticDefinition::from_expanded_bytes(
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
    let mut app = App::new("test-project".to_owned());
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

struct Coordinator {
    app: App,
    live: LiveArea<TestBackend>,
    session: Arc<DaemonSession>,
    follow: WatchFollow,
    store_tx: mpsc::UnboundedSender<store_queries::ResultEvent>,
    store_rx: mpsc::UnboundedReceiver<store_queries::ResultEvent>,
    status_reads: store_queries::StatusReads,
    seeds: watch_seed::WatchSeeds,
    log: watch_log::WatchLog,
    log_tx: mpsc::UnboundedSender<watch_log::ResultEvent>,
    _log_rx: mpsc::UnboundedReceiver<watch_log::ResultEvent>,
}

impl Coordinator {
    async fn event(&mut self, event: crate::daemon_client::SessionEvent) {
        let unhandled = handle_watch_coordinator_event(
            event,
            &mut self.app,
            &mut self.live,
            &self.session,
            &mut self.follow,
            &self.store_tx,
            &mut self.status_reads,
            &mut self.seeds,
            &mut self.log,
            &self.log_tx,
        )
        .await;
        assert!(unhandled.is_none(), "watch event should be handled");
    }

    async fn bus(&mut self, event: Value) {
        let record = gremlins::log_record::LogRecord::decode(
            &json!({"ts":0,"seq":1,"corr_id":format!("r:{RUN}"),"event":event}).to_string(),
        )
        .unwrap();
        self.event(crate::daemon_client::SessionEvent::Bus(record))
            .await;
    }

    async fn frames(&mut self, id: u64, frames: Vec<Value>) {
        self.event(crate::daemon_client::SessionEvent::Subscription { id, frames })
            .await;
    }

    async fn requested_subscription(&mut self) -> u64 {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let store_queries::ResultEvent::WatchDefinition {
                    subscription, id, ..
                } = self.store_rx.recv().await.unwrap()
                {
                    assert_eq!(id, RUN);
                    return subscription;
                }
            }
        })
        .await
        .unwrap()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn resumed_watch_keeps_selection_and_receives_new_attempts() {
    let _sandbox = Sandbox::new();
    gremlins::config::init_global().unwrap();
    for terminal in [
        json!({"type":"run_failed", "exit_code":1, "error":"failed"}),
        json!({"type":"run_stopped"}),
    ] {
        for completion_first in [true, false] {
            use crate::daemon_client::SessionEvent;
            let (app, live) = fixture(false);
            let (session, _release) = DaemonSession::with_withheld_chat_events();
            let (store_tx, store_rx) = mpsc::unbounded_channel();
            let (log_tx, log_rx) = mpsc::unbounded_channel();
            let mut coordinator = Coordinator {
                app,
                live,
                session: Arc::new(session),
                follow: WatchFollow::default(),
                store_tx,
                store_rx,
                status_reads: store_queries::StatusReads::default(),
                seeds: watch_seed::WatchSeeds::default(),
                log: watch_log::WatchLog::default(),
                log_tx,
                _log_rx: log_rx,
            };
            start_watch_follow(
                &mut coordinator.app,
                &mut coordinator.live,
                &coordinator.session,
                RUN.into(),
                &mut coordinator.follow,
                &coordinator.store_tx,
            )
            .await;
            let original = coordinator.requested_subscription().await;
            coordinator
                .app
                .watch_tree
                .as_mut()
                .unwrap()
                .load(&definition());
            let cursor = RowKey::Stage("sequence.work".into());
            coordinator.app.watch_tree.as_mut().unwrap().cursor = cursor.clone();
            coordinator
                .frames(original, vec![json!({"type":"watched"})])
                .await;

            // A delayed start on an already healthy follow must not replace it.
            let started = json!({
                "type":"run_started", "definition":"saved", "stage":"sequence.work"
            });
            coordinator.bus(started.clone()).await;
            coordinator
                .frames(
                    original,
                    vec![boundary("sequence.work", "original", 2, true)],
                )
                .await;
            assert_row(&coordinator.app, &cursor, Status::Running, 7, "5s");
            assert_eq!(coordinator.app.watch_tree.as_ref().unwrap().cursor, cursor);
            coordinator
                .frames(
                    original,
                    vec![boundary("sequence.work", "original", 7, false)],
                )
                .await;
            coordinator.bus(terminal.clone()).await;
            if completion_first {
                coordinator
                    .event(SessionEvent::SubscriptionCompleted { id: original })
                    .await;
                assert!(coordinator.app.watch_tree.is_some());
            }
            // External resume: no keypress or test-owned subscription renewal.
            coordinator.bus(started).await;
            let renewed = coordinator.requested_subscription().await;
            if !completion_first {
                coordinator
                    .event(SessionEvent::SubscriptionCompleted { id: original })
                    .await;
            }
            coordinator
                .frames(
                    renewed,
                    vec![
                        json!({"type":"watched"}),
                        boundary("sequence.work", "resumed", 20, true),
                    ],
                )
                .await;
            assert_eq!(coordinator.app.watch_tree.as_ref().unwrap().cursor, cursor);
            assert_row(
                &coordinator.app,
                &execution("resumed"),
                Status::Running,
                30,
                "10s",
            );
            assert_eq!(coordinator.app.watch_selection.as_deref(), Some(RUN));
            assert_eq!(coordinator.app.watch_following.as_deref(), Some(RUN));
            coordinator
                .event(SessionEvent::SubscriptionCompleted { id: renewed })
                .await;
            assert!(coordinator.app.watch_tree.is_some());
            assert!(handle_ctrl_c_first_press_reset(
                &mut coordinator.app,
                &mut coordinator.live,
                &coordinator.session,
                &mut coordinator.follow,
            ));
            assert!(coordinator.app.watch_tree.is_none());
            assert!(coordinator.app.watch_following.is_none());
            coordinator.session.close().await;
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn opening_terminal_watch_can_resume_before_replay_completes() {
    let _sandbox = Sandbox::new();
    gremlins::config::init_global().unwrap();
    for terminal in [
        json!({"type":"run_failed", "exit_code":1, "error":"failed"}),
        json!({"type":"run_stopped"}),
    ] {
        use crate::daemon_client::SessionEvent;
        let (app, live) = fixture(false);
        let (session, _release) = DaemonSession::with_withheld_chat_events();
        let (store_tx, store_rx) = mpsc::unbounded_channel();
        let (log_tx, log_rx) = mpsc::unbounded_channel();
        let mut coordinator = Coordinator {
            app,
            live,
            session: Arc::new(session),
            follow: WatchFollow::default(),
            store_tx,
            store_rx,
            status_reads: store_queries::StatusReads::default(),
            seeds: watch_seed::WatchSeeds::default(),
            log: watch_log::WatchLog::default(),
            log_tx,
            _log_rx: log_rx,
        };
        coordinator.bus(terminal).await;
        start_watch_follow(
            &mut coordinator.app,
            &mut coordinator.live,
            &coordinator.session,
            RUN.into(),
            &mut coordinator.follow,
            &coordinator.store_tx,
        )
        .await;
        let replay = coordinator.requested_subscription().await;
        let cursor = RowKey::Stage("sequence.work".into());
        let tree = coordinator.app.watch_tree.as_mut().unwrap();
        tree.load(&definition());
        tree.cursor = cursor.clone();
        coordinator
            .frames(
                replay,
                vec![
                    json!({"type":"watched"}),
                    boundary("sequence.work", "original", 2, true),
                    boundary("sequence.work", "original", 7, false),
                ],
            )
            .await;

        // Resume while the finite replay still owns a live transport handle.
        coordinator
            .bus(json!({
                "type":"run_started", "definition":"saved", "stage":"sequence.work"
            }))
            .await;
        let resumed = coordinator.requested_subscription().await;
        assert_ne!(resumed, replay);
        coordinator
            .event(SessionEvent::SubscriptionCompleted { id: replay })
            .await;
        coordinator
            .frames(
                resumed,
                vec![
                    json!({"type":"watched"}),
                    boundary("sequence.work", "resumed", 20, true),
                ],
            )
            .await;
        assert_row(
            &coordinator.app,
            &execution("resumed"),
            Status::Running,
            30,
            "10s",
        );
        assert_eq!(coordinator.app.watch_tree.as_ref().unwrap().cursor, cursor);
        assert_eq!(coordinator.app.watch_selection.as_deref(), Some(RUN));
        assert_eq!(coordinator.app.watch_following.as_deref(), Some(RUN));
        coordinator.session.close().await;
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
    let mut context = screen_app::render_context(app, "0", None, |_| false);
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
    gremlins::store_test_support::capture_reconnect_log().write(log.as_bytes());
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

impl Coordinator {
    fn new() -> Self {
        let (app, live) = fixture(false);
        let (session, _release) = DaemonSession::with_withheld_chat_events();
        let (store_tx, store_rx) = mpsc::unbounded_channel();
        let (log_tx, log_rx) = mpsc::unbounded_channel();
        Self {
            app,
            live,
            session: Arc::new(session),
            follow: WatchFollow::default(),
            store_tx,
            store_rx,
            status_reads: store_queries::StatusReads::default(),
            seeds: watch_seed::WatchSeeds::default(),
            log: watch_log::WatchLog::default(),
            log_tx,
            _log_rx: log_rx,
        }
    }

    async fn start(&mut self) -> u64 {
        start_watch_follow(
            &mut self.app,
            &mut self.live,
            &self.session,
            RUN.into(),
            &mut self.follow,
            &self.store_tx,
        )
        .await;
        self.requested_subscription().await
    }

    fn store(&mut self, result: store_queries::ResultEvent) {
        handle_store_result(
            result,
            &mut self.app,
            &mut self.live,
            &self.session,
            &mut self.follow,
            &self.store_tx,
            &mut self.status_reads,
            &mut self.seeds,
        );
    }

    fn load(&mut self, subscription: u64) {
        self.store(store_queries::ResultEvent::WatchDefinition {
            subscription,
            id: RUN.into(),
            definition: Ok(Box::new(definition())),
            history: store_queries::WatchHistory::default(),
        });
    }

    fn dispatch(&mut self) {
        dispatch_watch_store_reads(&mut self.app, &mut self.follow, &self.store_tx);
    }

    async fn usage_read(&mut self) -> store_queries::ResultEvent {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let result = self.store_rx.recv().await.unwrap();
                if let store_queries::ResultEvent::WatchUsage { result: usage, .. } = &result {
                    assert!(usage.is_ok(), "{usage:?}");
                    return result;
                }
                self.store(result);
            }
        })
        .await
        .unwrap()
    }

    fn assert_totals(&self, tokens: u64) {
        let tree = self.app.watch_tree.as_ref().unwrap();
        let context = screen_app::render_context(
            &self.app,
            "0",
            self.live.target_chat_model(&self.app.selected_target),
            |target| self.live.target_active_request(target),
        );
        let area = Rect::new(0, 0, 180, tree.rows.len() as u16 + 1);
        let mut buffer = Buffer::empty(area);
        stage_tree::view::render(area, &mut buffer, &context);
        for key in [RowKey::Root, RowKey::Stage("sequence.work".into())] {
            assert_eq!(
                tree.usage.totals[&key].prompt_tokens,
                Some(tokens),
                "{key:?}"
            );
            let index = tree.rows.iter().position(|row| row.key == key).unwrap();
            let line: String = (0..area.width)
                .map(|x| buffer[(x, index as u16 + 1)].symbol())
                .collect();
            assert!(
                line.split_whitespace()
                    .any(|cell| cell == tokens.to_string()),
                "{key:?}: {line}"
            );
        }
    }
}

fn persist_usage(request: &str, tokens: u64) {
    use std::io::Write;
    let record = json!({"ts":BASE, "seq":1,
    "corr_id":gremlins_magic_bus::CorrId::new().with_run(RUN).with_stage("sequence.work").with_stage_run_id("work").with_turn(1).to_string(),
    "event":{"type":"model_call_usage", "usage":{
        "request_id":request, "provider":"test", "model":"test", "agent_id":"agent",
        "request_kind":"", "reported":true, "completed":true, "raw":{},
        "usage":{"prompt_tokens":tokens,"completion_tokens":10,"turns":1}
    }}});
    writeln!(
        gremlins::store_test_support::capture_reconnect_log().append_create(),
        "{record}"
    )
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn finished_watch_store_reads_survive_replay_completion() {
    use crate::daemon_client::SessionEvent;
    let _sandbox = Sandbox::new();
    gremlins::config::init_global().unwrap();
    gremlins::store_test_support::persist_run(
        RUN,
        "done",
        "2026-01-01T12:00:00Z",
        RunUsage::default(),
    );
    persist_usage("first", 120);
    let mut coordinator = Coordinator::new();
    coordinator
        .bus(json!({"type":"run_completed", "exit_code":0}))
        .await;
    let owner = coordinator.start().await;
    // Completion can precede both definition loading and its first usage dispatch.
    coordinator
        .event(SessionEvent::SubscriptionCompleted { id: owner })
        .await;
    coordinator.load(owner);
    coordinator.dispatch();
    let result = coordinator.usage_read().await;
    coordinator.store(result);
    coordinator.assert_totals(120);

    // A read already in flight remains valid across completion as well.
    let owner = coordinator.start().await;
    coordinator.load(owner);
    coordinator.dispatch();
    let pending = coordinator.usage_read().await;
    coordinator
        .event(SessionEvent::SubscriptionCompleted { id: owner })
        .await;
    coordinator.store(pending);
    coordinator.assert_totals(120);

    persist_usage("later", 80);
    coordinator.app.watch_tree.as_mut().unwrap().request_usage();
    coordinator.dispatch();
    let dismissed = coordinator.usage_read().await;
    close_watch_follow(
        &mut coordinator.app,
        &mut coordinator.live,
        &coordinator.session,
        &mut coordinator.follow,
    );
    coordinator.store(dismissed);
    coordinator.load(owner);
    assert!(coordinator.app.watch_tree.is_none());
    assert!(coordinator.app.watch_following.is_none());
    coordinator.session.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn replacing_watch_releases_old_usage_read_without_disturbing_the_new_one() {
    let _sandbox = Sandbox::new();
    gremlins::config::init_global().unwrap();
    gremlins::store_test_support::persist_run(
        RUN,
        "running",
        "2026-01-01T12:00:00Z",
        RunUsage::default(),
    );
    persist_usage("first", 120);
    let mut coordinator = Coordinator::new();
    let old = coordinator.start().await;
    coordinator.load(old);
    coordinator.dispatch();
    let initial = coordinator.usage_read().await;
    coordinator.store(initial);
    coordinator.assert_totals(120);
    let cursor = RowKey::Stage("sequence.work".into());
    coordinator.app.watch_tree.as_mut().unwrap().cursor = cursor.clone();

    persist_usage("second", 30);
    coordinator.app.watch_tree.as_mut().unwrap().request_usage();
    coordinator.dispatch();
    let superseded = coordinator.usage_read().await;
    coordinator
        .bus(json!({"type":"run_failed", "exit_code":1, "error":"failed"}))
        .await;
    coordinator
        .bus(json!({"type":"run_started", "definition":"saved", "stage":"sequence.work"}))
        .await;
    let new = coordinator.requested_subscription().await;
    assert_ne!(old, new);
    coordinator.assert_totals(120);
    assert_eq!(coordinator.app.watch_tree.as_ref().unwrap().cursor, cursor);
    assert_eq!(coordinator.app.watch_selection.as_deref(), Some(RUN));

    persist_usage("third", 50);
    coordinator.dispatch();
    let fresh = coordinator.usage_read().await;
    coordinator.store(superseded);
    coordinator.assert_totals(120);
    // Queue an update while the new snapshot is pending. A rejected old result
    // must not release that current read and permit an indistinguishable overlap.
    coordinator.app.watch_tree.as_mut().unwrap().request_usage();
    assert!(coordinator
        .app
        .watch_tree
        .as_mut()
        .unwrap()
        .take_usage_request()
        .is_none());
    coordinator.store(fresh);
    coordinator.assert_totals(200);
    persist_usage("fourth", 40);
    coordinator.dispatch();
    let next = coordinator.usage_read().await;
    coordinator.store(next);
    coordinator.assert_totals(240);
    assert_eq!(coordinator.app.watch_tree.as_ref().unwrap().cursor, cursor);
    assert_eq!(coordinator.app.watch_selection.as_deref(), Some(RUN));
    coordinator.session.close().await;
}
