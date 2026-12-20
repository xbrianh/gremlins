use super::{
    app::App,
    bus_events,
    screen::LiveArea,
    screen_app,
    stage_tree::{RowKey, StageTree, Status},
    store_queries::{self, WatchUsage},
    watch_seed::WatchSeeds,
};
use gremlins::{
    definition::StaticDefinition,
    events::{EventKind, TaskOutcome},
    executor::{
        accounting::UsageRecord,
        gremlin::{Gremlin, GremlinConfig, GremlinView, RunListing},
    },
    log_record::LogRecord,
    usage::RunUsage,
};
use gremlins_magic_bus::CorrId;
use ratatui::backend::TestBackend;
use serde_json::json;
use std::collections::HashMap;

fn bus_record(run: &str, event: EventKind) -> LogRecord {
    LogRecord {
        ts: 0,
        seq: 1,
        corr_id: CorrId::new().with_run(run),
        model: None,
        task_kind: None,
        event,
    }
}

struct Fixture {
    _dir: tempfile::TempDir,
    gremlin: Gremlin,
    view: GremlinView,
    app: App,
    child: String,
}

fn with_sandbox(body: impl FnOnce()) {
    const CHILD: &str = "GREMLINS_WATCH_USAGE_HISTORY_CHILD";
    if let Some(completed) = std::env::var_os(CHILD) {
        body();
        std::fs::write(completed, b"completed").unwrap();
        return;
    }

    let thread = std::thread::current();
    let test = thread.name().expect("test thread must be named");
    let root = tempfile::tempdir().unwrap();
    let completed = root.path().join("completed");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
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
}

impl Fixture {
    fn new() -> Self {
        Self::with_definition(
            r#"{"default_model": "openai/true", "stages": [
            {"name": "inspect", "type": "sequence", "body": [
                {"name": "agent", "type": "agent", "prompt": ["Inspect"]},
                {"name": "shell", "type": "exec", "options": {"cmds": ["true"]}},
                {"name": "fork", "type": "parallel", "body": [
                    {"name": "worker", "type": "exec", "options": {"cmds": ["true"]}}]}]}]}"#,
        )
    }

    fn with_definition(source: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pipeline.json");
        std::fs::write(&path, source).unwrap();
        let definition =
            StaticDefinition::from_expanded_bytes(source.as_bytes(), None, None).unwrap();
        let gremlin = Gremlin::init(
            "watch-usage",
            &path,
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
            std::sync::Arc::new(gremlins::config::Config::default()),
        )
        .unwrap();
        let id = gremlin.id.to_string();
        let view = GremlinView::from(&id).unwrap();
        let child = format!("{id}.fork.1.worker");
        let mut tree = StageTree::new(id.clone());
        tree.load(&definition);
        if source.contains("fork") {
            tree.observe_record(&bus_record(
                &child,
                EventKind::RunStarted {
                    definition: "child".into(),
                    stage: String::new(),
                },
            ));
            assert!(tree
                .rows
                .iter()
                .any(|row| row.key == RowKey::Child(child.clone())));
        }
        let mut app = App::new();
        app.on_run_started(id.clone(), "pipeline".into(), String::new());
        app.show_runs();
        app.watch_selection = Some(id.clone());
        app.watch_following = Some(id);
        app.watch_tree = Some(tree);
        Self {
            _dir: dir,
            gremlin,
            view,
            app,
            child,
        }
    }

    fn tree(&mut self) -> &mut StageTree {
        self.app.watch_tree.as_mut().unwrap()
    }

    fn commit(&self, run: &str, stage: &str, request: &str, tokens: u64) {
        self.commit_execution(run, stage, request, request, tokens)
    }

    fn commit_execution(
        &self,
        run: &str,
        stage: &str,
        execution: &str,
        request: &str,
        tokens: u64,
    ) {
        self.commit_scoped(
            CorrId::new()
                .with_run(run)
                .with_stage(stage)
                .with_stage_run_id(execution)
                .with_turn(1),
            request,
            tokens,
        )
    }

    fn commit_scoped(&self, corr_id: CorrId, request: &str, tokens: u64) {
        let record = UsageRecord {
            corr_id,
            usage: serde_json::from_value(json!({
                "request_id": request, "provider": "test", "model": "test", "agent_id": "agent",
                "request_kind": "", "reported": true, "completed": true, "raw": {},
                "usage": {"prompt_tokens": tokens, "completion_tokens": 10, "turns": 1}
            }))
            .unwrap(),
        };
        self.persist_usage(record)
    }

    fn persist_usage(&self, record: UsageRecord) {
        let log = LogRecord {
            ts: 0,
            seq: 1,
            corr_id: record.corr_id.clone(),
            model: None,
            task_kind: None,
            event: EventKind::ModelCallUsage {
                usage: record.usage.clone(),
            },
        };
        let line = format!("{}\n", serde_json::to_string(&log).unwrap());
        use std::io::Write;
        let dir = self.gremlin.status_view().state_dir;
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join("log"))
            .unwrap()
            .write_all(line.as_bytes())
            .unwrap();
    }

    fn seed_status_usage(&self, token_usage: serde_json::Value, revision: u64) {
        let path = self.gremlin.status_view().state_dir.join("state.json");
        let mut state: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        state["token_usage"] = token_usage;
        state["usage_revision"] = json!(revision);
        std::fs::write(path, serde_json::to_vec(&state).unwrap()).unwrap();
    }

    fn read(&self) -> WatchUsage {
        store_queries::read_watch_usage(
            &self.view,
            self.app.watch_tree.as_ref().unwrap().row_scopes(),
        )
        .unwrap()
    }

    fn apply(&mut self, usage: WatchUsage) {
        self.app
            .apply_watch_usage(true, &self.gremlin.id.to_string(), Ok(usage));
    }

    fn pushed(&mut self, run: &str, usage: RunUsage) {
        bus_events::apply(
            &mut self.app,
            &mut WatchSeeds::default(),
            bus_record(
                run,
                EventKind::UsageCommitted {
                    revision: usage.revision,
                    usage,
                },
            ),
        );
    }

    fn tokens(&self, key: RowKey) -> Option<u64> {
        self.app.watch_tree.as_ref().unwrap().usage.totals[&key].prompt_tokens
    }
}

fn task_key(id: &str) -> RowKey {
    RowKey::Task {
        path: "loop.work".into(),
        stage_run_id: "a".into(),
        task: id.into(),
    }
}

fn task_log(run: &str, id: &str, outcome: Option<TaskOutcome>) -> LogRecord {
    let mut record = bus_record(
        run,
        match outcome {
            Some(outcome) => EventKind::TaskFinished { outcome },
            None => EventKind::LogLine {
                level: gremlins::events::LogLevel::Info,
                line: "task: begin".into(),
            },
        },
    );
    record.corr_id = CorrId::new()
        .with_run(run)
        .with_stage("loop.work")
        .with_stage_run_id("a")
        .with_task(id);
    record.task_kind = (id == "1.aaaa").then(|| "Scout".into());
    record
}

#[test]
fn task_usage_is_inclusive_and_survives_completion() {
    with_sandbox(|| {
        let mut f = execution_fixture();
        let id = f.gremlin.id.to_string();
        f.tree()
            .observe_record(&boundary(&id, "loop.work", "a", "agent", true));
        for (task, tokens) in [("1.aaaa", 100), ("1.aaaa.3.bbbb", 10)] {
            let record = task_log(&id, task, None);
            f.tree().observe_record(&record);
            f.commit_scoped(record.corr_id, task, tokens);
        }
        f.apply(f.read());
        assert_eq!(f.tokens(task_key("1.aaaa")), Some(110));
        assert_eq!(f.tokens(task_key("1.aaaa.3.bbbb")), Some(10));
        assert_eq!(f.tokens(stage("loop.work")), Some(110));
        f.tree().observe_record(&task_log(
            &id,
            "1.aaaa.3.bbbb",
            Some(TaskOutcome::Succeeded),
        ));
        assert_eq!(f.tokens(task_key("1.aaaa.3.bbbb")), Some(10));
        f.tree()
            .observe_record(&boundary(&id, "loop.work", "a", "agent", false));
        f.apply(f.read());
        assert_eq!(f.tokens(task_key("1.aaaa")), Some(110));
        assert_eq!(f.tokens(task_key("1.aaaa.3.bbbb")), Some(10));
        assert_eq!(f.tokens(stage("loop.work")), Some(110));
        assert_eq!(f.tokens(RowKey::Root), Some(110));
        f.seed_status_usage(
            json!({"prompt_tokens": 110, "completion_tokens": 20, "turns": 2}),
            2,
        );
        assert_eq!(
            f.app.watch_tree.as_ref().unwrap().usage.totals[&RowKey::Root],
            f.gremlin.status_view().usage
        );
        f.tree().finish_usage();
        let record = task_log(&id, "2.cccc", None);
        f.tree().observe_record(&record);
        f.commit_scoped(record.corr_id, "new-task", 5);
        f.pushed(
            &id,
            RunUsage {
                prompt_tokens: Some(115),
                completion_tokens: Some(30),
                turns: Some(3),
                revision: 3,
                ..Default::default()
            },
        );
        assert!(f.tree().take_usage_request().is_some());
        f.apply(f.read());
        assert_eq!(f.tokens(task_key("2.cccc")), Some(5));
    });
}

fn stage(path: &str) -> RowKey {
    RowKey::Stage(path.into())
}

fn execution(path: &str, stage_run_id: &str) -> RowKey {
    RowKey::Execution {
        path: path.into(),
        stage_run_id: stage_run_id.into(),
    }
}

fn execution_fixture() -> Fixture {
    Fixture::with_definition(
        r#"{"default_model": "openai/true", "stages": [
            {"name": "loop", "type": "sequence", "max-iterations": 3, "body": [
                {"name": "work", "type": "agent", "prompt": ["Work"]},
                {"name": "check", "type": "exec", "options": {"cmds": ["true"]}}]}]}"#,
    )
}

fn boundary(run: &str, path: &str, invocation: &str, kind: &str, active: bool) -> LogRecord {
    bus_record(
        run,
        EventKind::StageBoundary {
            stage: path.into(),
            stage_run_id: invocation.into(),
            stage_type: kind.into(),
            active,
        },
    )
}

#[test]
fn execution_usage_is_exact_and_refresh_preserves_other_invocations() {
    with_sandbox(|| {
        let mut f = execution_fixture();
        let id = f.gremlin.id.to_string();
        for (invocation, active) in [("a", true), ("a", false), ("b", true)] {
            f.tree()
                .observe_record(&boundary(&id, "loop.work", invocation, "agent", active));
        }
        f.tree()
            .observe_record(&boundary(&id, "loop.check", "check", "exec", false));
        f.commit_execution(&id, "loop.work", "a", "request-a", 1000);
        f.commit_execution(&id, "loop.work", "b", "request-b", 300);
        assert!(f.tree().take_usage_request().is_some());
        f.apply(f.read());
        assert_eq!(f.tokens(execution("loop.work", "a")), Some(1000));
        assert_eq!(f.tokens(execution("loop.work", "b")), Some(300));
        assert_eq!(f.tokens(stage("loop.work")), Some(1300));
        assert_eq!(f.tokens(stage("loop")), Some(1300));
        assert_eq!(f.tokens(stage("loop.check")), None);
        assert_eq!(f.tokens(RowKey::Root), Some(1300));
        f.seed_status_usage(
            json!({"prompt_tokens": 1300, "completion_tokens": 20, "turns": 2}),
            2,
        );
        assert_eq!(
            f.app.watch_tree.as_ref().unwrap().usage.totals[&RowKey::Root],
            f.gremlin.status_view().usage
        );

        f.commit_execution(&id, "loop.work", "b", "request-b-next", 50);
        f.pushed(
            &id,
            RunUsage {
                prompt_tokens: Some(1350),
                completion_tokens: Some(30),
                turns: Some(3),
                revision: 3,
                ..Default::default()
            },
        );
        assert!(f.tree().take_usage_request().is_some());
        f.apply(f.read());
        assert_eq!(f.tokens(execution("loop.work", "a")), Some(1000));
        assert_eq!(f.tokens(execution("loop.work", "b")), Some(350));
        assert_eq!(f.tokens(stage("loop.work")), Some(1350));
        assert_eq!(f.tokens(stage("loop")), Some(1350));
        assert_eq!(f.tokens(RowKey::Root), Some(1350));
        f.seed_status_usage(
            json!({"prompt_tokens": 1350, "completion_tokens": 30, "turns": 3}),
            3,
        );
        assert_eq!(
            f.app.watch_tree.as_ref().unwrap().usage.totals[&RowKey::Root],
            f.gremlin.status_view().usage
        );
        assert!(f.tree().take_usage_request().is_none());
    });
}

#[test]
fn persisted_execution_history_seeds_hidden_and_repeated_invocations() {
    with_sandbox(|| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            gremlins::config::init_global().unwrap();
            let mut f = execution_fixture();
            let id = f.gremlin.id.to_string();
            let definition = f.gremlin.definition_snapshot().unwrap();
            let mut records = Vec::new();
            for (path, invocation, kind, active) in [
                ("loop", "loop-run", "sequence", true),
                ("loop.work", "a", "agent", true),
                ("loop.work", "a", "agent", false),
                ("loop.check", "check", "exec", true),
                ("loop.check", "check", "exec", false),
                ("loop.work", "b", "agent", true),
            ] {
                let record = boundary(&id, path, invocation, kind, active);
                f.tree().observe_record(&record);
                records.push(serde_json::to_string(&record).unwrap());
            }
            for (task, outcome) in [
                ("1.aaaa", None),
                ("1.aaaa.3.bbbb", None),
                ("2.cccc", None),
                ("1.aaaa.3.bbbb", Some(TaskOutcome::Succeeded)),
                ("2.cccc", Some(TaskOutcome::Cancelled)),
                ("3.dddd", None),
                ("1.aaaa", Some(TaskOutcome::Succeeded)),
            ] {
                let mut record = task_log(&id, task, outcome);
                record.corr_id = CorrId::new()
                    .with_run(id.as_str())
                    .with_stage("loop.work")
                    .with_stage_run_id("b")
                    .with_task(task);
                f.tree().observe_record(&record);
                records.push(serde_json::to_string(&record).unwrap());
            }
            let close = boundary(&id, "loop.work", "b", "agent", false);
            f.tree().observe_record(&close);
            records.push(serde_json::to_string(&close).unwrap());
            let history_task = |task: &str| RowKey::Task {
                path: "loop.work".into(),
                stage_run_id: "b".into(),
                task: task.into(),
            };
            assert!(f
                .tree()
                .rows
                .iter()
                .any(|row| row.key == history_task("3.dddd") && row.status == Status::Stopped));
            let expected = f.tree().statuses();
            for (key, status) in [
                (execution("loop.work", "a"), Status::Done),
                (execution("loop.work", "b"), Status::Done),
                (execution("loop.check", "check"), Status::Done),
            ] {
                assert!(
                    expected.flat_statuses().contains(&(key, status)),
                    "{expected:?}"
                );
            }
            assert!(!f
                .tree()
                .rows
                .iter()
                .any(|row| row.key == execution("loop.check", "check")));
            let persisted = f.gremlin.status_view().state_dir;
            std::fs::write(persisted.join("log"), format!("{}\n", records.join("\n"))).unwrap();
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            store_queries::fetch_watch_definition(&tx, 7, id.clone());
            let result = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
                .await
                .unwrap()
                .unwrap();
            let store_queries::ResultEvent::WatchDefinition {
                subscription,
                definition: saved,
                history,
                ..
            } = result
            else {
                panic!("unexpected store result");
            };
            assert_eq!(subscription, 7);
            let mut seeded = StageTree::new(id.clone());
            seeded.load(&saved.unwrap());
            seeded.set_tries(history.tries.as_ref());
            assert_eq!(
                history.statuses.flat_statuses().len(),
                expected.flat_statuses().len()
            );
            for entry in &expected.flat_statuses() {
                assert!(
                    history.statuses.flat_statuses().contains(entry),
                    "missing {entry:?}"
                );
            }
            let history_copy = history.statuses.clone();
            seeded.seed(history.statuses);
            seeded.seed(history_copy.clone());
            for (task, status) in [
                ("1.aaaa", Status::Done),
                ("1.aaaa.3.bbbb", Status::Done),
                ("2.cccc", Status::Stopped),
                ("3.dddd", Status::Stopped),
            ] {
                assert!(seeded
                    .rows
                    .iter()
                    .any(|row| row.key == history_task(task) && row.status == status));
            }
            let keys = seeded
                .rows
                .iter()
                .map(|row| &row.key)
                .collect::<std::collections::HashSet<_>>();
            assert_eq!(keys.len(), seeded.rows.len());
            let mut live_finished = StageTree::new(id.clone());
            live_finished.load(&definition);
            let mut end = task_log(&id, "1.aaaa", Some(TaskOutcome::Failed));
            end.corr_id = CorrId::new()
                .with_run(id.as_str())
                .with_stage("loop.work")
                .with_stage_run_id("b")
                .with_task("1.aaaa");
            live_finished.observe_record(&end);
            live_finished.seed(history_copy.clone());
            live_finished.seed(history_copy.clone());
            assert!(live_finished
                .rows
                .iter()
                .any(|row| row.name == "Scout aaaa" && row.status == Status::Failed));
            assert_eq!(seeded.rows, f.tree().rows);
            assert_eq!(
                seeded.statuses().flat_statuses().len(),
                expected.flat_statuses().len()
            );
            for entry in &expected.flat_statuses() {
                assert!(
                    seeded.statuses().flat_statuses().contains(entry),
                    "missing seeded {entry:?}"
                );
            }
            let before = seeded.rows.clone();
            let mut stale = task_log(&id, "3.dddd", None);
            stale.corr_id = stale.corr_id.with_stage_run_id("b");
            seeded.observe_record(&stale);
            assert_eq!(seeded.rows, before);
            for before_definition in [false, true] {
                let mut reopened = StageTree::new(id.clone());
                if !before_definition {
                    reopened.load(&definition);
                }
                reopened.seed(history_copy.clone());
                reopened.seed(history_copy.clone());
                if before_definition {
                    reopened.load(&definition);
                }
                assert!(reopened
                    .rows
                    .iter()
                    .any(|row| row.key == history_task("3.dddd") && row.status == Status::Stopped));
                let mut failed = stale.clone();
                failed.event = EventKind::TaskFinished {
                    outcome: TaskOutcome::Failed,
                };
                reopened.observe_record(&failed);
                reopened.observe_record(&stale);
                reopened.seed(history_copy.clone());
                assert!(reopened
                    .rows
                    .iter()
                    .any(|row| row.key == history_task("3.dddd") && row.status == Status::Failed));
                let keys = reopened
                    .rows
                    .iter()
                    .map(|row| &row.key)
                    .collect::<std::collections::HashSet<_>>();
                assert_eq!(keys.len(), reopened.rows.len());

                let mut live_overlap = StageTree::new(id.clone());
                if !before_definition {
                    live_overlap.load(&definition);
                }
                live_overlap.observe_record(&close);
                live_overlap.observe_record(&failed);
                live_overlap.observe_record(&stale);
                live_overlap.seed(history_copy.clone());
                live_overlap.seed(history_copy.clone());
                if before_definition {
                    live_overlap.load(&definition);
                }
                live_overlap.observe_record(&stale);
                assert!(live_overlap
                    .rows
                    .iter()
                    .any(|row| row.key == history_task("3.dddd") && row.status == Status::Failed));
                let keys = live_overlap
                    .rows
                    .iter()
                    .map(|row| &row.key)
                    .collect::<std::collections::HashSet<_>>();
                assert_eq!(keys.len(), live_overlap.rows.len());
            }
            assert_eq!(
                seeded.statuses().flat_statuses().len(),
                expected.flat_statuses().len()
            );
            let mut reloaded = StageTree::new(id);
            reloaded.load(&definition);
            reloaded.seed(seeded.statuses());
            assert_eq!(reloaded.rows, seeded.rows);
        });
    });
}

fn rendered_usage(app: &App, width: u16) -> Vec<String> {
    let mut live = LiveArea::with_backend(TestBackend::new(width, 40), width, 40);
    live.show_runs();
    screen_app::compose(&mut live, app, None).unwrap();
    live.backend()
        .buffer()
        .content
        .chunks(width as usize)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect())
        .collect()
}

#[test]
fn live_tree_collapsed_watch_and_ls_agree_at_the_same_ledger_commit() {
    with_sandbox(|| {
        let mut f = execution_fixture();
        let id = f.gremlin.id.to_string();
        f.tree()
            .observe_record(&boundary(&id, "loop.work", "a", "agent", true));
        let task = task_log(&id, "1.aaaa", None);
        f.tree().observe_record(&task);
        let outer = CorrId::new()
            .with_run(&id)
            .with_stage("loop.work")
            .with_stage_run_id("a")
            .with_turn(1);
        let committed = RunUsage {
            prompt_tokens: Some(1000),
            cached_input_tokens: Some(260),
            completion_tokens: Some(36),
            reasoning_tokens: Some(5),
            turns: Some(4),
            revision: 4,
            ..Default::default()
        };
        for (request, corr_id, prompt, cached, output, reasoning, turns, expected) in [
            (
                "outer",
                outer,
                100,
                80,
                12,
                2,
                1,
                RunUsage {
                    prompt_tokens: Some(100),
                    cached_input_tokens: Some(80),
                    completion_tokens: Some(12),
                    reasoning_tokens: Some(2),
                    turns: Some(1),
                    revision: 1,
                    ..Default::default()
                },
            ),
            ("task", task.corr_id, 900, 180, 24, 3, 3, committed),
        ] {
            for turn in 0..turns {
                let (prompt, cached, output, reasoning) = if turn == 0 {
                    (prompt, cached, output, reasoning)
                } else {
                    (0, 0, 0, 0)
                };
                f.persist_usage(UsageRecord {
                corr_id: corr_id.clone(),
                usage: serde_json::from_value(json!({
                    "request_id": format!("{request}-{turn}"), "provider": "test", "model": "test",
                    "agent_id": "agent", "request_kind": "", "reported": true,
                    "completed": true, "raw": {},
                    "usage": {"prompt_tokens": prompt, "cached_input_tokens": cached,
                        "completion_tokens": output, "reasoning_tokens": reasoning, "turns": 1}
                }))
                .unwrap(),
            });
            }
            f.pushed(&id, expected);
        }
        f.seed_status_usage(
            json!({"prompt_tokens": 1000, "cached_input_tokens": 260,
            "completion_tokens": 36, "reasoning_tokens": 5, "turns": 4}),
            4,
        );
        assert_eq!(committed.prompt_tokens, Some(1000));
        assert_eq!(committed.cached_input_tokens, Some(260));
        assert_eq!(committed.completion_tokens, Some(36));
        assert_eq!(committed.reasoning_tokens, Some(5));
        assert_eq!(committed.turns, Some(4));
        assert!(f.tree().take_usage_request().is_some());
        let snapshot = f.read();
        let listing = RunListing {
            root_stage: String::new(),
            view: f.gremlin.status_view(),
            launch_cmd: String::new(),
        };
        assert_eq!(snapshot.revision, committed.revision);
        assert_eq!(snapshot.totals[&RowKey::Root], listing.view.usage);
        assert_eq!(listing.view.usage, committed);
        f.apply(snapshot);

        let rows = rendered_usage(&f.app, 320);
        // The pinned header precedes the root; narrow names may omit the full run ID.
        let root = &rows[1];
        let root_cells = ["740", "36", "5", "26%", "1k", "4"];
        assert!(
            root.split('◆')
                .next()
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>()
                .windows(6)
                .any(|cells| cells == root_cells),
            "{rows:?}"
        );
        let task = rows.iter().find(|row| row.contains("Scout")).unwrap();
        assert!(
            task.split_whitespace()
                .collect::<Vec<_>>()
                .windows(6)
                .any(|cells| cells == ["720", "24", "3", "20%", "900", "3"]),
            "{rows:?}"
        );

        // Usage remains visible alongside the name and duration.
        for width in [120, 80, 60] {
            let rows = rendered_usage(&f.app, width);
            assert!(
                rows[1].split_whitespace().any(|cell| cell == "740"),
                "width {width}: {rows:?}"
            );
        }

        f.app.watch_following = None;
        let rows = rendered_usage(&f.app, 200);
        let collapsed = rows.iter().find(|row| row.contains(&id)).unwrap();
        let ls = crate::ls_row(listing, chrono::Utc::now());
        // ls reports uncached input: 1,000 prompt tokens minus 260 cached tokens.
        assert_eq!(&ls[6..12], ["740", "36", "5", "26%", "1k", "4"]);
        assert!(
            collapsed
                .split_whitespace()
                .collect::<Vec<_>>()
                .windows(6)
                .any(|cells| cells == &ls[6..12]),
            "{rows:?}"
        );
    });
}

#[test]
fn parallel_total_includes_both_children_and_its_own_usage() {
    with_sandbox(|| {
        let mut f = Fixture::new();
        let id = f.gremlin.id.to_string();
        let right = format!("{id}.fork.1.right");
        f.tree().observe_record(&bus_record(
            &right,
            EventKind::RunStarted {
                definition: "right".into(),
                stage: String::new(),
            },
        ));
        f.commit(&f.child, "work", "left", 800);
        f.commit(&right, "work", "right", 200);
        f.commit(&id, "inspect.fork", "own", 100);
        f.apply(f.read());
        assert_eq!(f.tokens(stage("inspect.fork")), Some(1100));
        let tree = f.tree();
        let parallel = tree.usage.totals[&stage("inspect.fork")];
        assert_eq!(parallel.completion_tokens, Some(30));
        assert_eq!(parallel.turns, Some(3));
        assert_eq!(
            tree.usage.totals[&RowKey::Child(right)].prompt_tokens,
            Some(200)
        );
    });
}

#[test]
fn child_stage_paths_do_not_leak_into_unrelated_parent_rows() {
    with_sandbox(|| {
        let mut f = Fixture::new();
        let id = f.gremlin.id.to_string();
        f.commit(&id, "inspect.agent", "parent", 100);
        f.commit(&f.child, "inspect.agent", "child", 800);
        f.apply(f.read());

        assert_eq!(f.tokens(stage("inspect.agent")), Some(100));
        assert_eq!(f.tokens(stage("inspect.fork")), Some(800));
        assert_eq!(f.tokens(stage("inspect")), Some(900));
        assert_eq!(f.tokens(RowKey::Child(f.child.clone())), Some(800));
        assert_eq!(f.tokens(RowKey::Root), Some(900));
    });
}

#[test]
fn descendant_commit_refreshes_and_stale_snapshot_cannot_regress_rows() {
    with_sandbox(|| {
        let mut f = Fixture::new();
        let id = f.gremlin.id.to_string();
        f.commit(&id, "inspect.agent", "a", 12000);
        assert!(f.tree().take_usage_request().is_some());
        let stale = f.read();
        f.apply(f.read());
        assert!(f.tree().take_usage_request().is_none());
        let child = f.child.clone();
        f.commit(&child, "work", "b", 800);
        f.pushed(
            &child,
            RunUsage {
                prompt_tokens: Some(12800),
                completion_tokens: Some(20),
                turns: Some(2),
                revision: 2,
                ..Default::default()
            },
        );
        assert!(f.tree().take_usage_request().is_some());
        f.apply(f.read());
        f.apply(stale);
        assert_eq!(f.tokens(RowKey::Root), Some(12800));
        assert_eq!(f.tokens(stage("inspect")), Some(12800));
        assert_eq!(f.tokens(RowKey::Child(child)), Some(800));
        assert!(f.tree().take_usage_request().is_none());
    });
}

#[test]
fn switched_follow_subscription_and_closed_results_are_dropped() {
    with_sandbox(|| {
        for mode in ["follow", "subscription", "closed"] {
            let mut f = Fixture::new();
            let id = f.gremlin.id.to_string();
            f.commit(&id, "inspect.agent", "a", 12000);
            assert!(f.tree().take_usage_request().is_some());
            let result = f.read();
            match mode {
                "follow" => f.app.watch_following = Some("other".into()),
                "closed" => {
                    f.app.watch_following = None;
                    f.app.watch_tree = None;
                }
                _ => {}
            }
            f.app
                .apply_watch_usage(mode != "subscription", &id, Ok(result));
            f.app
                .apply_watch_usage(mode != "subscription", &id, Err("stale error".into()));
            assert!(f.app.watch_follow_error.is_none());
            if let Some(tree) = &mut f.app.watch_tree {
                assert!(tree.usage.totals.is_empty());
                tree.request_usage();
                assert!(
                    tree.take_usage_request().is_none(),
                    "stale result finished current read"
                );
            } else {
                assert_eq!(mode, "closed");
            }
        }
    });
}

#[test]
fn failed_read_preserves_totals_and_releases_inflight_request() {
    with_sandbox(|| {
        let mut f = Fixture::new();
        let id = f.gremlin.id.to_string();
        f.commit(&id, "inspect.agent", "a", 12000);
        assert!(f.tree().take_usage_request().is_some());
        f.apply(f.read());
        f.tree().request_usage();
        let scopes = f.tree().take_usage_request().unwrap();
        std::fs::write(
            f.gremlin
                .status_view()
                .state_dir
                .join("usage_checkpoint.json"),
            b"corrupt",
        )
        .unwrap();
        let failed = store_queries::read_watch_usage(&f.view, scopes);
        assert!(failed.is_err());
        f.app.apply_watch_usage(true, &id, failed);
        assert_eq!(f.tokens(RowKey::Root), Some(12000));
        assert_eq!(f.tokens(stage("inspect.agent")), Some(12000));
        assert!(f.app.watch_follow_error.is_none());
        f.tree().request_usage();
        assert!(f.tree().take_usage_request().is_some());
        assert!(f.tree().take_usage_request().is_none());
        f.tree().finish_usage();
        assert!(f.tree().take_usage_request().is_none());
    });
}

#[test]
fn three_commits_during_read_coalesce_into_one_followup() {
    with_sandbox(|| {
        let mut f = Fixture::new();
        assert!(f.tree().take_usage_request().is_some());
        let before = f.read();
        let child = f.child.clone();
        for (request, tokens, usage) in [
            (
                "a",
                12000,
                RunUsage {
                    prompt_tokens: Some(12000),
                    completion_tokens: Some(10),
                    turns: Some(1),
                    revision: 1,
                    ..Default::default()
                },
            ),
            (
                "b",
                800,
                RunUsage {
                    prompt_tokens: Some(12800),
                    completion_tokens: Some(20),
                    turns: Some(2),
                    revision: 2,
                    ..Default::default()
                },
            ),
            (
                "c",
                100,
                RunUsage {
                    prompt_tokens: Some(12900),
                    completion_tokens: Some(30),
                    turns: Some(3),
                    revision: 3,
                    ..Default::default()
                },
            ),
        ] {
            f.commit(&child, "work", request, tokens);
            f.pushed(&child, usage);
            assert!(f.tree().take_usage_request().is_none());
        }
        f.apply(before);
        let scopes = f.tree().take_usage_request().expect("one queued refresh");
        assert!(f.tree().take_usage_request().is_none());
        let refreshed = store_queries::read_watch_usage(&f.view, scopes).unwrap();
        assert_eq!(refreshed.revision, 3);
        f.apply(refreshed);
        assert_eq!(f.tokens(RowKey::Root), Some(12900));
        assert_eq!(f.tokens(stage("inspect.fork")), Some(12900));
        assert!(f.tree().take_usage_request().is_none(), "no third read");
    });
}
