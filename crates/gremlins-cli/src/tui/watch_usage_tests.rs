use super::{
    app::App,
    bus_events,
    screen::LiveArea,
    screen_app,
    stage_tree::{RowKey, StageTree},
    store_queries::{self, WatchUsage},
    watch_seed::WatchSeeds,
};
use gremlins::{
    definition::StaticDefinition,
    events::{EventKind, UsageRecordKind},
    executor::{
        accounting::UsageRecord,
        gremlin::{Gremlin, GremlinConfig},
        state::{FileSystemStateStore, StateStore},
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
    store: FileSystemStateStore,
    app: App,
    child: String,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pipeline.json5");
        std::fs::write(
            &path,
            r#"{default_model: "cmd/true", stages: [
            {name: "inspect", type: "sequence", body: [
                {name: "agent", type: "agent", options: {prompt: "Inspect"}},
                {name: "shell", type: "exec", options: {cmds: ["true"]}},
                {name: "fork", type: "parallel", body: [
                    {name: "worker", type: "exec", options: {cmds: ["true"]}}]}]}]}"#,
        )
        .unwrap();
        let definition = StaticDefinition::from_json5_file(&path, None, None).unwrap();
        let gremlin = Gremlin::init(
            "watch-usage",
            &path,
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig {
                ephemeral: true,
                ..Default::default()
            },
        )
        .unwrap();
        let id = gremlin.id.to_string();
        let store = FileSystemStateStore::from_path(gremlin.status_view().state_dir);
        let child = format!("{id}.fork.1.worker");
        let mut tree = StageTree::new(id.clone());
        tree.load(&definition);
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
        let mut app = App::new();
        app.on_run_started(id.clone(), "pipeline".into(), String::new());
        app.show_runs();
        app.watch_selection = Some(id.clone());
        app.watch_following = Some(id);
        app.watch_tree = Some(tree);
        Self {
            _dir: dir,
            gremlin,
            store,
            app,
            child,
        }
    }

    fn tree(&mut self) -> &mut StageTree {
        self.app.watch_tree.as_mut().unwrap()
    }

    fn commit(&self, run: &str, stage: &str, request: &str, tokens: u64) -> RunUsage {
        let record = UsageRecord {
            kind: UsageRecordKind::Request,
            corr_id: CorrId::new()
                .with_run(run)
                .with_stage(stage)
                .with_stage_run_id(request)
                .with_turn(1),
            usage: serde_json::from_value(json!({
                "request_id": request, "provider": "test", "model": "test", "agent_id": "agent",
                "request_kind": "", "reported": true, "completed": true, "raw": {},
                "cost_usd": 0.125,
                "usage": {"prompt_tokens": tokens, "completion_tokens": 10, "turns": 1}
            }))
            .unwrap(),
        };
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
        self.store
            .native_accounting_event(&record, line.as_bytes())
            .unwrap()
    }

    fn read(&self) -> WatchUsage {
        store_queries::read_watch_usage(
            &self.gremlin,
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

fn stage(path: &str) -> RowKey {
    RowKey::Stage(path.into())
}

#[test]
fn inclusive_store_totals_match_listing_and_render_unknown_exec_usage() {
    let mut f = Fixture::new();
    let id = f.gremlin.id.to_string();
    f.commit(&id, "inspect.agent", "a", 12000);
    f.commit(&f.child, "work", "b", 800);
    assert!(f.tree().take_usage_request().is_some());
    let usage = f.read();
    let listed = f.gremlin.status_view().usage;
    assert_eq!(usage.revision, listed.revision);
    assert_eq!(usage.totals[&RowKey::Root], listed);
    f.apply(usage);
    assert_eq!(f.tokens(RowKey::Root), Some(12800));
    assert_eq!(f.tokens(stage("inspect")), Some(12800));
    assert_eq!(f.tokens(stage("inspect.agent")), Some(12000));
    assert_eq!(f.tokens(stage("inspect.fork")), Some(800));
    assert_eq!(f.tokens(RowKey::Child(f.child.clone())), Some(800));
    assert_eq!(f.tokens(stage("inspect.shell")), None);

    let own = f.commit(&id, "inspect.fork", "own", 100);
    f.pushed(&id, own);
    assert!(f.tree().take_usage_request().is_some());
    let usage = f.read();
    assert_eq!(usage.totals[&RowKey::Root], f.gremlin.status_view().usage);
    f.apply(usage);
    assert_eq!(f.tokens(RowKey::Root), Some(12900));
    assert_eq!(f.tokens(stage("inspect")), Some(12900));
    assert_eq!(f.tokens(stage("inspect.fork")), Some(900));

    let mut live = LiveArea::with_backend(TestBackend::new(120, 40), 120, 40);
    live.show_runs();
    screen_app::compose(&mut live, &f.app, None).unwrap();
    let rows: Vec<String> = live
        .backend()
        .buffer()
        .content
        .chunks(120)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect())
        .collect();
    let shell = rows.iter().find(|row| row.contains("shell")).unwrap();
    assert!(
        shell
            .split_whitespace()
            .rev()
            .take(4)
            .all(|cell| cell == "-"),
        "{shell}"
    );
    assert!(rows.iter().any(|row| row.contains("12,900")), "{rows:?}");
    let root = rows
        .iter()
        .find(|row| row.contains(&id) && row.contains("$0.3750"))
        .unwrap();
    let tree_cells = root.split('◆').next().unwrap();
    let cells = tree_cells.split_whitespace().collect::<Vec<_>>();
    assert!(
        cells
            .windows(4)
            .any(|cells| cells == ["12,900", "30", "3", "$0.3750"]),
        "{root}"
    );
}

#[test]
fn parallel_total_includes_both_children_and_its_own_usage() {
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
    assert_eq!(parallel.cost_usd, Some(0.375));
    assert_eq!(
        tree.usage.totals[&RowKey::Child(right)].prompt_tokens,
        Some(200)
    );
}

#[test]
fn child_stage_paths_do_not_leak_into_unrelated_parent_rows() {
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
}

#[test]
fn descendant_commit_refreshes_and_stale_snapshot_cannot_regress_rows() {
    let mut f = Fixture::new();
    let id = f.gremlin.id.to_string();
    f.commit(&id, "inspect.agent", "a", 12000);
    assert!(f.tree().take_usage_request().is_some());
    let stale = f.read();
    f.apply(f.read());
    assert!(f.tree().take_usage_request().is_none());
    let child = f.child.clone();
    let committed = f.commit(&child, "work", "b", 800);
    f.pushed(&child, committed);
    assert!(f.tree().take_usage_request().is_some());
    f.apply(f.read());
    f.apply(stale);
    assert_eq!(f.tokens(RowKey::Root), Some(12800));
    assert_eq!(f.tokens(stage("inspect")), Some(12800));
    assert_eq!(f.tokens(RowKey::Child(child)), Some(800));
    assert!(f.tree().take_usage_request().is_none());
}

#[test]
fn switched_follow_subscription_and_closed_results_are_dropped() {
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
}

#[test]
fn failed_read_preserves_totals_and_releases_inflight_request() {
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
    let failed = store_queries::read_watch_usage(&f.gremlin, scopes);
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
}

#[test]
fn three_commits_during_read_coalesce_into_one_followup() {
    let mut f = Fixture::new();
    assert!(f.tree().take_usage_request().is_some());
    let before = f.read();
    let child = f.child.clone();
    for (request, tokens) in [("a", 12000), ("b", 800), ("c", 100)] {
        let usage = f.commit(&child, "work", request, tokens);
        f.pushed(&child, usage);
        assert!(f.tree().take_usage_request().is_none());
    }
    f.apply(before);
    let scopes = f.tree().take_usage_request().expect("one queued refresh");
    assert!(f.tree().take_usage_request().is_none());
    let refreshed = store_queries::read_watch_usage(&f.gremlin, scopes).unwrap();
    assert_eq!(refreshed.revision, 3);
    f.apply(refreshed);
    assert_eq!(f.tokens(RowKey::Root), Some(12900));
    assert_eq!(f.tokens(stage("inspect.fork")), Some(12900));
    assert!(f.tree().take_usage_request().is_none(), "no third read");
}
