//! Watch-side counterpart to gremlins' run_agent/pipeline_accounting_tests.rs.
//!
//! That test gates native A (12000) -> B (800), including B's committed-but-not-
//! returned interval. Reproduce those observation points here, through the bus
//! and snapshot handlers rather than calling App's usage methods directly.
//! Complete committed usage is pushed immediately; stale listings cannot undo it.
//! The native Scripted transport, install_test_backend, and executor test harness
//! are private and cfg(test)-only in the dependency; CLI dev-dependency features
//! do not expose them. This is a modeled trace, not a live pipeline/socket test.

use super::*;
use crate::tui::{app::App, store_queries, watch_seed::WatchSeeds};
use gremlins::{
    definition::StaticDefinition,
    executor::gremlin::{Gremlin, GremlinConfig, RunListing, RunUsage},
    log_record::LogRecord,
};
use serde_json::{json, Value};
use std::collections::HashMap;

fn listing(tokens: u64, turns: u64, revision: u64, status: &str, stage: &str) -> RunListing {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pipeline.json5");
    std::fs::write(&path, r#"{ default_model: "cmd/true", stages: [] }"#).unwrap();
    let definition = StaticDefinition::from_json5_file(&path, None, None).unwrap();
    let gremlin = Gremlin::init(
        "watch-pipeline",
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
    let mut view = gremlin.status_view();
    view.id = "pipeline".into();
    view.status = status.into();
    view.stage = stage.into();
    view.usage = RunUsage {
        revision: Some(revision),
        prompt_tokens: Some(tokens),
        turns: Some(turns),
        ..Default::default()
    };
    RunListing {
        view,
        launch_cmd: String::new(),
    }
}

struct Watch {
    app: App,
    seeds: WatchSeeds,
    seq: u64,
    generation: u64,
}

impl Watch {
    fn new() -> Self {
        let mut app = App::new();
        app.show_runs();
        app.watch_following = Some("pipeline".into());
        Self {
            app,
            seeds: WatchSeeds::default(),
            seq: 0,
            generation: 0,
        }
    }

    fn bus(&mut self, stage: Option<&str>, event: Value) -> BusEffects {
        self.seq += 1;
        let corr = stage.map_or_else(
            || "r:pipeline".to_owned(),
            |stage| format!("r:pipeline:s:{stage}"),
        );
        let record = LogRecord::decode(
            &json!({"ts":0,"seq":self.seq,"corr_id":corr,"event":event}).to_string(),
        )
        .unwrap();
        apply(&mut self.app, &mut self.seeds, record)
    }

    fn snapshot(&mut self, tokens: u64, turns: u64, revision: u64, status: &str, stage: &str) {
        let removed = store_queries::reconcile_store_snapshot(
            &mut self.app,
            self.generation,
            self.generation,
            &[listing(tokens, turns, revision, status, stage)],
        );
        assert!(removed.is_empty());
        self.generation += 1;
    }

    fn retained(&self, expected: u64) {
        let row = &self.app.active_runs["pipeline"];
        assert!(
            row.prompt_tokens.unwrap() >= 12000,
            "Watch regressed during B"
        );
        assert_eq!(row.prompt_tokens, Some(expected));
        assert_eq!(self.app.watch_following.as_deref(), Some("pipeline"));
    }
}

fn committed(tokens: u64, turns: u64, revision: u64) -> Value {
    let usage = RunUsage {
        revision: Some(revision),
        prompt_tokens: Some(tokens),
        turns: Some(turns),
        ..Default::default()
    };
    json!({"type":"usage_committed", "revision":revision, "usage":usage})
}

fn usage(tokens: u64, turns: u64, last: Option<u64>) -> Value {
    json!({
        "type":"token_usage", "prompt_tokens":tokens, "turns":turns,
        "cost_usd":null, "last_prompt_tokens":last, "last_cached_input_tokens":null
    })
}

#[test]
fn out_of_order_push_and_listing_preserve_usage_but_update_status() {
    let mut watch = Watch::new();
    watch.snapshot(12000, 1, 1, "running", "A");
    watch.bus(None, committed(12800, 3, 3));
    watch.bus(None, committed(800, 2, 2));
    watch.retained(12800);
    watch.snapshot(800, 2, 2, "done", "B");
    watch.retained(12800);
    let run = &watch.app.active_runs["pipeline"];
    assert_eq!(run.usage_revision, Some(3));
    assert_eq!(run.turns, Some(3));
    assert_eq!(run.status, "done");
}

#[test]
fn equal_and_unrevisioned_snapshots_apply_without_forgetting_revision() {
    let mut watch = Watch::new();
    watch.snapshot(12000, 1, 1, "running", "A");
    watch.bus(None, committed(12800, 3, 3));
    watch.snapshot(13000, 4, 3, "running", "B");
    watch.retained(13000);
    let mut unrevisioned = listing(14000, 5, 3, "done", "B");
    unrevisioned.view.usage.revision = None;
    store_queries::reconcile_store_snapshot(
        &mut watch.app,
        watch.generation,
        watch.generation,
        &[unrevisioned],
    );
    watch.retained(14000);
    assert_eq!(watch.app.active_runs["pipeline"].usage_revision, Some(3));
    assert_eq!(watch.app.active_runs["pipeline"].turns, Some(5));
    watch.bus(None, committed(800, 2, 2));
    watch.snapshot(800, 2, 2, "stopped", "B");
    watch.retained(14000);
    assert_eq!(watch.app.active_runs["pipeline"].status, "stopped");
    assert_eq!(watch.app.active_runs["pipeline"].usage_revision, Some(3));
}

#[test]
fn watch_pipeline_trace_retains_a_during_b_and_pushes_before_b_returns() {
    let mut watch = Watch::new();
    assert!(
        watch
            .bus(
                None,
                json!({
                    "type":"run_started", "definition":"two-native-stage-accounting", "stage":"A"
                })
            )
            .refresh_status
    );
    watch.snapshot(0, 0, 0, "running", "A");
    watch.bus(Some("A"), usage(12000, 1, Some(12000)));
    let effects = watch.bus(None, committed(12000, 1, 1));
    assert!(!effects.refresh_status);
    assert!(!effects.usage_committed);
    watch.retained(12000);
    assert_eq!(watch.app.active_runs["pipeline"].turns, Some(1));

    // B is gated before its completion: persisted totals still belong to A.
    watch.bus(
        None,
        json!({"type":"stage_transition", "stage":"B", "sub_stage":null}),
    );
    watch.retained(12000);
    watch.bus(
        Some("B"),
        json!({
            "type":"stage_boundary", "stage":"B", "stage_type":"agent",
            "stage_run_id":"B-invocation", "active":true
        }),
    );
    watch.retained(12000);
    watch.snapshot(12000, 1, 1, "running", "B");
    watch.retained(12000);

    // B's live native event is stage-local, not a replacement run total.
    watch.bus(Some("B"), usage(800, 1, Some(800)));
    watch.retained(12000);
    assert_eq!(
        watch.app.active_runs["pipeline"].last_prompt_tokens,
        Some(800)
    );
    watch.snapshot(12000, 1, 1, "running", "B");
    watch.retained(12000);

    // Stream drop commits B before backend return or RunCompleted.
    let effects = watch.bus(None, committed(12800, 2, 2));
    assert!(!effects.refresh_status);
    assert!(!effects.usage_committed);
    assert!(!effects.close_follow);
    watch.retained(12800);
    assert_eq!(watch.app.active_runs["pipeline"].turns, Some(2));

    // An in-flight listing from A must not roll back B's pushed total.
    watch.snapshot(12000, 1, 1, "running", "B");
    watch.retained(12800);
    assert_eq!(watch.app.active_runs["pipeline"].status, "running");
    assert_eq!(watch.app.active_runs["pipeline"].turns, Some(2));

    // Late stage-local and terminal events must not undo the pushed total.
    watch.bus(Some("B"), usage(800, 1, Some(800)));
    watch.retained(12800);
    watch.bus(
        Some("B"),
        json!({
            "type":"stage_boundary", "stage":"B", "stage_type":"agent",
            "stage_run_id":"B-invocation", "active":false
        }),
    );
    watch.retained(12800);
    let effects = watch.bus(None, committed(12800, 2, 2));
    assert!(!effects.refresh_status);
    assert!(!effects.usage_committed);
    watch.retained(12800);
    watch.bus(None, json!({"type":"run_completed", "exit_code":0}));
    watch.retained(12800);
    watch.snapshot(12800, 2, 2, "done", "B");
    watch.retained(12800);
    assert_eq!(watch.app.active_runs["pipeline"].status, "done");
    assert_eq!(
        watch.app.active_runs["pipeline"].last_prompt_tokens,
        Some(800)
    );
}
