//! Bus lifecycle updates and their coordinator effects.

use gremlins::{events::EventKind, log_record::LogRecord};

use super::app::App;
use super::watch_seed::WatchSeeds;

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) enum FollowLifecycle {
    #[default]
    None,
    Started,
    Terminal,
    Removed,
}

/// Coordinator effects that require resources outside the run-list model.
#[derive(Default)]
pub(super) struct BusEffects {
    pub(super) follow_lifecycle: FollowLifecycle,
    pub(super) refresh_status: bool,
}

/// Observe live boundaries before applying run-list lifecycle updates.
pub(super) fn apply(app: &mut App, watch_seeds: &mut WatchSeeds, record: LogRecord) -> BusEffects {
    if matches!(&record.event, EventKind::StageBoundary { .. }) {
        if let Ok(value) = serde_json::to_value(&record) {
            watch_seeds.on_frame(None, &value);
            app.observe_lifecycle_frame(&value);
        }
    }
    apply_bus_record(app, record)
}

/// Apply control-socket lifecycle events using only their correlation identity.
fn apply_bus_record(app: &mut App, record: LogRecord) -> BusEffects {
    let Some(run) = record.corr_id.run().map(str::to_owned) else {
        return BusEffects::default();
    };
    let following = app.watch_following.as_deref() == Some(run.as_str());
    let mut effects = BusEffects::default();
    match record.event {
        EventKind::RunStarted { definition, stage } => {
            log::info!("[run started] ({definition}) stage={stage}");
            if following {
                effects.follow_lifecycle = FollowLifecycle::Started;
            }
            app.on_run_started(run, definition, stage);
            effects.refresh_status = true;
        }
        EventKind::RunCompleted { exit_code } => {
            if following {
                app.watch_follow_error = None;
            }
            log::info!("[run completed] (exit {exit_code})");
            if following {
                effects.follow_lifecycle = FollowLifecycle::Terminal;
            }
            app.on_run_completed(run);
            effects.refresh_status = true;
        }
        EventKind::RunFailed { exit_code, error } => {
            if following {
                app.watch_follow_error = None;
            }
            let err_detail = error.as_deref().unwrap_or("");
            if err_detail.is_empty() {
                log::info!("[run failed] (exit {exit_code})");
            } else {
                log::info!("[run failed] (exit {exit_code}): {err_detail}");
            }
            if following {
                effects.follow_lifecycle = FollowLifecycle::Terminal;
            }
            app.on_run_failed(run);
            effects.refresh_status = true;
        }
        EventKind::RunStopped {} => {
            if following {
                app.watch_follow_error = None;
            }
            log::info!("[run stopped]");
            if following {
                effects.follow_lifecycle = FollowLifecycle::Terminal;
            }
            app.on_run_stopped(run);
            effects.refresh_status = true;
        }
        EventKind::RunRemoved {} => {
            log::info!("[run removed]");
            if following {
                effects.follow_lifecycle = FollowLifecycle::Removed;
            }
            app.on_run_removed(&run);
            effects.refresh_status = true;
        }
        EventKind::StageTransition { stage, sub_stage } => {
            log::info!("[{run}] stage → {stage}, sub_stage={:?}", sub_stage);
            app.on_stage_transition(run, stage, sub_stage);
        }
        EventKind::UsageCommitted { revision, usage } => {
            if let Some(tree) = &mut app.watch_tree {
                if tree.covers_run(&run) {
                    tree.request_usage();
                }
            }
            app.run_with_retained_usage(&run)
                .apply_pushed_usage(revision, usage);
        }
        EventKind::Bail { reason } => log::info!("[{run}] bail: {reason}"),
        EventKind::TokenUsage {
            last_prompt_tokens,
            last_cached_input_tokens,
            ..
        } => {
            app.on_token_usage(run, last_prompt_tokens, last_cached_input_tokens);
        }
        _ => {}
    }
    effects
}

#[cfg(test)]
mod bus_record_tests {
    use super::super::render_context::{LiveExecution, Target};
    use super::super::store_queries;
    use super::*;

    fn record(run: &str, event: serde_json::Value) -> LogRecord {
        LogRecord::decode(
            &serde_json::json!({
                "ts":0,"seq":1,"corr_id":format!("r:{run}"),"event":event
            })
            .to_string(),
        )
        .unwrap()
    }

    #[test]
    fn bus_records_update_only_the_correlated_run() {
        let mut app = App::new("test-project".to_owned());
        let effects = apply_bus_record(
            &mut app,
            record(
                "A",
                serde_json::json!({
                    "type":"run_started","definition":"def","stage":"work"
                }),
            ),
        );
        assert!(effects.refresh_status);
        assert_eq!(app.active_runs["A"].status, "running");
        apply_bus_record(
            &mut app,
            record(
                "A",
                serde_json::json!({
                    "type":"token_usage","prompt_tokens":42,"turns":1,"last_prompt_tokens":null,"last_cached_input_tokens":null
                }),
            ),
        );
        assert_eq!(app.active_runs["A"].prompt_tokens, None);
        apply_bus_record(
            &mut app,
            record(
                "B",
                serde_json::json!({"type":"run_completed","exit_code":0}),
            ),
        );
        assert_eq!(app.active_runs["A"].status, "running");
        app.watch_following = Some("A".into());
        app.watch_follow_error = Some("old error".into());
        apply_bus_record(
            &mut app,
            record(
                "A",
                serde_json::json!({"type":"run_completed","exit_code":0}),
            ),
        );
        assert_eq!(app.active_runs["A"].status, "done");
        assert!(app.watch_follow_error.is_none());
        let effects = apply_bus_record(
            &mut app,
            record("A", serde_json::json!({"type":"run_removed"})),
        );
        assert!(effects.refresh_status);
        assert_eq!(effects.follow_lifecycle, FollowLifecycle::Removed);
        assert!(!app.active_runs.contains_key("A"));
    }

    fn usage_event(revision: u64) -> serde_json::Value {
        serde_json::json!({
            "type":"usage_committed", "revision":revision,
            "usage":{
                "revision":revision,
                "prompt_tokens":100, "completion_tokens":20, "reasoning_tokens":5,
                "cached_input_tokens":40, "cache_creation_input_tokens":10,
                "turns":3
            }
        })
    }

    fn populated_run() -> super::super::render_context::ActiveRun {
        super::super::render_context::ActiveRun {
            status: "running".into(),
            stage: "work".into(),
            sub_stage: "agent".into(),
            definition: "def".into(),
            project_root: Some("project".into()),
            usage_revision: Some(7),
            prompt_tokens: Some(1),
            completion_tokens: Some(2),
            reasoning_tokens: Some(3),
            cached_input_tokens: Some(4),
            cache_creation_input_tokens: Some(5),
            turns: Some(6),
            last_prompt_tokens: Some(80),
            last_cached_input_tokens: Some(30),
            ..Default::default()
        }
    }

    fn assert_no_effects(effects: BusEffects) {
        assert!(!effects.refresh_status);
        assert_eq!(effects.follow_lifecycle, FollowLifecycle::None);
    }

    fn assert_live_context_preserved(app: &App) {
        let run = &app.active_runs["A"];
        assert_eq!(run.status, "running");
        assert_eq!(run.stage, "work");
        assert_eq!(run.sub_stage, "agent");
        assert_eq!(run.definition, "def");
        assert_eq!(run.project_root, Some("project".into()));
        assert_eq!(run.last_prompt_tokens, Some(80));
        assert_eq!(run.last_cached_input_tokens, Some(30));
        assert_eq!(app.watch_following.as_deref(), Some("A"));
        assert_eq!(app.watch_follow_error.as_deref(), Some("old error"));
    }

    #[test]
    fn complete_usage_committed_immediately_replaces_totals_without_effects() {
        let mut app = App::new("test-project".to_owned());
        app.active_runs.insert("A".into(), populated_run());
        app.watch_following = Some("A".into());
        app.watch_follow_error = Some("old error".into());
        assert_no_effects(apply_bus_record(&mut app, record("A", usage_event(8))));
        let run = &app.active_runs["A"];
        assert_eq!(run.usage_revision, Some(8));
        assert_eq!(run.prompt_tokens, Some(100));
        assert_eq!(run.completion_tokens, Some(20));
        assert_eq!(run.reasoning_tokens, Some(5));
        assert_eq!(run.cached_input_tokens, Some(40));
        assert_eq!(run.cache_creation_input_tokens, Some(10));
        assert_eq!(run.turns, Some(3));
        assert_live_context_preserved(&app);

        assert_no_effects(apply_bus_record(
            &mut app,
            record(
                "A",
                serde_json::json!({"type":"usage_committed", "revision":9, "usage":{"revision":9}}),
            ),
        ));
        let run = &app.active_runs["A"];
        assert_eq!(run.usage_revision, Some(9));
        assert_eq!(run.prompt_tokens, None);
        assert_eq!(run.completion_tokens, None);
        assert_eq!(run.reasoning_tokens, None);
        assert_eq!(run.cached_input_tokens, None);
        assert_eq!(run.cache_creation_input_tokens, None);
        // Replacement resets unknown turns to zero,
        // matching the existing listing replacement semantics.
        assert_eq!(run.turns, Some(0));
        assert_live_context_preserved(&app);
    }

    #[test]
    fn recreated_chat_seeds_retained_usage_before_live_revision_checks() {
        let mut app = App::new("test-project".to_owned());
        app.set_chat_run_id("A".into());
        app.active_runs.insert("A".into(), populated_run());
        for revision in [0, 6, 7] {
            app.on_run_removed("A");
            apply_bus_record(&mut app, record("A", usage_event(revision)));
            let run = &app.active_runs["A"];
            assert_eq!(run.usage_revision, Some(7));
            assert_eq!(run.prompt_tokens, Some(1));
            assert_eq!(run.completion_tokens, Some(2));
            assert_eq!(run.reasoning_tokens, Some(3));
            assert_eq!(run.cached_input_tokens, Some(4));
            assert_eq!(run.cache_creation_input_tokens, Some(5));
            assert_eq!(run.turns, Some(6));
        }
        app.on_run_removed("A");
        apply_bus_record(&mut app, record("B", usage_event(0)));
        assert_eq!(app.active_runs["B"].prompt_tokens, Some(100));
        apply_bus_record(&mut app, record("A", usage_event(8)));
        assert_eq!(app.active_runs["A"].usage_revision, Some(8));
        assert_eq!(app.active_runs["A"].prompt_tokens, Some(100));
    }

    #[test]
    fn usage_committed_ignores_stale_and_equal_revisions() {
        let mut app = App::new("test-project".to_owned());
        app.active_runs.insert("A".into(), populated_run());
        let before = format!("{:?}", app.active_runs["A"]);
        for revision in [0, 6, 7] {
            assert_no_effects(apply_bus_record(
                &mut app,
                record("A", usage_event(revision)),
            ));
            assert_eq!(format!("{:?}", app.active_runs["A"]), before);
        }
    }

    #[test]
    fn usage_committed_accepts_initial_zero_revision_only_for_correlated_run() {
        let mut app = App::new("test-project".to_owned());
        app.active_runs.insert("A".into(), populated_run());
        let before = format!("{:?}", app.active_runs["A"]);
        assert_no_effects(apply_bus_record(&mut app, record("B", usage_event(0))));
        assert_eq!(app.active_runs.len(), 2);
        assert_eq!(format!("{:?}", app.active_runs["A"]), before);
        let run = &app.active_runs["B"];
        assert_eq!(run.usage_revision, Some(0));
        assert_eq!(run.prompt_tokens, Some(100));
        assert_eq!(run.completion_tokens, Some(20));
        assert_eq!(run.reasoning_tokens, Some(5));
        assert_eq!(run.cached_input_tokens, Some(40));
        assert_eq!(run.cache_creation_input_tokens, Some(10));
        assert_eq!(run.turns, Some(3));
        assert!(run.status.is_empty());
        assert!(run.stage.is_empty());
        assert!(run.sub_stage.is_empty());
        assert!(run.definition.is_empty());
        assert_eq!(run.project_root, None);
        assert_eq!(run.last_prompt_tokens, None);
        assert_eq!(run.last_cached_input_tokens, None);
    }

    #[test]
    fn terminal_records_clear_only_the_followed_runs_error() {
        let mut app = App::new("test-project".to_owned());
        app.on_run_started("A".into(), "def".into(), "work".into());
        app.watch_following = Some("A".into());
        app.watch_follow_error = Some("error".into());
        apply_bus_record(
            &mut app,
            record("B", serde_json::json!({"type":"run_stopped"})),
        );
        assert_eq!(app.watch_follow_error.as_deref(), Some("error"));
        apply_bus_record(
            &mut app,
            record("A", serde_json::json!({"type":"run_stopped"})),
        );
        assert_eq!(app.active_runs["A"].status, "stopped");
        assert!(app.watch_follow_error.is_none());
        app.watch_follow_error = Some("error".into());
        apply_bus_record(
            &mut app,
            record(
                "A",
                serde_json::json!({"type":"run_failed", "exit_code":1, "error":"failure"}),
            ),
        );
        assert_eq!(app.active_runs["A"].status, "failed");
        assert!(app.watch_follow_error.is_none());
    }

    fn boundary(run: &str, invocation: &str, active: bool) -> LogRecord {
        record(
            run,
            serde_json::json!({
                "type":"stage_boundary", "stage":"work", "stage_type":"agent",
                "stage_run_id":invocation, "active":active
            }),
        )
    }

    #[test]
    fn apply_boundaries_preserves_sibling_invocations_and_returns_no_effects() {
        let mut app = App::new("test-project".to_owned());
        let mut seeds = WatchSeeds::default();
        for invocation in ["one", "two"] {
            let effects = apply(&mut app, &mut seeds, boundary("A", invocation, true));
            assert_eq!(effects.follow_lifecycle, FollowLifecycle::None);
            assert!(!effects.refresh_status);
        }
        assert_eq!(app.live_executions.len(), 2);
        apply(&mut app, &mut seeds, boundary("A", "one", false));
        assert_eq!(app.live_executions.len(), 1);
        assert_eq!(
            app.live_executions.values().next().unwrap().stage_run_id,
            "two"
        );
        apply(&mut app, &mut seeds, boundary("A", "two", false));
        assert!(app.live_executions.is_empty());
    }

    #[test]
    fn apply_returns_run_lifecycle_effects() {
        let mut app = App::new("test-project".to_owned());
        let mut seeds = WatchSeeds::default();
        let effects = apply(
            &mut app,
            &mut seeds,
            record(
                "A",
                serde_json::json!({
                    "type":"run_started", "definition":"def", "stage":"work"
                }),
            ),
        );
        assert!(effects.refresh_status);
        assert_eq!(effects.follow_lifecycle, FollowLifecycle::None);
        assert_eq!(app.active_runs["A"].status, "running");
        app.watch_following = Some("A".into());
        let effects = apply(
            &mut app,
            &mut seeds,
            record(
                "A",
                serde_json::json!({
                    "type":"run_removed"
                }),
            ),
        );
        assert!(effects.refresh_status);
        assert_eq!(effects.follow_lifecycle, FollowLifecycle::Removed);
        assert!(!app.active_runs.contains_key("A"));
    }

    #[test]
    fn follow_lifecycle_is_correlated_to_the_followed_run() {
        for (event, expected) in [
            (
                serde_json::json!({"type":"run_started", "definition":"def", "stage":"work"}),
                FollowLifecycle::Started,
            ),
            (
                serde_json::json!({"type":"run_completed", "exit_code":0}),
                FollowLifecycle::Terminal,
            ),
            (
                serde_json::json!({"type":"run_failed", "exit_code":1, "error":"failure"}),
                FollowLifecycle::Terminal,
            ),
            (
                serde_json::json!({"type":"run_stopped"}),
                FollowLifecycle::Terminal,
            ),
            (
                serde_json::json!({"type":"run_removed"}),
                FollowLifecycle::Removed,
            ),
        ] {
            for followed in [None, Some("B"), Some("A")] {
                let mut app = App::new("test-project".to_owned());
                app.watch_following = followed.map(str::to_owned);
                let effects = apply_bus_record(&mut app, record("A", event.clone()));
                assert!(effects.refresh_status);
                if followed == Some("A") {
                    assert_eq!(effects.follow_lifecycle, expected);
                } else {
                    assert_eq!(effects.follow_lifecycle, FollowLifecycle::None);
                }
            }
        }
    }

    #[tokio::test]
    async fn apply_boundary_before_opened_prevents_stale_seed_resurrection() {
        let mut app = App::new("test-project".to_owned());
        let mut seeds = WatchSeeds::default();
        let run = "bus-events-seed-regression-nonexistent";
        let selector = Target::from_run(run);
        seeds.reconcile([(7, selector.clone())]);
        apply(&mut app, &mut seeds, boundary(run, "finished", true));
        apply(&mut app, &mut seeds, boundary(run, "finished", false));
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        seeds.opened(7, &sender);
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        let store_queries::ResultEvent::ActiveInvocations { request, .. } = result else {
            panic!("expected active invocation seed");
        };
        let stale = LiveExecution {
            run_id: run.into(),
            stage: "work".into(),
            stage_type: "agent".into(),
            stage_run_id: "finished".into(),
        };
        let unseen = LiveExecution {
            stage_run_id: "unseen".into(),
            ..stale.clone()
        };
        assert!(seeds.apply(
            &mut app.live_executions,
            request,
            Some(vec![stale.clone(), unseen.clone()])
        ));
        assert!(!app.live_executions.contains_key(&stale.key()));
        assert!(app.live_executions.contains_key(&unseen.key()));
    }
}
