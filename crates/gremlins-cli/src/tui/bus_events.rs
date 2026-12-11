//! Bus lifecycle updates and their coordinator effects.

use gremlins::{events::EventKind, log_record::LogRecord};

use super::app::App;
use super::watch_seed::WatchSeeds;

/// Coordinator effects that require resources outside the run-list model.
#[derive(Default)]
pub(super) struct BusEffects {
    pub(super) close_follow: bool,
    pub(super) refresh_status: bool,
    pub(super) usage_committed: bool,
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
            app.on_run_started(run, definition, stage);
            effects.refresh_status = true;
        }
        EventKind::RunCompleted { exit_code } => {
            if following {
                app.watch_follow_error = None;
            }
            log::info!("[run completed] (exit {exit_code})");
            app.on_run_completed(run);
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
            app.on_run_failed(run);
        }
        EventKind::RunStopped {} => {
            if following {
                app.watch_follow_error = None;
            }
            log::info!("[run stopped]");
            app.on_run_stopped(run);
        }
        EventKind::RunRemoved {} => {
            log::info!("[run removed]");
            effects.close_follow = following;
            app.on_run_removed(&run);
            effects.refresh_status = true;
        }
        EventKind::StageTransition { stage, sub_stage } => {
            log::info!("[{run}] stage → {stage}, sub_stage={:?}", sub_stage);
            app.on_stage_transition(run, stage, sub_stage);
        }
        EventKind::UsageCommitted {} => {
            effects.refresh_status = true;
            effects.usage_committed = true;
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
#[path = "pipeline_usage_tests.rs"]
mod pipeline_usage_tests;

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
        let mut app = App::new();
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
                    "type":"token_usage","prompt_tokens":42,"turns":1,
                    "cost_usd":null,"last_prompt_tokens":null,"last_cached_input_tokens":null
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
        assert!(effects.close_follow);
        assert!(!app.active_runs.contains_key("A"));
    }

    #[test]
    fn usage_committed_requests_status_refresh_without_closing_follow() {
        let mut app = App::new();
        app.watch_following = Some("A".into());
        let effects = apply_bus_record(
            &mut app,
            record("A", serde_json::json!({"type":"usage_committed"})),
        );
        assert!(effects.refresh_status);
        assert!(!effects.close_follow);
        assert!(app.active_runs.is_empty());
    }

    #[test]
    fn terminal_records_clear_only_the_followed_runs_error() {
        let mut app = App::new();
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
        let mut app = App::new();
        let mut seeds = WatchSeeds::default();
        for invocation in ["one", "two"] {
            let effects = apply(&mut app, &mut seeds, boundary("A", invocation, true));
            assert!(!effects.close_follow);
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
        let mut app = App::new();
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
        assert!(!effects.close_follow);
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
        assert!(effects.close_follow);
        assert!(!app.active_runs.contains_key("A"));
    }

    #[tokio::test]
    async fn apply_boundary_before_opened_prevents_stale_seed_resurrection() {
        let mut app = App::new();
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
            &selector,
            vec![stale.clone(), unseen.clone()]
        ));
        assert!(!app.live_executions.contains_key(&stale.key()));
        assert!(app.live_executions.contains_key(&unseen.key()));
    }
}
