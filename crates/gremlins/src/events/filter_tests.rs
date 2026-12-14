//! Integration coverage for producer-side run log filtering.
//! Lossless sends finish delivery before returning: no sleeps or receive timeouts.

use crate::events::{
    emit_corr_event, emit_corr_event_async, emit_corr_event_async_with_context,
    emit_corr_event_with_context, init_bus, remove_run_log_level, run_log_level, set_run_log_level,
    subscribe_run, CorrId, EventContext, EventKind, EventRoute, LogLevel, ModelCallUsage,
    ReceiverHalf, RunLogLevel, SubscriberRegistration, TryRecvError, UsageStats,
};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_RUN: AtomicU64 = AtomicU64::new(0);

/// Each test owns a disjoint run namespace, including when tests run in parallel.
struct Runs {
    root: String,
    overrides: Vec<String>,
}

impl Runs {
    fn new(label: &str) -> Self {
        Self {
            root: format!(
                "emit-filter-{label}-{}-{}",
                std::process::id(),
                NEXT_RUN.fetch_add(1, Ordering::Relaxed)
            ),
            overrides: Vec::new(),
        }
    }

    fn set(&mut self, run: &str, level: RunLogLevel) {
        self.overrides.push(run.to_owned());
        set_run_log_level(run, level);
    }
}

impl Drop for Runs {
    fn drop(&mut self) {
        for run in &self.overrides {
            remove_run_log_level(run);
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Path {
    Sync,
    Async,
    SyncContext,
    AsyncContext,
}

const PATHS: [Path; 4] = [
    Path::Sync,
    Path::Async,
    Path::SyncContext,
    Path::AsyncContext,
];
const SEVERITIES: [LogLevel; 4] = [
    LogLevel::Error,
    LogLevel::Warn,
    LogLevel::Info,
    LogLevel::Debug,
];

impl Path {
    async fn emit(self, corr: &CorrId, context: &EventContext, kind: EventKind) {
        match self {
            Self::Sync => emit_corr_event(corr, kind),
            Self::Async => emit_corr_event_async(corr, kind).await,
            Self::SyncContext => emit_corr_event_with_context(corr, context.clone(), kind),
            Self::AsyncContext => {
                emit_corr_event_async_with_context(corr, context.clone(), kind).await;
            }
        }
    }

    fn context(self, supplied: &EventContext) -> EventContext {
        match self {
            Self::Sync | Self::Async => EventContext::default(),
            Self::SyncContext | Self::AsyncContext => supplied.clone(),
        }
    }
}

fn context() -> EventContext {
    EventContext {
        model: Some("filter-provider/model".into()),
        task_kind: Some("implement".into()),
    }
}

fn detailed_corr(run: &str) -> CorrId {
    CorrId::new()
        .with_run(run)
        .with_stage("implement")
        .with_task("parent.child")
        .with_launch("filter-launch")
        .with_stage_run_id("filter-stage-run")
        .with_attempt(2)
        .with_turn(3)
        .with_tool("filter-tool")
}

fn assert_empty(events: &mut ReceiverHalf<EventKind>) {
    assert!(
        matches!(events.try_recv(), Err(TryRecvError::Empty)),
        "unexpected extra event (or closed receiver)"
    );
}

fn assert_event(
    events: &mut ReceiverHalf<EventKind>,
    corr: &CorrId,
    context: &EventContext,
    kind: &EventKind,
) {
    let event = events
        .try_recv()
        .expect("expected immediate lossless delivery");
    assert_eq!(event.corr_id(), corr);
    assert_eq!(event.context(), context);
    // EventKind has no PartialEq; compare the complete payload, not just its variant.
    assert_eq!(
        serde_json::to_value(event.kind()).unwrap(),
        serde_json::to_value(kind).unwrap()
    );
}

#[tokio::test]
async fn every_threshold_and_severity_on_all_four_emit_paths() {
    let mut runs = Runs::new("matrix");
    let run = runs.root.clone();
    let (_subscription, mut events) = subscribe_run(&run);
    let context = context();
    // Explicit truth table avoids reproducing the implementation's comparison logic.
    for (threshold, accepted) in [
        (RunLogLevel::Off, [false, false, false, false]),
        (RunLogLevel::Error, [true, false, false, false]),
        (RunLogLevel::Warn, [true, true, false, false]),
        (RunLogLevel::Info, [true, true, true, false]),
        (RunLogLevel::Debug, [true, true, true, true]),
    ] {
        runs.set(&run, threshold);
        // Run-only and richly scoped producers must use the same run policy.
        for corr in [CorrId::new().with_run(&run), detailed_corr(&run)] {
            for path in PATHS {
                for (severity, allowed) in SEVERITIES.into_iter().zip(accepted) {
                    let kind = EventKind::log_line(
                        severity,
                        format!("{threshold:?}/{path:?}/{severity:?}"),
                    );
                    path.emit(&corr, &context, kind.clone()).await;
                    if allowed {
                        assert_event(&mut events, &corr, &path.context(&context), &kind);
                    }
                    assert_empty(&mut events);
                }
            }
        }
    }
}

#[tokio::test]
async fn unregistered_runs_default_to_info_on_every_emit_path() {
    let runs = Runs::new("default");
    assert_eq!(run_log_level(&runs.root), RunLogLevel::Info);
    let corr = detailed_corr(&runs.root);
    let (_subscription, mut events) = subscribe_run(&runs.root);
    let context = context();
    for path in PATHS {
        for severity in SEVERITIES {
            let kind = EventKind::log_line(severity, format!("default/{path:?}/{severity:?}"));
            path.emit(&corr, &context, kind.clone()).await;
            if severity != LogLevel::Debug {
                assert_event(&mut events, &corr, &path.context(&context), &kind);
            }
            assert_empty(&mut events);
        }
    }
}

#[tokio::test]
async fn parent_subscription_receives_child_logs_with_inherited_and_overridden_levels() {
    let mut runs = Runs::new("parent-delivery");
    let root = runs.root.clone();
    let child = format!("{root}.fanout.1.child");
    runs.set(&root, RunLogLevel::Warn);
    let parent_corr = CorrId::new().with_run(&root);
    let child_corr = CorrId::new().with_run(&child);
    let (_subscription, mut events) = subscribe_run(&root);
    let context = context();

    for overridden in [false, true] {
        if overridden {
            runs.set(&child, RunLogLevel::Debug);
        }
        for corr in [&parent_corr, &child_corr] {
            for severity in [LogLevel::Info, LogLevel::Warn] {
                let kind = EventKind::log_line(severity, format!("{overridden}/{severity:?}"));
                emit_corr_event_with_context(corr, context.clone(), kind.clone());
                if severity == LogLevel::Warn || (overridden && corr == &child_corr) {
                    assert_event(&mut events, corr, &context, &kind);
                }
                assert_empty(&mut events);
            }
        }
        let transition = EventKind::StageTransition {
            stage: "review".into(),
            sub_stage: None,
        };
        emit_corr_event_with_context(&parent_corr, context.clone(), transition.clone());
        assert_event(&mut events, &parent_corr, &context, &transition);
        assert_empty(&mut events);
    }
}

#[tokio::test]
async fn captured_routes_observe_updates_and_closest_dot_ancestor_removal() {
    let mut runs = Runs::new("route");
    let root = runs.root.clone();
    let child = format!("{root}.child");
    let leaf = format!("{child}.leaf");
    let corr = detailed_corr(&leaf);
    let context = context();
    // Capture before registering any overrides. Policy must not be cached here.
    let route = EventRoute::new(corr.clone(), context.clone());
    let (_subscription, mut events) = subscribe_run(&leaf);

    // Each step exercises both captured-route entry points against current policy.
    for step in 0..9 {
        let expected = match step {
            0 => RunLogLevel::Info,
            1 => {
                runs.set(&root, RunLogLevel::Off);
                RunLogLevel::Off
            }
            2 => {
                runs.set(&child, RunLogLevel::Warn);
                RunLogLevel::Warn
            }
            3 => {
                runs.set(&leaf, RunLogLevel::Debug);
                RunLogLevel::Debug
            }
            4 => {
                runs.set(&leaf, RunLogLevel::Error);
                RunLogLevel::Error
            }
            5 => {
                remove_run_log_level(&leaf);
                RunLogLevel::Warn
            }
            6 => {
                remove_run_log_level(&child);
                RunLogLevel::Off
            }
            7 => {
                runs.set(&root, RunLogLevel::Debug);
                RunLogLevel::Debug
            }
            _ => {
                remove_run_log_level(&root);
                RunLogLevel::Info
            }
        };
        assert_eq!(run_log_level(&leaf), expected);
        let allowed = match expected {
            RunLogLevel::Off => [false, false, false, false],
            RunLogLevel::Error => [true, false, false, false],
            RunLogLevel::Warn => [true, true, false, false],
            RunLogLevel::Info => [true, true, true, false],
            RunLogLevel::Debug => [true, true, true, true],
        };
        for asynchronous in [false, true] {
            for (severity, accepted) in SEVERITIES.into_iter().zip(allowed) {
                let kind = EventKind::log_line(severity, format!("route/{step}/{asynchronous}"));
                if asynchronous {
                    route.emit_async(kind.clone()).await;
                } else {
                    route.emit(kind.clone());
                }
                if accepted {
                    assert_event(&mut events, &corr, &context, &kind);
                }
                assert_empty(&mut events);
            }
        }
    }
}

#[tokio::test]
async fn ancestor_filter_does_not_match_a_partial_dot_segment_or_another_run() {
    let mut runs = Runs::new("boundary");
    let root = runs.root.clone();
    let parent = format!("{root}.child");
    runs.set(&parent, RunLogLevel::Off);
    // Neither a sibling sharing a textual prefix nor another branch inherits Off.
    for run in [format!("{root}.children.leaf"), format!("{root}.other")] {
        let corr = detailed_corr(&run);
        let (_subscription, mut events) = subscribe_run(&run);
        for path in PATHS {
            let kind = EventKind::info(format!("boundary/{path:?}"));
            path.emit(&corr, &context(), kind.clone()).await;
            assert_event(&mut events, &corr, &path.context(&context()), &kind);
            assert_empty(&mut events);
        }
    }
}

fn usage() -> UsageStats {
    UsageStats {
        prompt_tokens: Some(12),
        completion_tokens: Some(5),
        cached_input_tokens: Some(3),
        cache_creation_input_tokens: None,
        reasoning_tokens: Some(1),
        turns: 1,
    }
}

#[tokio::test]
async fn off_only_filters_log_lines_not_lifecycle_stream_exec_errors_or_usage() {
    let mut runs = Runs::new("non-log");
    let root = runs.root.clone();
    runs.set(&root, RunLogLevel::Off);
    let run = format!("{root}.child");
    let corr = detailed_corr(&run);
    let context = context();
    let (_subscription, mut events) = subscribe_run(&run);
    let kinds = vec![
        EventKind::RunStarted {
            definition: "test".into(),
            stage: "implement".into(),
        },
        EventKind::RunCompleted { exit_code: 0 },
        EventKind::RunFailed {
            exit_code: 1,
            error: Some("failed".into()),
        },
        EventKind::RunStopped {},
        EventKind::RunRemoved {},
        EventKind::StageTransition {
            stage: "review".into(),
            sub_stage: None,
        },
        EventKind::TurnStarted {
            stage_run_id: "filter-stage-run".into(),
        },
        EventKind::StreamChunk {
            text: "stream".into(),
        },
        EventKind::ReasoningChunk {
            text: "reasoning".into(),
        },
        EventKind::StreamReset,
        EventKind::ExecOutput {
            is_stderr: true,
            text: "stderr".into(),
            ts: "now".into(),
        },
        EventKind::Error {
            message: "error".into(),
            turn: Some("turn".into()),
        },
        EventKind::SystemWarning {
            message: "warning".into(),
            turn: None,
        },
        EventKind::Bail {
            reason: "bail".into(),
        },
        EventKind::TokenUsage {
            usage: usage(),
            cost_usd: Some(0.01),
            last_prompt_tokens: Some(12),
            last_cached_input_tokens: Some(3),
        },
        EventKind::ModelCallUsage {
            usage: ModelCallUsage {
                request_id: "request".into(),
                request_kind: "test".into(),
                provider: "provider".into(),
                model: "model".into(),
                agent_id: run.clone(),
                reported: true,
                completed: true,
                raw: serde_json::json!({"tokens": 17}),
                usage: usage(),
            },
        },
    ];
    for path in PATHS {
        // Interleave a suppressed log to catch accidental over-broad bypasses.
        path.emit(
            &corr,
            &context,
            EventKind::log_line(LogLevel::Error, "suppressed"),
        )
        .await;
        for kind in &kinds {
            path.emit(&corr, &context, kind.clone()).await;
            assert_event(&mut events, &corr, &path.context(&context), kind);
            assert_empty(&mut events);
        }
    }
}

#[tokio::test]
async fn daemon_debug_logs_ignore_run_policy_on_every_emit_path() {
    let mut runs = Runs::new("daemon");
    let name = runs.root.clone();
    // Even an identically named run override must not affect a daemon identity.
    runs.set(&name, RunLogLevel::Off);
    let corr = CorrId::new().with_daemon(&name);
    let (_subscription, mut events) = init_bus()
        .subscribe(SubscriberRegistration::lossless(corr.clone()))
        .expect("lossless daemon subscription");
    let context = context();
    for path in PATHS {
        let kind = EventKind::log_line(LogLevel::Debug, format!("daemon/{path:?}"));
        path.emit(&corr, &context, kind.clone()).await;
        assert_event(&mut events, &corr, &path.context(&context), &kind);
        assert_empty(&mut events);
    }
}
