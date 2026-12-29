use super::*;
use crate::clients::agent::scripted::{
    finished_turn, read_call, reply_turn, scripted_turn, task_call, LoopFixture,
};
use crate::events::{
    remove_run_log_level, set_run_log_level, subscribe_run, LogLevel, RunLogLevel,
};
use crate::test_support::drain_events;
use rig_core::test_utils::MockStreamEvent;

pub(super) struct DebugRun(String);

impl DebugRun {
    pub(super) fn new(run: &str) -> Self {
        set_run_log_level(run, RunLogLevel::Debug);
        Self(run.to_owned())
    }
}

impl Drop for DebugRun {
    fn drop(&mut self) {
        remove_run_log_level(&self.0);
    }
}

fn assert_textless_diagnostics(lines: &[(LogLevel, String)], turn: usize) {
    assert_eq!(lines.len(), 3, "summary, anomaly, raw: {lines:?}");
    assert_eq!(lines[0].0, LogLevel::Debug);
    let fields = lines[0]
        .1
        .strip_prefix("stream: ")
        .expect("stream summary prefix");
    assert!(fields.starts_with(&format!("turn={turn} ")), "{fields}");
    assert!(fields.contains(" text_len=0 "), "{fields}");
    assert!(fields.contains(" tool_calls=[Done] "), "{fields}");
    assert_eq!(
        lines[1],
        (
            LogLevel::Warn,
            format!("stream anomaly [done_without_text] {fields}")
        )
    );
    assert_eq!(lines[2].0, LogLevel::Debug);
    let raw = lines[2]
        .1
        .strip_prefix("stream raw: ")
        .expect("raw diagnostic prefix");
    serde_json::from_str::<serde_json::Value>(raw).expect("raw diagnostic must be JSON");
}

fn log_lines(rx: &mut crate::events::ReceiverHalf<EventKind>) -> Vec<(LogLevel, String)> {
    drain_events(rx)
        .into_iter()
        .filter_map(|event| match event.kind() {
            EventKind::LogLine { level, line } => Some((*level, line.clone())),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn read_then_reply_done_logs_two_stream_summaries_without_anomaly() {
    let run = format!("stream-log-{}", uuid::Uuid::new_v4());
    let _debug = DebugRun::new(&run);
    let (_subscription, mut rx) = subscribe_run(&run);
    let mut fixture = LoopFixture::new().identified(&run);
    let path = fixture.file("input.txt", "hello");
    let _result = fixture
        .run(
            "read and finish",
            [
                scripted_turn([read_call("read1", &path)]),
                reply_turn("Read complete", "done"),
            ],
        )
        .await;
    fixture.assert_request_count(2, "Read must be followed by the final reply");
    let lines = log_lines(&mut rx);
    let debug: Vec<_> = lines
        .iter()
        .filter(|(level, _)| *level == LogLevel::Debug)
        .collect();
    assert_eq!(debug.len(), 2, "one stream summary per turn: {lines:?}");
    for (index, (_, line)) in debug.iter().enumerate() {
        assert!(
            line.starts_with(&format!("stream: turn={} ", index)),
            "{line}"
        );
    }
    assert!(debug[0].1.contains(" tool_calls=[Read] "));
    assert!(debug[1].1.contains(" tool_calls=[Done] "));
    assert!(
        lines.iter().all(|(level, _)| *level != LogLevel::Warn),
        "ordinary tool-only turns are not anomalous: {lines:?}"
    );
}

#[tokio::test]
async fn textless_done_diagnostics_depend_on_delivered_answer() {
    for answer in [None, Some("The complete answer.")] {
        let run = format!("stream-log-{}", uuid::Uuid::new_v4());
        let _debug = DebugRun::new(&run);
        let (_subscription, mut rx) = subscribe_run(&run);
        let mut fixture = LoopFixture::new().identified(&run);
        let mut arguments = serde_json::json!({"summary": "summary fallback"});
        if let Some(answer) = answer {
            arguments["answer"] = answer.into();
        }
        let _result = fixture
            .run(
                "finish",
                [scripted_turn([MockStreamEvent::tool_call(
                    "done1", "Done", arguments,
                )])],
            )
            .await;
        let diagnostics: Vec<_> = log_lines(&mut rx)
            .into_iter()
            .filter(|(_, line)| line.starts_with("stream"))
            .collect();
        if answer.is_some() {
            assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
            assert_eq!(diagnostics[0].0, LogLevel::Debug);
            assert!(diagnostics[0].1.starts_with("stream: "));
        } else {
            assert_textless_diagnostics(&diagnostics, 0);
        }
    }
}

#[tokio::test]
async fn info_run_warns_without_debug_preview() {
    let run = format!("stream-log-{}", uuid::Uuid::new_v4());
    let (_subscription, mut rx) = subscribe_run(&run);
    let mut fixture = LoopFixture::new().identified(&run);
    let _result = fixture
        .run("finish", [finished_turn("done1", "summary fallback")])
        .await;
    let diagnostics: Vec<_> = log_lines(&mut rx)
        .into_iter()
        .filter(|(_, line)| line.starts_with("stream"))
        .collect();
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].0, LogLevel::Warn);
    assert!(diagnostics[0]
        .1
        .starts_with("stream anomaly [done_without_text]"));
}

#[tokio::test]
async fn stream_error_does_not_log_a_successful_stream_summary() {
    let run = format!("stream-log-{}", uuid::Uuid::new_v4());
    let _debug = DebugRun::new(&run);
    let (_subscription, mut rx) = subscribe_run(&run);
    let mut fixture = LoopFixture::new().identified(&run);
    fixture.script([vec![
        MockStreamEvent::text("partial"),
        MockStreamEvent::error("http://400: invalid request"),
    ]]);
    let opts = LoopOpts {
        classify_error: Some(|error| ClientError::Runtime {
            message: error.to_string(),
        }),
        ..loop_opts(None)
    };
    let result = fixture
        .execute(
            fixture.model.clone().erase(),
            "finish",
            CancelToken::new(),
            opts,
        )
        .await;
    assert!(result.is_err(), "a non-retryable stream error must fail");
    fixture.assert_request_count(1, "non-retryable errors must not retry");
    let lines = log_lines(&mut rx);
    assert!(
        lines.iter().all(|(level, _)| *level != LogLevel::Debug),
        "failed streams must not emit completion diagnostics: {lines:?}"
    );
}

#[tokio::test]
async fn nested_task_diagnostics_keep_child_route_and_order() {
    let run = format!("stream-log-{}", uuid::Uuid::new_v4());
    let _debug = DebugRun::new(&run);
    let (_subscription, mut rx) = subscribe_run(&run);
    let mut fixture = LoopFixture::new().identified(&run);
    fixture.script([
        scripted_turn([task_call("task1", "Scout", "finish child")]),
        finished_turn("child-done", "child complete"),
        reply_turn("parent complete", "done"),
    ]);
    let _result = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        fixture.finish("delegate"),
    )
    .await
    .expect("nested Task must terminate");
    fixture.assert_request_count(3, "parent and child turns");
    let events = drain_events(&mut rx);
    let child: Vec<_> = events
        .iter()
        .filter(|event| event.corr_id().task().is_some())
        .collect();
    assert!(!child.is_empty(), "missing child events");
    let corr = child[0].corr_id();
    let diagnostics: Vec<_> = child
        .iter()
        .filter_map(|event| match event.kind() {
            EventKind::LogLine { level, line } if line.starts_with("stream") => {
                assert_eq!(event.corr_id(), corr);
                assert_eq!(event.corr_id().launch(), Some("task1"));
                Some((*level, line.clone()))
            }
            _ => None,
        })
        .collect();
    assert_textless_diagnostics(&diagnostics, 0);
    let parent: Vec<_> = events
        .iter()
        .filter(|event| event.corr_id().task().is_none())
        .filter_map(|event| match event.kind() {
            EventKind::LogLine { level, line } if line.starts_with("stream") => {
                Some((*level, line.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        parent.len(),
        2,
        "child diagnostics must not leak: {parent:?}"
    );
    for (index, (level, line)) in parent.iter().enumerate() {
        assert_eq!(*level, LogLevel::Debug);
        assert!(
            line.starts_with(&format!("stream: turn={} ", index)),
            "{line}"
        );
    }
}

struct FallbackLogger(std::sync::Mutex<Vec<(log::Level, String)>>);

impl log::Log for FallbackLogger {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        self.0
            .lock()
            .unwrap()
            .push((record.level(), record.args().to_string()));
    }

    fn flush(&self) {}
}

#[test]
fn hook_debug_without_payload_uses_logger_not_run_route() {
    const CHILD: &str = "GREMLINS_HOOK_DEBUG_FALLBACK_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "clients::agent::agent_loop::stream_log_tests::hook_debug_without_payload_uses_logger_not_run_route",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "logger child failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    static LOGGER: FallbackLogger = FallbackLogger(std::sync::Mutex::new(Vec::new()));
    log::set_logger(&LOGGER).unwrap();
    log::set_max_level(log::LevelFilter::Debug);
    let run = format!("debug-fallback-{}", uuid::Uuid::new_v4());
    let _debug = DebugRun::new(&run);
    let (_subscription, mut rx) = subscribe_run(&run);
    let state = LoopState::new(
        None,
        "hi",
        None,
        test_ctx(None).prepopulated_conversation,
        0,
        0,
        false,
        InteractiveSession::unattached(),
        1,
        false,
        "",
        EventRoute::new(CorrId::new().with_run(&run), EventContext::default()),
        RunEmitter::silent(),
    );
    assert!(state.hook_debug_enabled());
    log::set_max_level(log::LevelFilter::Info);
    assert!(!state.hook_debug_enabled());
    log::set_max_level(log::LevelFilter::Debug);
    state.hook_debug(&run);
    assert!(
        LOGGER
            .0
            .lock()
            .unwrap()
            .iter()
            .any(|(level, message)| *level == log::Level::Debug && message == &run),
        "empty payload must fall back to log::debug"
    );
    assert!(drain_events(&mut rx).is_empty(), "no run event expected");
}
