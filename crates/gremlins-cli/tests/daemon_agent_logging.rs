//! A scripted HTTP peer drives the real agent loop and the serve-only logger.
//! Each case owns a process: logger installation, environment and stderr redirection
//! must not affect other integration tests.
#![cfg(unix)]

/// The inner unit tests run in the bin target only; here they expand to nothing.
macro_rules! daemon_logging_tests {
    ($($item:item)*) => {};
}

#[path = "../src/daemon_logging/mod.rs"]
#[allow(dead_code)] // `redirect_stderr` is only used by the bin and the unit tests
mod daemon_logging;

#[path = "support/scripted_peer.rs"]
mod scripted_peer;
use scripted_peer::scripted_peer;

use gremlins::{
    definition::StaticDefinition,
    events::EventKind,
    executor::{
        daemon_log_level,
        gremlin::{Gremlin, GremlinConfig},
    },
    log_record::LogRecord,
};
use std::{
    collections::HashMap,
    fs,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

const CHILD: &str = "GREMLINS_AGENT_LOGGING_CHILD";

#[test]
fn scripted_agent_logging_default_debug_and_warn() {
    for level in [None, Some("debug"), Some("warn")] {
        let root = tempfile::tempdir().unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "scripted_agent_logging_child", "--nocapture"])
            .env(CHILD, root.path())
            .env("HOME", root.path())
            .env("GREMLINS_SANDBOX_ROOT", root.path())
            .env_remove("GREMLINS_PROJECT_ROOT")
            .env("GREMLINS_COMPLETION_NUDGE_BUDGET", "0")
            .env_remove("GREMLINS_LOG_LEVEL");
        if let Some(level) = level {
            command.env("GREMLINS_LOG_LEVEL", level);
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "level={level:?}\nstdout={}\nstderr={}\nredirected stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
            fs::read_to_string(root.path().join("executor.stderr.log")).unwrap_or_default(),
        );
    }
}

fn wait_for_log(path: &Path, marker: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let text = fs::read_to_string(path).unwrap_or_default();
        if text.contains(marker) {
            return text;
        }
        assert!(
            Instant::now() < deadline,
            "missing {marker:?} in {}:\n{text}",
            path.display()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn scripted_agent_logging_child() {
    let Some(root) = std::env::var_os(CHILD) else {
        return;
    };
    let root = Path::new(&root);
    std::env::set_current_dir(root).unwrap();
    for args in [
        vec!["init", "-q"],
        vec![
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "user.name=Test",
            "commit",
            "--allow-empty",
            "-qm",
            "initial",
        ],
    ] {
        assert!(Command::new("git").args(args).status().unwrap().success());
    }
    daemon_logging::install();
    let _log_writer = daemon_logging::start(root).unwrap();
    let initial = std::env::var("GREMLINS_LOG_LEVEL")
        .ok()
        .map(|value| value.parse().unwrap())
        .unwrap_or(log::LevelFilter::Info);
    assert_eq!(daemon_log_level::current(), initial);
    // Reuse the logger and writer across live changes, including raising the
    // level after it has been lowered. Keep the original environment cases.
    for (phase, level) in [
        initial,
        log::LevelFilter::Warn,
        log::LevelFilter::Debug,
        log::LevelFilter::Info,
        log::LevelFilter::Error,
        log::LevelFilter::Off,
        log::LevelFilter::Debug,
    ]
    .into_iter()
    .enumerate()
    {
        let previous = daemon_log_level::current();
        assert_eq!(daemon_log_level::set(level), previous);
        assert_eq!(daemon_log_level::current(), level);
        exercise_agent_level(root, phase, level);
    }
}

fn exercise_agent_level(root: &Path, phase: usize, level: log::LevelFilter) {
    let log_path = root.join("executor.log");
    let start = fs::read_to_string(&log_path).unwrap_or_default().len();
    // Keep exercising the real empty-turn warning/exhaustion path.
    let (url, peer) = scripted_peer(None);
    std::env::set_var("OPENAI_BASE_URL", url);
    std::env::set_var("OPENAI_API_KEY", "scripted-not-a-secret");
    let definition_path = root.join("agent.json");
    // Backends are pooled by model URI; each peer needs a fresh backend URL.
    fs::write(
        &definition_path,
        serde_json::to_string(&serde_json::json!({
            "default_model": format!("openai/scripted-{phase}"),
            "stages": [{"name": "scripted", "type": "agent", "prompt": ["Return an empty completion."]}]
        })).unwrap(),
    )
    .unwrap();
    let definition = StaticDefinition::from_source_file(
        &definition_path,
        None,
        &gremlins::config::Config::default(),
    )
    .unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (_subscription, mut receiver) = runtime.block_on(async {
        let run = Gremlin::init(
            &format!("agent-log-{phase}"),
            &definition_path,
            &definition,
            &HashMap::new(),
            None,
            &GremlinConfig::default(),
            std::sync::Arc::new(gremlins::config::Config::default()),
            "test",
        )
        .await
        .unwrap();
        // Direct Gremlin::run does not start the supervisor's run-log writer.
        // Capture its public run subscription and encode the same LogRecord format.
        let (subscription, receiver) = gremlins::events::subscribe_run(run.id().as_str());
        let gremlins::events::ReceiverHalf::Lossless(receiver) = receiver else {
            unreachable!()
        };
        // The run subscription retains all events.
        let _ = run.run(None).await.into_outcome();
        (subscription, receiver)
    });
    peer.join().unwrap();
    let mut blob = String::new();
    while let Ok(event) = receiver.try_recv() {
        let record = LogRecord {
            ts: event.ts().wall_millis(),
            seq: event.seq(),
            corr_id: event.corr_id().clone(),
            model: event.context().model.clone(),
            task_kind: event.context().task_kind.clone(),
            event: event.kind().clone(),
        };
        blob.push_str(&serde_json::to_string(&record).unwrap());
        blob.push('\n');
    }
    let records: Vec<LogRecord> = blob
        .lines()
        .map(|line| LogRecord::decode(line).unwrap())
        .collect();
    let info_enabled = level >= log::LevelFilter::Info;
    // Wait for the lossless writer before changing levels in the next phase.
    let marker = format!("agent-logging-drained-{phase}");
    // Off suppresses even the drain marker; enable Error only after the run.
    if level == log::LevelFilter::Off {
        daemon_log_level::set(log::LevelFilter::Error);
    }
    log::error!(target: "gremlins_cli", "{marker}");
    let text = wait_for_log(&log_path, &marker);
    if level == log::LevelFilter::Off {
        daemon_log_level::set(level);
    }
    assert_eq!(daemon_log_level::current(), level);
    let daemon = &text[start..];
    assert!(!records.is_empty(), "empty run event log");
    if level == log::LevelFilter::Off {
        assert_eq!(
            daemon.lines().count(),
            1,
            "only drain marker may follow off: {daemon}"
        );
    }
    let agent_lines: Vec<_> = records
        .iter()
        .filter_map(|record| match &record.event {
            EventKind::LogLine { line, .. }
                if line.contains("final:") || line.contains("summary:") =>
            {
                Some((record, line))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        agent_lines.len(),
        2,
        "expected actual final and summary emitters: {blob}"
    );
    for record in &records {
        if let EventKind::LogLine { level, line } = &record.event {
            let expected = if line.starts_with("stream anomaly [") {
                gremlins::events::LogLevel::Warn
            } else {
                gremlins::events::LogLevel::Info
            };
            assert_eq!(*level, expected);
        }
    }
    let warnings: Vec<_> = daemon
        .lines()
        .filter(|line| line.contains(" WARN ") && line.contains("empty turn:"))
        .collect();
    if level >= log::LevelFilter::Warn {
        assert!(!warnings.is_empty(), "{daemon}");
    } else {
        assert!(warnings.is_empty(), "{daemon}");
    }
    for warning in warnings {
        assert!(warning.contains("d:agent"), "{warning}");
    }
    assert!(
        records
            .iter()
            .all(|record| record.corr_id.daemon().is_none()),
        "daemon records leaked into run log: {blob}"
    );
    assert!(!blob.contains("agent-logging-drained"));
    if !info_enabled {
        assert!(!daemon.contains(" INFO "), "{daemon}");
    }
    let debug = level >= log::LevelFilter::Debug;
    assert_eq!(daemon.contains("turn complete: turn=0"), debug, "{daemon}");
    if !debug {
        assert!(!daemon.contains(" DEBUG "), "{daemon}");
    }
}
