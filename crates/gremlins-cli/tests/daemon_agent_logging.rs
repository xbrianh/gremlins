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
    io::{Read, Write},
    net::TcpListener,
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

/// Return a single empty completion. This deliberately exercises the agent's
/// empty-turn warning/exhaustion path, not a synthetic LogLine producer.
fn scripted_peer() -> (String, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let peer = std::thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        Instant::now() < deadline,
                        "agent never requested a completion"
                    );
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("accept: {error}"),
            }
        };
        // Accepted sockets inherit the listener's non-blocking mode on some platforms.
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let mut request = Vec::new();
        let mut byte = [0];
        while !request.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            request.push(byte[0]);
        }
        let headers = String::from_utf8(request).unwrap();
        let length: usize = headers
            .lines()
            .find_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().unwrap())
            })
            .expect("completion request content length");
        let mut body = vec![0; length];
        stream.read_exact(&mut body).unwrap();
        let body = concat!(
            "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"scripted\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"scripted\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":0,\"total_tokens\":1}}}\n\n",
            "data: [DONE]\n\n"
        );
        write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    });
    (format!("http://{address}/v1"), peer)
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
    let (url, peer) = scripted_peer();
    std::env::set_var("OPENAI_BASE_URL", url);
    std::env::set_var("OPENAI_API_KEY", "scripted-not-a-secret");
    let definition_path = root.join("agent.json5");
    // Backends are pooled by model URI; each peer needs a fresh backend URL.
    fs::write(
        &definition_path,
        serde_json::to_string(&serde_json::json!({
            "default_model": format!("openai/scripted-{phase}"),
            "stages": [{"name": "scripted", "type": "agent", "prompts": ["Return an empty completion."]}]
        })).unwrap(),
    )
    .unwrap();
    let definition = StaticDefinition::from_json5_file(&definition_path, None, None).unwrap();
    let mut run = Gremlin::init(
        &format!("agent-log-{phase}"),
        &definition_path,
        &definition,
        &HashMap::new(),
        None,
        &GremlinConfig::default(),
    )
    .unwrap();
    // Direct Gremlin::run does not start the supervisor's run-log writer.
    // Capture its public run subscription and encode the same LogRecord format.
    let (_subscription, receiver) = gremlins::events::subscribe_run(run.id.as_str());
    let gremlins::events::ReceiverHalf::Lossless(mut receiver) = receiver else {
        unreachable!()
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // The run subscription retains all events.
    let _ = runtime.block_on(async { run.run(None).await });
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
    for entry in daemon.lines() {
        let corr = entry.split_whitespace().nth(2).expect("daemon correlation");
        assert!(
            !corr.starts_with("r:"),
            "run record leaked into daemon log: {entry}"
        );
    }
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
            assert_eq!(
                daemon
                    .lines()
                    .filter(|entry| entry.ends_with(line.as_str())
                        && entry.contains(&format!("r:{}", run.id.as_str())))
                    .count(),
                0,
                "run LogLine leaked into daemon log: {line}\n{daemon}"
            );
        }
    }
    for (record, line) in agent_lines {
        assert_eq!(
            daemon
                .lines()
                .filter(|entry| entry.ends_with(line.as_str()))
                .count(),
            0,
            "agent run event leaked into daemon log: {daemon}"
        );
        assert!(
            record.corr_id.daemon().is_none(),
            "run log contains daemon correlation: {blob}"
        );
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
        assert!(
            !warning.contains(&format!("r:{}", run.id.as_str())),
            "warning should be daemon-scoped: {warning}"
        );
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
