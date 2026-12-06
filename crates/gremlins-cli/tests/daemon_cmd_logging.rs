//! Real CLI cmd stream-json logging, with an isolated daemon for each threshold.
#![cfg(unix)]

use gremlins::{
    events::{EventKind, LogLevel},
    log_record::LogRecord,
};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

fn cli(root: &Path, level: Option<&str>) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_gremlins"));
    command
        .current_dir(root)
        .env("HOME", root)
        .env("GREMLINS_SANDBOX_ROOT", root)
        .env_remove("GREMLINS_LOG_LEVEL");
    if let Some(level) = level {
        command.env("GREMLINS_LOG_LEVEL", level);
    }
    command
}

fn init_repo(root: &Path) {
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
        assert!(Command::new("git")
            .args(args)
            .current_dir(root)
            .status()
            .unwrap()
            .success());
    }
}

fn scripted_definition(root: &Path) -> PathBuf {
    let script = root.join("agent.sh");
    fs::write(
        &script,
        r#"cat >/dev/null
printf '%s\n' '{"type":"user","message":{"content":[{"type":"tool_result","is_error":true,"content":"failed"},{"type":"tool_result","content":"ok"}]}}'
"#,
    )
    .unwrap();
    let model = format!(
        "cmd/sh -c 'sh \"$0\"' '{}' --output-format stream-json",
        script.display()
    );
    let definition = root.join("command.json5");
    let json = serde_json::json!({
        "default_model": model,
        "stages": [{
            "name": "scripted",
            "type": "agent",
            "prompts": ["Return the scripted tool results."]
        }]
    });
    fs::write(&definition, serde_json::to_string_pretty(&json).unwrap()).unwrap();
    definition
}

fn finished_run(state_root: &Path, deadline: Instant) -> PathBuf {
    loop {
        let finished = fs::read_dir(state_root)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| path.join("finished").exists());
        if let Some(path) = finished {
            return path;
        }
        assert!(Instant::now() < deadline, "run did not finish");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn scripted_cmd_logging_default_and_warn() {
    for level in [None, Some("warn")] {
        let root = tempfile::tempdir().unwrap();
        init_repo(root.path());
        let definition = scripted_definition(root.path());
        // Only child processes install the daemon logger or change the environment.
        let output = cli(root.path(), level)
            .arg("launch")
            .arg(&definition)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "level={level:?}\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let state_root = root.path().join("state");
        let deadline = Instant::now() + Duration::from_secs(30);
        let state_dir = finished_run(&state_root, deadline);
        // The finished marker alone does not prove the asynchronous log writer drained.
        let _lock = loop {
            if let Some(lock) =
                gremlins::executor::socket::GremlinsDaemonLock::try_acquire(&state_root).unwrap()
            {
                break lock;
            }
            assert!(Instant::now() < deadline, "daemon did not stop");
            std::thread::sleep(Duration::from_millis(20));
        };
        let daemon = fs::read_to_string(state_root.join("executor.log")).unwrap();
        let blob = fs::read_to_string(state_dir.join("log")).unwrap();
        let records: Vec<_> = blob
            .lines()
            .map(|line| LogRecord::decode(line).unwrap())
            .collect();
        assert!(!records.is_empty(), "empty run log");
        assert!(records
            .iter()
            .all(|record| record.corr_id.daemon().is_none()));

        for (expected_level, severity, message) in [
            (LogLevel::Warn, "WARN", "result ERROR: failed"),
            (LogLevel::Info, "INFO", "result: ok"),
        ] {
            let matching: Vec<_> = records
                .iter()
                .filter(|record| {
                    matches!(&record.event, EventKind::LogLine { line, .. } if line == message)
                })
                .collect();
            assert_eq!(
                matching.len(),
                1,
                "expected one run event: {message}\n{blob}"
            );
            let record = matching[0];
            let EventKind::LogLine { level: actual, .. } = &record.event else {
                unreachable!()
            };
            assert_eq!(*actual, expected_level, "{message}");
            assert!(record.corr_id.run().is_some(), "{blob}");
            assert!(record.corr_id.daemon().is_none(), "{blob}");

            // Count globally: restricting to r:<run> would miss a fallback d:cmd copy.
            let entries: Vec<_> = daemon
                .lines()
                .filter(|entry| entry.ends_with(message))
                .collect();
            let expected_count = usize::from(level.is_none() || expected_level == LogLevel::Warn);
            assert_eq!(
                entries.len(),
                expected_count,
                "level={level:?}: {message} must appear exactly once if enabled, across all roots\n{daemon}"
            );
            for entry in entries {
                let (_, fields) = entry.split_once(' ').unwrap();
                assert_eq!(
                    fields,
                    format!("{severity} {} {message}", record.corr_id),
                    "daemon line must preserve run severity and correlation: {entry}"
                );
            }
        }
        if level == Some("warn") {
            assert!(!daemon.contains(" INFO "), "{daemon}");
        }
    }
}
