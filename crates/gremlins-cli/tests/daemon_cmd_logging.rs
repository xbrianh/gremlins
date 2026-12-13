//! Real CLI cmd stream-json logging at startup and across live threshold changes.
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

fn assert_no_run_records(daemon: &str) {
    for entry in daemon.lines() {
        let corr = entry.split_whitespace().nth(2).expect("daemon correlation");
        assert!(
            !corr.starts_with("r:"),
            "run record leaked into daemon log: {entry}"
        );
    }
}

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

// Release every gate on failure too, so a failed assertion cannot strand the daemon.
struct ScriptGates(PathBuf);

impl Drop for ScriptGates {
    fn drop(&mut self) {
        for phase in ["initial", "warn", "debug", "off", "info", "finish"] {
            let _ = fs::write(self.0.join(format!("gate-{phase}")), "");
        }
    }
}

fn live_log_level(
    root: &Path,
    id: Option<&str>,
    level: Option<&str>,
    expected: &str,
    previous: &str,
) {
    let mut command = cli(root, None);
    command.arg("log-level");
    if let Some(id) = id {
        command.args(["--id", id]);
    }
    if let Some(level) = level {
        command.arg(level);
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "log-level {level:?}: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let id = id.unwrap_or("daemon");
    let expected_output = if level.is_some() {
        format!("{id} log level: {previous} -> {expected}\n")
    } else {
        format!("{id} log level: {expected}\n")
    };
    assert_eq!(String::from_utf8(output.stdout).unwrap(), expected_output);
}

fn wait_for_stage_boundary(state_root: &Path, phase: &str) -> PathBuf {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for entry in fs::read_dir(state_root).unwrap().filter_map(Result::ok) {
            let path = entry.path();
            let Ok(blob) = fs::read_to_string(path.join("log")) else {
                continue;
            };
            // Boundaries bypass log thresholds and follow the phase's cmd output.
            let completed = blob
                .lines()
                .filter_map(|line| LogRecord::decode(line).ok())
                .any(|record| {
                    matches!(record.event,
                    EventKind::StageBoundary { stage, active: false, .. } if stage == phase)
                });
            if completed {
                assert!(
                    !path.join("finished").exists(),
                    "script exited before final gate"
                );
                return path;
            }
        }
        assert!(Instant::now() < deadline, "phase {phase} was not persisted");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_phase(state_root: &Path, phase: &str) -> PathBuf {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for entry in fs::read_dir(state_root).unwrap().filter_map(Result::ok) {
            let path = entry.path();
            let Ok(blob) = fs::read_to_string(path.join("log")) else {
                continue;
            };
            // Run-log persistence, unlike daemon output, remains available even at off.
            let messages: Vec<_> = blob
                .lines()
                .filter_map(|line| LogRecord::decode(line).ok())
                .filter_map(|record| match record.event {
                    EventKind::LogLine { line, .. } => Some(line),
                    _ => None,
                })
                .collect();
            if messages.contains(&format!("result ERROR: live-{phase}-warning"))
                && messages.contains(&format!("result: live-{phase}-info"))
            {
                assert!(
                    !path.join("finished").exists(),
                    "script exited before final gate"
                );
                return path;
            }
        }
        assert!(Instant::now() < deadline, "phase {phase} was not persisted");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn scripted_cmd_logging_live_log_level() {
    let root = tempfile::tempdir().unwrap();
    init_repo(root.path());
    let definition = scripted_definition(root.path());
    let _gates = ScriptGates(root.path().to_path_buf());
    fs::write(
        root.path().join("agent.sh"),
        r#"cat >/dev/null
root=$(dirname "$0")
wait_gate() {
    attempts=0
    while [ ! -f "$root/gate-$1" ]; do
        attempts=$((attempts + 1))
        [ "$attempts" -lt 600 ] || exit 1
        sleep 0.05
    done
}
for phase in initial warn debug off info; do
    wait_gate "$phase"
    printf '%s\n' "{\"type\":\"user\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"is_error\":true,\"content\":\"live-$phase-warning\"},{\"type\":\"tool_result\",\"content\":\"live-$phase-info\"}]}}"
done
wait_gate finish
"#,
    )
    .unwrap();
    let output = cli(root.path(), None)
        .arg("launch")
        .arg(&definition)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let state_root = root.path().join("state");
    live_log_level(root.path(), None, None, "info", "info");
    let invalid = cli(root.path(), None)
        .args(["log-level", "loud"])
        .output()
        .unwrap();
    assert!(!invalid.status.success(), "invalid level must exit nonzero");
    assert!(
        invalid.stdout.is_empty(),
        "invalid level printed success output"
    );
    assert!(
        String::from_utf8_lossy(&invalid.stderr)
            .contains("accepted log levels: off, error, warn, info, debug"),
        "stderr={}",
        String::from_utf8_lossy(&invalid.stderr)
    );
    live_log_level(root.path(), None, None, "info", "info");
    let mut active_run = None;
    for (phase, previous) in [
        ("initial", "info"),
        ("warn", "info"),
        ("debug", "warn"),
        ("off", "debug"),
        ("info", "off"),
    ] {
        if phase != "initial" {
            live_log_level(root.path(), None, Some(phase), phase, previous);
            live_log_level(root.path(), None, None, phase, phase);
        }
        fs::write(root.path().join(format!("gate-{phase}")), "").unwrap();
        let run = wait_for_phase(&state_root, phase);
        if let Some(active) = &active_run {
            assert_eq!(&run, active, "all phases must use the same live run");
        } else {
            active_run = Some(run);
        }
    }
    fs::write(root.path().join("gate-finish"), "").unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let state_dir = finished_run(&state_root, deadline);
    assert_eq!(Some(&state_dir), active_run.as_ref());
    // Wait for shutdown to drain the asynchronous daemon log writer.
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
    assert_no_run_records(&daemon);
    let blob = fs::read_to_string(state_dir.join("log")).unwrap();
    let records: Vec<_> = blob
        .lines()
        .map(|line| LogRecord::decode(line).unwrap())
        .collect();
    assert!(!records.is_empty());
    assert!(records
        .iter()
        .all(|record| record.corr_id.daemon().is_none()));
    for phase in ["initial", "warn", "debug", "off", "info"] {
        for (level, message) in [
            (
                LogLevel::Warn,
                format!("result ERROR: live-{phase}-warning"),
            ),
            (LogLevel::Info, format!("result: live-{phase}-info")),
        ] {
            let matching: Vec<_> = records.iter().filter(|record| {
                matches!(&record.event, EventKind::LogLine { line, .. } if line == &message)
            }).collect();
            assert_eq!(
                matching.len(),
                1,
                "expected one persisted event: {message}\n{blob}"
            );
            let record = matching[0];
            let EventKind::LogLine { level: actual, .. } = &record.event else {
                unreachable!()
            };
            assert_eq!(*actual, level, "{message}");
            assert!(record.corr_id.run().is_some(), "{blob}");
            assert!(record.corr_id.daemon().is_none(), "{blob}");
            // Count across all correlations to catch fallback d:cmd duplicates too.
            let entries: Vec<_> = daemon
                .lines()
                .filter(|line| line.ends_with(&message))
                .collect();
            assert!(
                entries.is_empty(),
                "run event leaked into daemon log: {message}\n{daemon}"
            );
        }
    }
}

#[test]
fn scripted_cmd_logging_live_run_log_level() {
    let root = tempfile::tempdir().unwrap();
    init_repo(root.path());
    let definition = scripted_definition(root.path());
    let _gates = ScriptGates(root.path().to_path_buf());
    let mut pipeline: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&definition).unwrap()).unwrap();
    pipeline["stages"] = ["initial", "warn", "debug", "off", "info", "finish"]
        .into_iter()
        .map(|phase| {
            serde_json::json!({
                "name": phase,
                "type": "agent",
                "prompts": [phase]
            })
        })
        .collect();
    fs::write(
        &definition,
        serde_json::to_string_pretty(&pipeline).unwrap(),
    )
    .unwrap();
    fs::write(
        root.path().join("agent.sh"),
        r#"cat >/dev/null
root=$(dirname "$0")
wait_gate() {
    attempts=0
    while [ ! -f "$root/gate-$1" ]; do
        attempts=$((attempts + 1))
        [ "$attempts" -lt 600 ] || exit 1
        sleep 0.05
    done
}
for phase in initial warn debug off info finish; do
    [ -f "$root/done-$phase" ] && continue
    wait_gate "$phase"
    if [ "$phase" != finish ]; then
        printf '%s\n' "{\"type\":\"user\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"is_error\":true,\"content\":\"live-$phase-warning\"},{\"type\":\"tool_result\",\"content\":\"live-$phase-info\"}]}}"
    fi
    touch "$root/done-$phase"
    break
done
"#,
    )
    .unwrap();
    let output = cli(root.path(), None)
        .arg("launch")
        .arg(&definition)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let state_root = root.path().join("state");
    let id = String::from_utf8(output.stdout).unwrap().trim().to_owned();
    live_log_level(root.path(), Some(&id), None, "info", "info");
    let invalid = cli(root.path(), None)
        .args(["log-level", "--id", &id, "loud"])
        .output()
        .unwrap();
    assert!(!invalid.status.success(), "invalid level must exit nonzero");
    assert!(
        invalid.stdout.is_empty(),
        "invalid level printed success output"
    );
    assert!(
        String::from_utf8_lossy(&invalid.stderr)
            .contains("accepted log levels: off, error, warn, info, debug"),
        "stderr={}",
        String::from_utf8_lossy(&invalid.stderr)
    );
    live_log_level(root.path(), Some(&id), None, "info", "info");
    let mut active_run = None;
    for (phase, previous) in [
        ("initial", "info"),
        ("warn", "info"),
        ("debug", "warn"),
        ("off", "debug"),
        ("info", "off"),
    ] {
        if phase != "initial" {
            live_log_level(root.path(), Some(&id), Some(phase), phase, previous);
            live_log_level(root.path(), Some(&id), None, phase, phase);
        }
        fs::write(root.path().join(format!("gate-{phase}")), "").unwrap();
        let run = wait_for_stage_boundary(&state_root, phase);
        if let Some(active) = &active_run {
            assert_eq!(&run, active, "all phases must use the same live run");
        } else {
            active_run = Some(run);
        }
    }
    fs::write(root.path().join("gate-finish"), "").unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let state_dir = finished_run(&state_root, deadline);
    assert_eq!(Some(&state_dir), active_run.as_ref());
    // Wait for shutdown to drain the asynchronous daemon log writer.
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
    assert_no_run_records(&daemon);
    let blob = fs::read_to_string(state_dir.join("log")).unwrap();
    let records: Vec<_> = blob
        .lines()
        .map(|line| LogRecord::decode(line).unwrap())
        .collect();
    assert!(!records.is_empty());
    assert!(records
        .iter()
        .all(|record| record.corr_id.daemon().is_none()));
    for phase in ["initial", "warn", "debug", "off", "info"] {
        for (level, message) in [
            (
                LogLevel::Warn,
                format!("result ERROR: live-{phase}-warning"),
            ),
            (LogLevel::Info, format!("result: live-{phase}-info")),
        ] {
            let matching: Vec<_> = records.iter().filter(|record| {
                matches!(&record.event, EventKind::LogLine { line, .. } if line == &message)
            }).collect();
            assert_eq!(
                matching.len(),
                usize::from(match level {
                    LogLevel::Warn => phase != "off",
                    LogLevel::Info => matches!(phase, "initial" | "debug" | "info"),
                    _ => unreachable!(),
                }),
                "unexpected persisted event count: {message}\n{blob}"
            );
            if let Some(record) = matching.first() {
                let EventKind::LogLine { level: actual, .. } = &record.event else {
                    unreachable!()
                };
                assert_eq!(*actual, level, "{message}");
                assert!(record.corr_id.run().is_some(), "{blob}");
                assert!(record.corr_id.daemon().is_none(), "{blob}");
            }
            // Count across all correlations to catch fallback d:cmd duplicates too.
            let entries: Vec<_> = daemon
                .lines()
                .filter(|line| line.ends_with(&message))
                .collect();
            assert!(
                entries.is_empty(),
                "run event leaked into daemon log: {message}\n{daemon}"
            );
        }
    }
}

#[test]
fn scripted_cmd_logging_all_startup_thresholds() {
    for level in [
        None,
        Some("debug"),
        Some("warn"),
        Some("error"),
        Some("off"),
    ] {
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

        for (expected_level, message) in [
            (LogLevel::Warn, "result ERROR: failed"),
            (LogLevel::Info, "result: ok"),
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
            assert!(
                entries.is_empty(),
                "level={level:?}: run event leaked into daemon log: {message}\n{daemon}"
            );
        }
        assert_no_run_records(&daemon);
        if matches!(level, Some("warn" | "error" | "off")) {
            assert!(!daemon.contains(" INFO "), "{daemon}");
        } else {
            assert!(
                daemon.contains(" INFO "),
                "missing real daemon INFO records: {daemon}"
            );
        }
        if level == Some("off") {
            assert!(
                daemon.is_empty(),
                "off must suppress daemon records: {daemon}"
            );
        }
    }
}
