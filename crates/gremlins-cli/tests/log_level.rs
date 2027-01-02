#![cfg(unix)]

use gremlins::{events::EventKind, log_record::LogRecord, store_test_support::capture_cli_level};
use std::{
    fs,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

fn cli(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_gremlins"));
    command
        .current_dir(root)
        .env("HOME", root)
        .env("GREMLINS_SANDBOX_ROOT", root)
        .env_remove("GREMLINS_PROJECT_ROOT")
        .env_remove("GREMLINS_LOG_LEVEL");
    command
}

fn log_level(root: &Path, id: Option<&str>, level: Option<&str>, expected: &str) {
    let mut command = cli(root);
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
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("{} log level: {expected}\n", id.unwrap_or("daemon"))
    );
}

fn wait_until(description: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !ready() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {description}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn live_daemon_and_run_log_levels_control_exec_output() {
    let sandbox = tempfile::tempdir().unwrap();
    let root = sandbox.path();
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
    let phases = ["initial", "filtered", "kept"];
    let gates = phases.map(|phase| root.join(format!("gate-{phase}")));
    for gate in &gates {
        fs::write(gate, "").unwrap();
    }
    let stages: Vec<_> = phases.iter().zip(&gates).map(|(phase, gate)| {
        serde_json::json!({
            "name": phase,
            "type": "exec",
            "options": {"cmds": [format!(
                "touch '{}'; attempts=0; while [ -f '{}' ]; do attempts=$((attempts + 1)); [ \"$attempts\" -lt 600 ] || exit 99; sleep 0.05; done; printf 'live-{phase}-output\\n'",
                root.join(format!("entered-{phase}")).display(), gate.display()
            )]}
        })
    }).collect();
    let definition = root.join("run.json");
    fs::write(
        &definition,
        serde_json::to_vec(&serde_json::json!({
            "default_model": "openai/log-level",
            "stages": stages,
        }))
        .unwrap(),
    )
    .unwrap();
    let output = cli(root).arg("launch").arg(&definition).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let id = String::from_utf8(output.stdout).unwrap().trim().to_owned();
    let state_root = root.join("state");
    let observation = capture_cli_level(&sandbox, &id);
    wait_until("first exec stage", || root.join("entered-initial").exists());
    assert!(!observation.finished());

    log_level(root, None, None, "info");
    log_level(root, None, Some("debug"), "info -> debug");
    log_level(root, None, None, "debug");
    log_level(root, Some(&id), None, "info");
    log_level(root, Some(&id), Some("warn"), "info -> warn");
    log_level(root, Some(&id), None, "warn");
    fs::remove_file(&gates[0]).unwrap();
    wait_until("second exec stage", || {
        root.join("entered-filtered").exists()
    });
    assert!(!observation.finished());
    log_level(root, Some(&id), Some("info"), "warn -> info");
    log_level(root, Some(&id), None, "info");
    fs::remove_file(&gates[1]).unwrap();
    wait_until("third exec stage", || root.join("entered-kept").exists());
    fs::remove_file(&gates[2]).unwrap();
    wait_until("finished run", || observation.finished());
    let mut offline = None;
    wait_until("daemon shutdown", || {
        offline = gremlins::executor::socket::GremlinsDaemonLock::try_acquire(&state_root).unwrap();
        offline.is_some()
    });
    let blob = observation.log().unwrap();
    let lines: Vec<_> = blob
        .lines()
        .map(|line| LogRecord::decode(line).unwrap())
        .filter_map(|record| match record.event {
            EventKind::LogLine { line, .. } => Some((record.corr_id.to_string(), line)),
            _ => None,
        })
        .collect();
    assert!(
        !lines
            .iter()
            .any(|(scope, line)| scope.contains(":s:filtered:") && line == "exec: preparing"),
        "{blob}"
    );
    assert!(
        lines
            .iter()
            .any(|(scope, line)| scope.contains(":s:kept:") && line == "exec: preparing"),
        "{blob}"
    );
}

#[test]
fn invalid_levels_fail_before_daemon_startup() {
    for level in ["trace", "INFO", "invalid", ""] {
        for args in [
            vec!["launch", "--log-level", level, "missing"],
            vec!["launch", "missing", "--goal", "text", "--log-level", level],
        ] {
            let root = tempfile::tempdir().unwrap();
            let output = Command::new(env!("CARGO_BIN_EXE_gremlins"))
                .args(&args)
                .env_clear()
                .env("HOME", root.path())
                .env("GREMLINS_SANDBOX_ROOT", root.path())
                .env_remove("GREMLINS_PROJECT_ROOT")
                .current_dir(root.path())
                .output()
                .unwrap();
            assert!(!output.status.success(), "{args:?}");
            assert!(output.stdout.is_empty(), "{args:?}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            let reports_invalid_level = stderr.contains("off, error, warn, info, debug");
            let reports_empty_value =
                level.is_empty() && stderr.contains("--log-level requires a value");
            assert!(
                reports_invalid_level || reports_empty_value,
                "{args:?}: {stderr}"
            );
            assert!(
                !root.path().join("state").exists(),
                "validation started daemon"
            );
        }
    }
}
