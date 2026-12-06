//! Real CLI auto-start, command output persistence, and daemon/run isolation.
#![cfg(unix)]

use gremlins::{events::EventKind, log_record::LogRecord};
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
        .env_remove("GREMLINS_LOG_LEVEL");
    command
}

#[test]
fn real_startup_and_command_lines_are_persisted_once() {
    let root = tempfile::tempdir().unwrap();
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
            .current_dir(root.path())
            .status()
            .unwrap()
            .success());
    }
    // serve_daemon loads config before daemon_logging::start. An empty
    // stage prefix exercises a real buffered warning, not the later listen log.
    fs::create_dir_all(root.path().join("config")).unwrap();
    fs::write(
        root.path().join("config/settings.yaml"),
        "default-model-by-stage:\n  '*': cmd/true\n",
    )
    .unwrap();
    let definition = root.path().join("command.json5");
    fs::write(
        &definition,
        r#"{
        default_model: "cmd/true",
        stages: [{name: "produce", type: "exec", options: {
            cmds: ["printf 'daemon-command-first\\ndaemon-command-last\\n'"]
        }}]
    }"#,
    )
    .unwrap();
    let output = cli(root.path())
        .arg("launch")
        .arg(&definition)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let state_root = root.path().join("state");
    let deadline = Instant::now() + Duration::from_secs(30);
    let state_dir = loop {
        let finished = fs::read_dir(&state_root)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| path.join("finished").exists());
        if let Some(path) = finished {
            break path;
        }
        assert!(Instant::now() < deadline, "run did not finish");
        std::thread::sleep(Duration::from_millis(20));
    };
    // Lock acquisition proves that the real daemon has drained and exited;
    // assertions do not race its asynchronous executor.log writer.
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
    // The launch request may reload config and legitimately re-warn; only
    // the buffered startup section (before the listen line) must hold it once.
    let listen_idx = daemon
        .lines()
        .position(|line| line.contains("executor: listening on"))
        .expect("daemon logs listen line");
    let startup: Vec<_> = daemon
        .lines()
        .enumerate()
        .take(listen_idx)
        .filter(|(_, line)| line.contains("produces an empty prefix"))
        .collect();
    assert_eq!(startup.len(), 1, "{daemon}");
    assert!(startup[0].1.contains(" WARN d:config "), "{daemon}");
    let first_run_line = daemon
        .lines()
        .position(|line| line.contains("daemon-command-first"))
        .expect("actual command output reaches daemon log");
    assert!(startup[0].0 < first_run_line, "{daemon}");
    let listening: Vec<_> = daemon
        .lines()
        .filter(|line| line.contains("executor: listening on"))
        .collect();
    assert_eq!(listening.len(), 1, "{daemon}");
    assert!(listening[0].contains(" INFO d:supervisor "), "{daemon}");
    assert!(
        !daemon.contains(" DEBUG "),
        "default threshold leaked debug: {daemon}"
    );
    let records: Vec<_> = fs::read_to_string(state_dir.join("log"))
        .unwrap()
        .lines()
        .map(|line| LogRecord::decode(line).unwrap())
        .collect();
    assert!(!records.is_empty());
    assert!(
        records.iter().all(|record| {
            !matches!(&record.event, EventKind::LogLine { line, .. }
            if line.contains("produces an empty prefix"))
        }),
        "startup warning leaked into run log"
    );
    assert!(records
        .iter()
        .all(|record| record.corr_id.daemon().is_none()));
    for record in records {
        if let EventKind::LogLine { line, .. } = record.event {
            assert_eq!(
                daemon
                    .lines()
                    .filter(|entry| entry.ends_with(&line)
                        && entry.contains(&record.corr_id.to_string()))
                    .count(),
                1,
                "run line not persisted exactly once: {line}\n{daemon}"
            );
        }
    }
}
