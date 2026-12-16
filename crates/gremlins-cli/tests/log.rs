//! Store-backed CLI logs remain readable after the executor has exited.
#![cfg(unix)]

use gremlins::{events::EventKind, log_record::LogRecord};
use std::{fs, path::Path, process::Command, time::Duration};
use tokio::time::{sleep, timeout};

fn cli(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_gremlins"));
    command
        .env("HOME", root)
        .env("GREMLINS_SANDBOX_ROOT", root)
        .current_dir(root);
    command
}

fn git_repo(root: &Path) {
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "log-test@example.invalid"],
        vec!["config", "user.name", "Log test"],
        vec!["commit", "--allow-empty", "-qm", "initial"],
    ] {
        assert!(Command::new("git")
            .args(args)
            .current_dir(root)
            .status()
            .unwrap()
            .success());
    }
}

#[test]
fn help_documents_corr_filter() {
    let root = tempfile::tempdir().unwrap();
    let output = cli(root.path()).args(["log", "--help"]).output().unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("--corr"));
}

#[tokio::test]
async fn finished_run_log_matches_blob_without_daemon() {
    let root = tempfile::tempdir().unwrap();
    git_repo(root.path());
    let definition = root.path().join("log-test.json");
    fs::write(
        &definition,
        r#"{
        "default_model": "cmd/true",
        "stages": [{"name": "produce", "type": "exec", "options": {
            "cmds": ["printf 'first line\\nsecond line\\nlast line\\n'"]
        }}]
    }"#,
    )
    .unwrap();
    let launch = cli(root.path())
        .arg("launch")
        .arg(&definition)
        .output()
        .unwrap();
    assert!(
        launch.status.success(),
        "{}",
        String::from_utf8_lossy(&launch.stderr)
    );
    let state_root = root.path().join("state");
    let state_dir = timeout(Duration::from_secs(30), async {
        loop {
            for entry in fs::read_dir(&state_root).unwrap() {
                let path = entry.unwrap().path();
                if path.join("finished").exists() {
                    return path;
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("test run did not finish");
    let state: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join("state.json")).unwrap()).unwrap();
    let id = state["id"].as_str().unwrap();
    // Include a chat-stream event even though this fixture uses an exec stage.
    let stream = LogRecord {
        ts: 1234,
        seq: u64::MAX,
        corr_id: gremlins::events::CorrId::new().with_run(id),
        model: Some("test-model".into()),
        task_kind: Some("Scout".into()),
        event: EventKind::StreamChunk {
            text: "streamed text".into(),
        },
    };
    use std::io::Write;
    writeln!(
        fs::OpenOptions::new()
            .append(true)
            .open(state_dir.join("log"))
            .unwrap(),
        "{}",
        serde_json::to_string(&stream).unwrap()
    )
    .unwrap();
    let blob = fs::read_to_string(state_dir.join("log")).unwrap();
    let expected: Vec<LogRecord> = blob
        .lines()
        .map(|line| LogRecord::decode(line).unwrap())
        .collect();
    assert!(!expected.is_empty(), "the producer must have logged");
    assert!(
        expected
            .iter()
            .any(|record| !matches!(&record.event, EventKind::LogLine { .. })),
        "the blob must include structured events omitted from text output"
    );
    let mut expected_text = String::new();
    for record in &expected {
        for line in record.render_text(id) {
            expected_text.push_str(&line);
            expected_text.push('\n');
        }
    }
    assert!(
        !expected_text.is_empty(),
        "the producer must have log lines"
    );
    // The executor shuts down when the final run and session have gone away.
    // Acquiring its exclusive lock proves the next command cannot use a daemon.
    let lock = timeout(Duration::from_secs(30), async {
        loop {
            if let Some(lock) =
                gremlins::executor::socket::GremlinsDaemonLock::try_acquire(&state_root).unwrap()
            {
                return lock;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("executor did not stop after its run ended");
    let json_output = cli(root.path())
        .args(["log", id, "--json"])
        .output()
        .unwrap();
    assert!(
        json_output.status.success(),
        "{}",
        String::from_utf8_lossy(&json_output.stderr)
    );
    let records: Vec<LogRecord> = std::str::from_utf8(&json_output.stdout)
        .unwrap()
        .lines()
        .map(|line| LogRecord::decode(line).unwrap())
        .collect();
    assert_eq!(
        serde_json::to_value(&records).unwrap(),
        serde_json::to_value(&expected).unwrap(),
        "JSON output must preserve every record and its metadata"
    );
    let output = cli(root.path()).args(["log", id]).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, expected_text.as_bytes());
    drop(lock);
}
