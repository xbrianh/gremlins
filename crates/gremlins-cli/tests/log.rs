//! Store-backed CLI logs remain readable after the executor has exited.
#![cfg(unix)]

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

#[tokio::test]
async fn finished_run_log_matches_blob_without_daemon() {
    let root = tempfile::tempdir().unwrap();
    git_repo(root.path());
    let definition = root.path().join("log-test.json5");
    fs::write(
        &definition,
        r#"{
        default_model: "cmd/true",
        stages: [{name: "produce", type: "exec", options: {
            cmds: ["printf 'first line\\nsecond line\\nlast line\\n'"]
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
    let expected = fs::read(state_dir.join("log")).unwrap();
    assert!(!expected.is_empty(), "the producer must have logged");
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
    let output = cli(root.path()).args(["log", id]).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, expected);
    drop(lock);
}
