//! CLI validation and live event streaming coverage for passive watch.
#![cfg(unix)]

use serde_json::{json, Value};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    process::Command,
    time::{sleep, timeout},
};

const DEADLINE: Duration = Duration::from_secs(30);

fn cli(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_gremlins"));
    cmd.current_dir(root)
        .env("HOME", root)
        .env("GREMLINS_SANDBOX_ROOT", root)
        .env_remove("GREMLINS_LOG_LEVEL")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    cmd
}

fn repo(root: &Path) {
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
        assert!(std::process::Command::new("git")
            .current_dir(root)
            .args(args)
            .status()
            .unwrap()
            .success());
    }
}

// Release on panic too; the shell deadline is a final safeguard.
struct Gate(PathBuf);
impl Gate {
    fn release(&self) {
        fs::write(&self.0, "").unwrap();
    }
}
impl Drop for Gate {
    fn drop(&mut self) {
        let _ = fs::write(&self.0, "");
    }
}

fn definition(root: &Path) -> (PathBuf, Gate) {
    let gate = Gate(root.join("release"));
    let script = root.join("stage.sh");
    fs::write(
        &script,
        format!(
            r#"set -eu
root='{}'
touch "$root/entered"
attempts=0
while [ ! -f "$root/release" ]; do
    attempts=$((attempts + 1))
    [ "$attempts" -lt 600 ] || exit 99
    sleep 0.05
done
"#,
            root.display()
        ),
    )
    .unwrap();
    let path = root.join("run.json");
    fs::write(
        &path,
        serde_json::to_vec(&json!({
            "default_model": "openai/true",
            "bootstrap": {"source": {"label": {"type": "string"}}},
            "stages": [{
                "name": "work", "type": "exec",
                "options": {"cmds": [format!("sh '{}'", script.display())]}
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    (path, gate)
}

async fn entered(root: &Path) {
    timeout(DEADLINE, async {
        while !root.join("entered").exists() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("executor never reached gated command");
}

#[tokio::test]
async fn live_run_streams_log_records_until_completion() {
    let root = tempfile::tempdir().unwrap();
    repo(root.path());
    let (def, gate) = definition(root.path());
    let launch = timeout(
        DEADLINE,
        cli(root.path())
            .arg("launch")
            .arg(&def)
            .args(["--label", "integration"])
            .output(),
    )
    .await
    .expect("launch timed out")
    .unwrap();
    assert!(launch.status.success(), "{launch:?}");
    let id = String::from_utf8(launch.stdout).unwrap().trim().to_owned();
    assert!(!id.is_empty());
    entered(root.path()).await;

    let mut watch = cli(root.path())
        .args(["watch", &id])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(watch.stdout.take().unwrap()).lines();
    timeout(DEADLINE, async {
        loop {
            let line = lines
                .next_line()
                .await
                .unwrap()
                .expect("watch closed before acknowledgment");
            let frame: Value = serde_json::from_str(&line).unwrap();
            if frame["type"] == "watched" {
                break;
            }
        }
    })
    .await
    .expect("watch did not acknowledge attachment");
    gate.release();

    let corr = format!("r:{id}");
    let saw_record = timeout(DEADLINE, async {
        let mut saw_record = false;
        while let Some(line) = lines.next_line().await.unwrap() {
            let frame: Value = serde_json::from_str(&line).unwrap();
            if frame["event"]["type"].is_string() {
                assert!(frame.get("type").is_none(), "{frame}");
                let record_corr = frame["corr_id"].as_str().unwrap();
                assert!(
                    record_corr == corr || record_corr.starts_with(&format!("{corr}:")),
                    "{frame}"
                );
                assert!(frame.get("ts").is_some(), "{frame}");
                assert!(frame.get("seq").is_some(), "{frame}");
                saw_record = true;
            }
        }
        saw_record
    })
    .await
    .expect("watch did not close after completion");
    let status = timeout(DEADLINE, watch.wait())
        .await
        .expect("watch did not exit")
        .unwrap();
    let mut stderr = String::new();
    watch
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .await
        .unwrap();
    assert!(status.success(), "watch exited {status}: {stderr}");
    assert!(saw_record, "watch emitted no log record for {id}");
}

#[tokio::test]
async fn malformed_filters_fail_before_connecting() {
    let root = tempfile::tempdir().unwrap();
    for (flag, value) in [
        ("--stage", ""),
        ("--stage", "   "),
        ("--stage-run-id", ""),
        ("--stage-run-id", "   "),
    ] {
        let output = timeout(
            Duration::from_secs(10),
            Command::new(env!("CARGO_BIN_EXE_gremlins"))
                .args(["watch", "parent", flag, value])
                .env_clear()
                .env("HOME", root.path())
                .env("GREMLINS_SANDBOX_ROOT", root.path())
                .current_dir(root.path())
                .stdin(Stdio::null())
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("CLI did not exit promptly")
        .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{flag}: {stderr}");
        assert!(output.stdout.is_empty(), "{flag}");
        assert!(
            stderr.contains("must be a nonempty string"),
            "{flag}: {stderr}"
        );
        assert!(
            !root.path().join("state").exists(),
            "validation started the daemon"
        );
    }
}
