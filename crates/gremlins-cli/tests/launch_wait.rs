//! Real CLI -> daemon -> executor coverage for launch --wait.
#![cfg(unix)]

use serde_json::json;
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    process::{Child, ChildStdout, Command},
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

async fn output(cmd: &mut Command) -> Output {
    timeout(DEADLINE, cmd.output())
        .await
        .expect("CLI timed out")
        .unwrap()
}

async fn ok(root: &Path, args: &[&str]) -> Output {
    let out = output(cli(root).args(args)).await;
    assert!(out.status.success(), "{args:?}: {out:?}");
    out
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

// Also release on panic; the shell has its own deadline as a final safeguard.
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

fn definition(root: &Path, gated: bool, exit: i32, bail: bool) -> (PathBuf, Gate) {
    let gate = Gate(root.join("release"));
    let script = root.join("stage.sh");
    fs::write(
        &script,
        format!(
            r#"set -eu
root='{}'
touch "$root/entered"
if [ '{}' = true ]; then
    attempts=0
    while [ ! -f "$root/release" ]; do
        attempts=$((attempts + 1))
        [ "$attempts" -lt 600 ] || exit 99
        sleep 0.05
    done
fi
if [ '{}' = true ] && [ -f "$root/produce" ]; then
    printf 'produced\n' > "$1"
fi
exit {}
"#,
            root.display(),
            gated,
            bail,
            exit
        ),
    )
    .unwrap();
    let mut stage = json!({"name": "work", "type": "exec", "options": {"cmds": [format!("sh '{}'", script.display())]}});
    if bail {
        // An unproduced required output is an executor bail, not a shell failure.
        stage["interpolation"] = json!({"outputs": {"out": "artifact://result.txt"}});
        stage["options"]["cmds"] = json!([format!("sh '{}' \"{{out}}\"", script.display())]);
    }
    let path = root.join("run.json");
    fs::write(
        &path,
        serde_json::to_vec(&json!({
            "default_model": "cmd/true",
            "bootstrap": {"source": {"label": {"type": "string"}}},
            "stages": [stage]
        }))
        .unwrap(),
    )
    .unwrap();
    (path, gate)
}

struct Waiter {
    child: Child,
    stdout: BufReader<ChildStdout>,
    id: String,
}
impl Waiter {
    async fn launch(root: &Path, def: &Path, trailing: bool, ephemeral: bool) -> Self {
        let mut cmd = cli(root);
        cmd.arg("launch");
        if ephemeral {
            cmd.arg("--ephemeral");
        }
        if !trailing {
            cmd.arg("--wait");
        }
        cmd.arg(def).args(["--label", "integration"]);
        if trailing {
            cmd.arg("--wait");
        }
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        let count = timeout(DEADLINE, stdout.read_line(&mut line))
            .await
            .expect("ID was not flushed while pending")
            .unwrap();
        if count == 0 {
            let mut stderr = String::new();
            child
                .stderr
                .take()
                .unwrap()
                .read_to_string(&mut stderr)
                .await
                .unwrap();
            panic!("launch closed stdout before acknowledging a run: {stderr}");
        }
        let id = line.trim().to_owned();
        assert!(
            !id.is_empty()
                && id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'),
            "invalid run ID: {line:?}"
        );
        Self { child, stdout, id }
    }

    async fn finish(&mut self, code: i32) {
        let status = timeout(DEADLINE, self.child.wait())
            .await
            .expect("waiter did not exit promptly")
            .unwrap();
        let mut rest = String::new();
        timeout(DEADLINE, self.stdout.read_to_string(&mut rest))
            .await
            .expect("stdout did not close")
            .unwrap();
        let mut stderr = String::new();
        timeout(
            DEADLINE,
            self.child
                .stderr
                .take()
                .unwrap()
                .read_to_string(&mut stderr),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(status.code(), Some(code), "stderr={stderr}");
        assert_eq!(rest, "", "only the acknowledgement ID belongs on stdout");
    }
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

async fn done(root: &Path, id: &str) {
    timeout(DEADLINE, async {
        loop {
            let out = ok(root, &[id]).await;
            if String::from_utf8_lossy(&out.stdout)
                .lines()
                .any(|line| line.split_whitespace().collect::<Vec<_>>() == ["status:", "done"])
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("run did not complete");
}

#[tokio::test]
async fn gated_outcomes_and_argument_positions() {
    // Invalid invocation stays in this outcome table rather than a separate error suite.
    for (name, shell_exit, bail, expected, trailing) in [
        ("success", 0, false, 0, true),
        ("stage exit seven", 7, false, 1, true),
        ("invalid args", 0, false, 2, true),
        ("bail", 0, true, 3, false),
    ] {
        let root = tempfile::tempdir().unwrap();
        repo(root.path());
        let (def, gate) = definition(root.path(), true, shell_exit, bail);
        if expected == 2 {
            let out = output(cli(root.path()).arg("launch").arg(&def).args(["--wait"])).await;
            assert_eq!(out.status.code(), Some(2), "{name}: {out:?}");
            assert!(out.stdout.is_empty());
            assert!(!root.path().join("entered").exists());
            continue;
        }
        let mut waiter = Waiter::launch(root.path(), &def, trailing, false).await;
        entered(root.path()).await;
        assert!(
            waiter.child.try_wait().unwrap().is_none(),
            "{name}: waiter exited before gate release"
        );
        gate.release();
        if bail {
            // Wait for executor completion, not for the CLI to consume its receipt.
            timeout(DEADLINE, async {
                loop {
                    let status = ok(root.path(), &[&waiter.id]).await;
                    if String::from_utf8_lossy(&status.stdout).contains("stopped") {
                        break;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            fs::write(root.path().join("produce"), "").unwrap();
            ok(root.path(), &["resume", &waiter.id]).await;
        }
        waiter.finish(expected).await;
        if bail {
            done(root.path(), &waiter.id).await;
        }
    }
}

#[tokio::test]
async fn stop_then_resume_same_id_keeps_original_waiter_outcome() {
    let root = tempfile::tempdir().unwrap();
    repo(root.path());
    let (def, gate) = definition(root.path(), true, 0, false);
    let mut waiter = Waiter::launch(root.path(), &def, true, false).await;
    entered(root.path()).await;
    ok(root.path(), &["stop", &waiter.id]).await;
    // Resume before collecting the original waiter: it must retain the first outcome.
    ok(root.path(), &["resume", &waiter.id]).await;
    waiter.finish(4).await;
    assert!(!gate.0.exists(), "the resumed command must still be gated");
    gate.release();
    done(root.path(), &waiter.id).await;
}

#[tokio::test]
async fn ctrl_c_only_detaches_waiter() {
    let root = tempfile::tempdir().unwrap();
    repo(root.path());
    let (def, gate) = definition(root.path(), true, 0, false);
    let mut waiter = Waiter::launch(root.path(), &def, false, false).await;
    entered(root.path()).await;
    assert!(waiter.child.try_wait().unwrap().is_none());
    // Signal only the foreground CLI, not the daemon or its shell process group.
    assert_eq!(
        unsafe { libc::kill(waiter.child.id().unwrap() as i32, libc::SIGINT) },
        0
    );
    waiter.finish(130).await;
    let status = ok(root.path(), &[&waiter.id]).await;
    assert!(
        String::from_utf8_lossy(&status.stdout).contains("status:        running"),
        "{status:?}"
    );
    gate.release();
    done(root.path(), &waiter.id).await;
}

#[tokio::test]
async fn immediate_ephemeral_success() {
    let root = tempfile::tempdir().unwrap();
    repo(root.path());
    let (def, _gate) = definition(root.path(), false, 0, false);
    let mut waiter = Waiter::launch(root.path(), &def, false, true).await;
    waiter.finish(0).await;
}

#[tokio::test]
async fn project_daemon_settings_fail_before_launch() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    repo(&root);
    let overlay = root.join(".gremlins");
    fs::create_dir(&overlay).unwrap();
    fs::write(
        overlay.join("demo.gremlin.md"),
        "---\ndefault-model: cmd/true\n---\n# work\n```sh\ntrue\n```\n",
    )
    .unwrap();
    let settings = overlay.join("settings.yaml");
    fs::write(&settings, "paths: null\n").unwrap();

    let out = output(
        cli(&root)
            .env("GREMLINS_PROJECT_ROOT", &root)
            .env("GREMLINS_OVERLAY_DIR", &overlay)
            .args(["launch", "--wait", "demo"]),
    )
    .await;
    assert_eq!(out.status.code(), Some(5), "{out:?}");
    let expected = format!(
        "{}: `paths` configures the daemon and can't be set per project. Set it in {}.",
        settings.display(),
        root.join("config/settings.yaml").display()
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(&expected),
        "{out:?}"
    );
    let state = root.join("state");
    assert!(
        !state.exists() || fs::read_dir(state).unwrap().next().is_none(),
        "failed preparation created a run"
    );
    assert!(!root.join("executor.sock").exists());
}
