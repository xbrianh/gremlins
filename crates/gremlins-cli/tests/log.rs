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

#[tokio::test]
async fn finished_run_log_matches_blob_without_daemon() {
    let root = tempfile::tempdir().unwrap();
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "log-test@example.invalid"],
        vec!["config", "user.name", "Log test"],
        vec!["commit", "--allow-empty", "-qm", "initial"],
    ] {
        assert!(Command::new("git")
            .args(args)
            .current_dir(root.path())
            .status()
            .unwrap()
            .success());
    }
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

/// A real terminal must stay attached while the producer is live and drain the
/// final stamped line before returning the run's recorded exit status.
#[tokio::test]
async fn live_terminal_follow_drains_log_and_returns_recorded_exit_code() {
    use std::{
        io::{self, Read},
        os::fd::FromRawFd,
        process::Stdio,
        sync::mpsc,
    };

    let root = tempfile::tempdir().unwrap();
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.email", "log-test@example.invalid"],
        vec!["config", "user.name", "Log test"],
        vec!["commit", "--allow-empty", "-qm", "initial"],
    ] {
        assert!(Command::new("git")
            .args(args)
            .current_dir(root.path())
            .status()
            .unwrap()
            .success());
    }
    let gate = root.path().join("finish-producer");
    let definition = root.path().join("live-log-test.json5");
    fs::write(
        &definition,
        serde_json::to_vec(&serde_json::json!({
            "default_model": "cmd/true",
            "stages": [{"name": "produce", "type": "exec", "options": {
                "cmds": [format!(
                    "printf 'live-first-line\\n'; attempts=0; while [ ! -f '{}' ]; do attempts=$((attempts + 1)); if [ \"$attempts\" -ge 1200 ]; then exit 124; fi; sleep 0.05; done; printf 'live-final-line\\n'; exit 7",
                    gate.display()
                )]
            }}]
        }))
        .unwrap(),
    )
    .unwrap();
    let mut launch = cli(root.path())
        .arg("launch")
        .arg(&definition)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let state_dir = timeout(Duration::from_secs(30), async {
        loop {
            let Ok(entries) = fs::read_dir(root.path().join("state")) else {
                sleep(Duration::from_millis(20)).await;
                continue;
            };
            for entry in entries {
                let path = entry.unwrap().path();
                if let Ok(log) = fs::read_to_string(path.join("log")) {
                    if log.contains("streaming output started") {
                        return path;
                    }
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("producer never emitted its first line");
    let state: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join("state.json")).unwrap()).unwrap();
    let id = state["id"].as_str().unwrap();
    assert!(!state_dir.join("finished").exists());

    let (mut master, slave) = unsafe {
        let (mut master, mut slave) = (-1, -1);
        // Both descriptors are newly allocated and transferred to owned Files.
        assert_eq!(
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            ),
            0
        );
        let mut termios = std::mem::zeroed();
        assert_eq!(libc::tcgetattr(slave, &mut termios), 0);
        // Preserve bytes exactly instead of translating LF to CRLF.
        termios.c_oflag &= !libc::OPOST;
        assert_eq!(libc::tcsetattr(slave, libc::TCSANOW, &termios), 0);
        (fs::File::from_raw_fd(master), fs::File::from_raw_fd(slave))
    };
    let mut child = cli(root.path())
        .args(["log", id])
        .stdout(Stdio::from(slave))
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (sender, receiver) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut output = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            match master.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    output.extend_from_slice(&chunk[..n]);
                    sender.send(chunk[..n].to_vec()).unwrap();
                }
                // Linux PTY masters report EIO when the last slave closes.
                Err(error) if error.raw_os_error() == Some(libc::EIO) => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => panic!("PTY read failed: {error}"),
            }
        }
        output
    });
    let mut initial = Vec::new();
    while !String::from_utf8_lossy(&initial).contains("streaming output started") {
        initial.extend(
            receiver
                .recv_timeout(Duration::from_secs(30))
                .expect("terminal follower did not print the live log"),
        );
    }
    assert!(child.try_wait().unwrap().is_none(), "follow ended early");
    fs::write(&gate, b"finish").unwrap();
    let status = timeout(Duration::from_secs(30), async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return status;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("terminal follow did not stop when the run finished");
    let output = reader.join().unwrap();
    let state: serde_json::Value =
        serde_json::from_slice(&fs::read(state_dir.join("state.json")).unwrap()).unwrap();
    assert_eq!(status.code().map(i64::from), state["exit_code"].as_i64());
    let expected = fs::read(state_dir.join("log")).unwrap();
    assert!(String::from_utf8_lossy(&expected).contains("live-final-line"));
    assert_eq!(output, expected);
    assert!(launch.wait().unwrap().success());
}
