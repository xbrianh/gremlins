//! Chat logs survive session closure and remain readable without a daemon.
#![cfg(unix)]

#[path = "support/scripted_peer.rs"]
mod scripted_peer;
use scripted_peer::scripted_peer;

use gremlins::{events::EventKind, executor::socket, log_record::LogRecord};
use serde_json::{json, Value};
use std::{
    fs,
    io::{BufRead, BufReader},
    os::fd::AsRawFd,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::time::{sleep, timeout};

fn cli(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_gremlins"));
    command
        .env("HOME", root)
        .env("GREMLINS_SANDBOX_ROOT", root)
        .env_remove("GREMLINS_LOG_LEVEL")
        .current_dir(root);
    command
}

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn session_chat_persists_stopped_state_and_run_logs_after_close() {
    let root = tempfile::tempdir().unwrap();
    let (url, peer) = scripted_peer(Some("chat-persistence-reply"));
    fs::create_dir_all(root.path().join("config")).unwrap();
    fs::write(
        root.path().join("config/settings.yaml"),
        "tui-model: openai/scripted\n",
    )
    .unwrap();
    let state_root = root.path().join("state");
    fs::create_dir_all(&state_root).unwrap();
    let inherited = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(socket::lock_path(&state_root))
        .unwrap();
    let fd = inherited.as_raw_fd();
    // Match the launcher's lock handoff to the real CLI daemon.
    unsafe {
        assert_eq!(libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB), 0);
        assert_eq!(libc::fcntl(fd, libc::F_SETFD, 0), 0);
    }
    let diagnostics = tempfile::tempfile().unwrap();
    let mut daemon = Daemon(
        cli(root.path())
            .args(["serve", &fd.to_string()])
            .env("OPENAI_BASE_URL", url)
            .env("OPENAI_API_KEY", "scripted-not-a-secret")
            .stdout(Stdio::piped())
            .stderr(diagnostics.try_clone().unwrap())
            .spawn()
            .unwrap(),
    );
    let stdout = daemon.0.stdout.take().unwrap();
    let ready = timeout(
        Duration::from_secs(30),
        tokio::task::spawn_blocking(move || {
            let mut ready = String::new();
            BufReader::new(stdout).read_line(&mut ready).unwrap();
            ready
        }),
    )
    .await;
    let startup_diagnostics = || {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = diagnostics.try_clone().unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        let mut text = String::new();
        file.read_to_string(&mut text).unwrap();
        text
    };
    let ready = ready
        .unwrap_or_else(|error| {
            panic!(
                "daemon readiness deadline exceeded: {error}; status={:?}; stderr={}",
                daemon.0.try_wait(),
                startup_diagnostics(),
            )
        })
        .expect("daemon readiness reader failed");
    assert_eq!(ready.trim(), "ready", "{}", startup_diagnostics());
    drop(inherited);

    timeout(Duration::from_secs(30), async {
        let global = socket::connect_socket(&state_root).await.unwrap();
        let (read, mut write) = global.into_split();
        let mut read = tokio::io::BufReader::new(read);
        socket::write_json_line(&mut write, &json!({"op": "create_session"}))
            .await
            .unwrap();
        let created = socket::read_json_line(&mut read).await.unwrap().unwrap();
        assert_eq!(created["type"], "ok", "{created}");
        let session_id = created["session_id"].as_str().unwrap();
        let id = created["chat_run_id"].as_str().unwrap();
        let session = socket::connect_session_socket(&state_root, session_id)
            .await
            .unwrap();
        let (session_read, mut session_write) = session.into_split();
        let mut session_read = tokio::io::BufReader::new(session_read);
        socket::write_json_line(
            &mut session_write,
            &json!({
                "op": "chat", "session_id": session_id,
                "text": "persist this chat prompt", "turn": "persistence-turn",
                "project_root": root.path(),
            }),
        )
        .await
        .unwrap();
        let reply = socket::read_json_line(&mut session_read).await.unwrap().unwrap();
        assert_eq!(reply["type"], "ok", "{reply}");
        assert_eq!(reply["chat_run_id"], id);

        let dir = state_root.join(format!("{id}-0001"));
        // Wait for actual producer output, rather than racing closure against startup.
        let done_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let log = fs::read_to_string(dir.join("log"));
            if log.as_deref().unwrap_or_default()
                .lines()
                .filter_map(|line| LogRecord::decode(line).ok())
                .any(|record| matches!(record.event, EventKind::Done { text, .. } if text.contains("chat-persistence-reply")))
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < done_deadline,
                "missing Done containing chat-persistence-reply in {}: log={log:?}; state={:?}; daemon_status={:?}",
                dir.display(),
                fs::read_to_string(dir.join("state.json")),
                daemon.0.try_wait(),
            );
            sleep(Duration::from_millis(20)).await;
        }
        drop(session_write);
        drop(session_read);
        drop(write);
        drop(read);

        let _offline = loop {
            if let Some(lock) = socket::GremlinsDaemonLock::try_acquire(&state_root).unwrap() {
                break lock;
            }
            sleep(Duration::from_millis(20)).await;
        };
        let state: Value = serde_json::from_slice(&fs::read(dir.join("state.json")).unwrap()).unwrap();
        assert_eq!(state["kind"], "chat");
        assert_eq!(state["status"], "stopped");
        assert!(dir.join("finished").exists());
        let blob = fs::read_to_string(dir.join("log")).unwrap();
        let records: Vec<LogRecord> = blob.lines().map(|line| LogRecord::decode(line).unwrap()).collect();
        assert!(records.iter().any(|record| {
            record.corr_id.run() == Some(id)
                && matches!(&record.event, EventKind::LogLine { line, .. } if line.contains("agent: completed"))
        }), "chat producer must persist run-scoped LogLines: {blob}");

        let expected_text: String = records.iter().flat_map(|record| record.render_text(id))
            .map(|line| format!("{line}\n")).collect();
        assert!(!expected_text.is_empty());
        let output = cli(root.path()).args(["log", id]).output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert_eq!(output.stdout, expected_text.as_bytes());
    }).await.expect("chat session and daemon must drain");
    peer.join().unwrap();
}
