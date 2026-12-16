//! Persisted CLI queries and maintenance work without an executor socket.
#![cfg(unix)]

use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::net::UnixListener,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

fn cli(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_gremlins"))
        .env("HOME", root)
        .env("GREMLINS_SANDBOX_ROOT", root)
        .current_dir(root)
        .args(args)
        .output()
        .unwrap()
}

fn success(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn fixture(root: &Path, id: &str, extra: Value) -> PathBuf {
    let dir = root.join("state").join(format!("{id}-0001"));
    fs::create_dir_all(&dir).unwrap();
    let mut state = json!({
        "id": id, "status": "done", "kind": "fixture",
        "cursor": {"name": "produce", "type": "exec", "done": true},
        "project_root": root, "started_at": "2026-01-01T00:00:00Z",
        "attempt": "0001", "exit_code": 0
    });
    state
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    fs::write(dir.join("state.json"), state.to_string()).unwrap();
    dir
}

struct SocketProbe {
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<io::Result<usize>>>,
}

impl SocketProbe {
    fn bind(path: &Path) -> Self {
        let listener = UnixListener::bind(path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stop);
        let worker = thread::spawn(move || {
            let mut connections = 0;
            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        connections += 1;
                        // Close immediately so accidental RPCs cannot wait for a reply.
                        drop(stream);
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        // Drain queued connections before stopping, avoiding a race
                        // between the last CLI command and this worker.
                        if worker_stop.load(Ordering::Acquire) {
                            return Ok(connections);
                        }
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => return Err(error),
                }
            }
        });
        Self {
            stop,
            worker: Some(worker),
        }
    }

    fn finish(mut self) -> usize {
        self.stop.store(true, Ordering::Release);
        self.worker.take().unwrap().join().unwrap().unwrap()
    }
}

impl Drop for SocketProbe {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            // Also shut down on assertion failures without panicking during unwind.
            let _ = worker.join();
        }
    }
}

fn fields(text: &str) -> BTreeMap<&str, &str> {
    text.lines()
        .map(|line| {
            let (key, value) = line.split_once(':').unwrap();
            (key, value.trim())
        })
        .collect()
}

#[test]
fn finished_status_and_info_preserve_keys_and_exit_code_without_socket() {
    let root = tempfile::tempdir().unwrap();
    let dir = fixture(
        root.path(),
        "gr-query-fixture",
        json!({"exit_code": 7, "pid": 123, "ended_at": "end"}),
    );
    fs::write(dir.join("finished"), "").unwrap();
    let probe = SocketProbe::bind(&root.path().join("state/executor.sock"));
    let status = success(cli(root.path(), &["gr-query-fixture"]));
    let status = fields(&status);
    assert_eq!(status["status"], "done");
    assert_eq!(status["exit_code"], "7");
    assert_eq!(status["pid"], "123");
    let info: Value =
        serde_json::from_str(&success(cli(root.path(), &["info", "gr-query-fixture"]))).unwrap();
    let expected = [
        "id",
        "status",
        "stage",
        "definition",
        "project_root",
        "workdir",
        "state_dir",
        "artifact_dir",
        "started_at",
        "ended_at",
        "exit_code",
        "pid",
        "model",
        "attempt",
        "kind",
        "token_usage",
        "total_cost_usd",
        "log_file",
        "bail_info",
        "active_invocations",
    ];
    assert_eq!(info.as_object().unwrap().len(), expected.len());
    for key in expected {
        assert!(info.get(key).is_some(), "missing {key}");
    }
    assert_eq!(
        probe.finish(),
        0,
        "persisted queries contacted the executor"
    );
    assert_eq!(info["active_invocations"], json!([]));
    assert_eq!(info["exit_code"], json!(7));
    assert_eq!(info["pid"], json!(123));
    assert_eq!(status.len(), 15);
    for (key, value) in status {
        let expected = &info[key];
        assert_eq!(
            value,
            if expected.is_null() {
                String::new()
            } else {
                expected
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| expected.to_string())
            },
            "{key}"
        );
    }
}

#[test]
fn persisted_crashed_status_info_and_listing_without_socket() {
    let root = tempfile::tempdir().unwrap();
    let mut child = Command::new("sh").args(["-c", "exit 0"]).spawn().unwrap();
    let pid = child.id();
    child.wait().unwrap();
    let dir = fixture(
        root.path(),
        "gr-crashed-fixture",
        json!({"status": "running", "pid": pid, "exit_code": null}),
    );
    let before = fs::read(dir.join("state.json")).unwrap();
    let probe = SocketProbe::bind(&root.path().join("state/executor.sock"));
    let status = success(cli(root.path(), &["gr-crashed-fixture"]));
    assert!(status.contains("status:        orphan"), "{status}");
    assert_eq!(fields(&status)["status"], "orphan");
    let info: Value =
        serde_json::from_str(&success(cli(root.path(), &["info", "gr-crashed-fixture"]))).unwrap();
    assert_eq!(info["status"], "orphan");
    assert_eq!(info["pid"], pid);
    let listing = success(cli(root.path(), &["ls"]));
    let row = listing
        .lines()
        .find(|line| line.contains("gr-crashed-fixture"))
        .unwrap();
    assert!(row.split_whitespace().any(|cell| cell == "orphan"), "{row}");
    assert_eq!(
        probe.finish(),
        0,
        "persisted queries contacted the executor"
    );
    assert_eq!(fs::read(dir.join("state.json")).unwrap(), before);
}

#[test]
fn persisted_running_remains_running_without_socket() {
    let root = tempfile::tempdir().unwrap();
    fixture(
        root.path(),
        "gr-running-fixture",
        json!({"status": "running", "exit_code": null}),
    );
    let info: Value =
        serde_json::from_str(&success(cli(root.path(), &["info", "gr-running-fixture"]))).unwrap();
    assert_eq!(info["status"], "running");
    let status = success(cli(root.path(), &["gr-running-fixture"]));
    assert_eq!(fields(&status)["status"], "running");
}

#[test]
fn listing_filters_closed_and_other_projects_and_displays_launch_and_usage() {
    let root = tempfile::tempdir().unwrap();
    let other = root.path().join("other");
    fs::create_dir(&other).unwrap();
    fixture(
        root.path(),
        "gr-local-fixture",
        json!({
            "metadata": {"cli": {"launch_cmd": "gremlins launch fixture"}},
            "token_usage": {"prompt_tokens": 123, "completion_tokens": 45, "reasoning_tokens": 6, "cached_input_tokens": 0, "cache_creation_input_tokens": 7, "turns": 8},
            "total_cost_usd": 1.25
        }),
    );
    fixture(
        root.path(),
        "gr-other-fixture",
        json!({"project_root": other}),
    );
    let closed = fixture(root.path(), "gr-closed-fixture", json!({}));
    fs::write(closed.join("closed"), "").unwrap();
    let all = success(cli(root.path(), &["ls"]));
    let header = all.lines().next().unwrap();
    for column in [
        "ID",
        "STATUS",
        "STAGE",
        "DATE",
        "PROJECT",
        "LAUNCH",
        "TOKENS IN",
        "TOKENS OUT",
        "REASONING",
        "Cached input %",
        "NEW",
        "TURNS",
        "COST",
    ] {
        assert!(header.contains(column), "missing {column}: {header}");
    }
    assert!(all.contains("gr-local-fixture"));
    assert!(all.contains("gr-other-fixture"));
    assert!(!all.contains("gr-closed-fixture"));
    let here = success(cli(root.path(), &["ls", "--here"]));
    assert!(!here.contains("gr-other-fixture"));
    assert!(!here.contains("gr-closed-fixture"));
    let row = here
        .lines()
        .find(|line| line.contains("gr-local-fixture"))
        .unwrap();
    assert!(row.contains("gremlins launch fixture"), "{row}");
    for cell in ["123", "45", "6", "7", "8", "$1.2500"] {
        assert!(
            row.split_whitespace().any(|part| part == cell),
            "missing {cell}: {row}"
        );
    }
}

#[test]
fn removing_running_run_refuses_without_daemon() {
    let root = tempfile::tempdir().unwrap();
    let dir = fixture(
        root.path(),
        "gr-running-fixture",
        json!({"status": "running"}),
    );
    let before = fs::read(dir.join("state.json")).unwrap();
    let output = cli(root.path(), &["rm", "gr-running-fixture"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("running"));
    assert_eq!(fs::read(dir.join("state.json")).unwrap(), before);
    assert!(!dir.join("closed").exists());
}

#[test]
fn clean_done_purges_without_daemon() {
    let root = tempfile::tempdir().unwrap();
    let dir = fixture(root.path(), "gr-clean-fixture", json!({}));
    fs::write(dir.join("finished"), "").unwrap();
    success(cli(root.path(), &["clean", "gr-clean-fixture"]));
    assert!(!dir.exists());
}

#[test]
fn land_definition_rejects_malformed_revision_with_original_error() {
    for revision in [Value::Null, json!(42)] {
        let root = tempfile::tempdir().unwrap();
        fixture(
            root.path(),
            "land-invalid",
            json!({"definition_revision": revision}),
        );
        let output = cli(root.path(), &["land", "land-invalid"]);
        assert!(!output.status.success());
        assert_eq!(
            String::from_utf8(output.stderr).unwrap().trim(),
            "gremlins: gremlin land-invalid: invalid definition_revision"
        );
    }
}

#[test]
fn land_uses_committed_revision_and_legacy_alias() {
    for revision in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let extra = if revision {
            json!({"definition_revision": "committed"})
        } else {
            json!({})
        };
        let dir = fixture(root.path(), "gr-land-fixture", extra);
        let definition = json!({"default_model": "cmd/true", "stages": [], "land": {"land_cmds": ["printf landed"]}});
        if revision {
            fs::create_dir(dir.join("definition-revisions")).unwrap();
            fs::write(
                dir.join("definition-revisions/committed.json"),
                definition.to_string(),
            )
            .unwrap();
            fs::write(dir.join("definition.json"), "stale invalid alias").unwrap();
        } else {
            fs::write(dir.join("definition.json"), definition.to_string()).unwrap();
        }
        assert_eq!(
            success(cli(root.path(), &["land", "gr-land-fixture"])),
            "landed"
        );
    }
}
