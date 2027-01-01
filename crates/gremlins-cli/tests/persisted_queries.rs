//! Persisted CLI queries and maintenance work without an executor socket.
#![cfg(unix)]

use gremlins::store_test_support::{
    seed_cli_crashed, seed_cli_land, seed_cli_listing, seed_cli_query, seed_cli_running,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::net::UnixListener,
    path::Path,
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
        .env_remove("GREMLINS_PROJECT_ROOT")
        .current_dir(root)
        .args(args)
        .output()
        .unwrap()
}

fn success(output: Output) -> String {
    assert!(
        output.status.success(),
        "status: {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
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
    seed_cli_query(&root);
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
fn unknown_info_reports_how_to_list_gremlins() {
    let root = tempfile::tempdir().unwrap();
    seed_cli_query(&root);
    let output = cli(root.path(), &["info", "gr-unknown-fixture"]);
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains(
            "unknown gremlin \"gr-unknown-fixture\" — use `gremlins ls` to list gremlins"
        ),
        "{stderr}"
    );
}

#[test]
fn persisted_crashed_status_info_and_listing_without_socket() {
    let root = tempfile::tempdir().unwrap();
    let mut child = Command::new("sh").args(["-c", "exit 0"]).spawn().unwrap();
    let pid = child.id();
    child.wait().unwrap();
    let evidence = seed_cli_crashed(&root, pid);
    let before = evidence.read_checkpoint();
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
    assert_eq!(evidence.read_checkpoint(), before);
}

#[test]
fn persisted_running_remains_running_without_socket() {
    let root = tempfile::tempdir().unwrap();
    seed_cli_running(&root);
    let info: Value =
        serde_json::from_str(&success(cli(root.path(), &["info", "gr-running-fixture"]))).unwrap();
    assert_eq!(info["status"], "running");
    let status = success(cli(root.path(), &["gr-running-fixture"]));
    assert_eq!(fields(&status)["status"], "running");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn listing_filters_closed_and_other_projects_and_displays_launch_and_usage() {
    const REMOVE_CHILD: &str = "GREMLINS_PERSISTED_LISTING_REMOVE_CHILD";
    if let Some(root) = std::env::var_os(REMOVE_CHILD) {
        remove_project_and_verify(Path::new(&root)).await;
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let other = root.path().join("other");
    fs::create_dir(&other).unwrap();
    seed_cli_listing(&root);
    let all = success(cli(root.path(), &["ls", "--all"]));
    fn cells(line: &str) -> Vec<&str> {
        line.split("  ")
            .map(str::trim)
            .filter(|cell| !cell.is_empty())
            .collect()
    }
    assert_eq!(
        cells(all.lines().next().unwrap()),
        [
            "ID", "STATUS", "STAGE", "DATE", "PROJECT", "◷", "↑", "↓", "∴", "%", "Σ↑", "↻",
            "LAUNCH"
        ]
    );
    let rows: Vec<_> = all.lines().skip(1).map(cells).collect();
    assert_eq!(
        rows.iter().map(|row| row[0]).collect::<Vec<_>>(),
        [
            "gr-zero-fixture",
            "gr-other-fixture",
            "gr-local-fixture",
            "gr-second-fixture"
        ]
    );
    assert_eq!(rows[1][4], "other");
    assert!(!all.contains("gr-closed-fixture"));
    let local = success(cli(root.path(), &["ls"]));
    assert!(!local.contains("gr-other-fixture"));
    assert!(!local.contains("gr-closed-fixture"));
    let rows: Vec<_> = local.lines().skip(1).map(cells).collect();
    assert_eq!(
        rows.iter().map(|row| row[0]).collect::<Vec<_>>(),
        ["gr-zero-fixture", "gr-local-fixture", "gr-second-fixture"]
    );
    let project = root.path().file_name().unwrap().to_str().unwrap();
    assert_eq!(
        rows[1],
        [
            "gr-local-fixture",
            "done",
            "produce",
            "2026-01-01T10:00:00Z",
            project,
            "1m34s",
            "20k",
            "2k",
            "500",
            "67%",
            "60k",
            "3",
            "gremlins launch fixture"
        ]
    );
    assert_eq!(rows[0][4], project);
    assert_eq!(&rows[0][5..12], ["-", "0", "0", "0", "-", "0", "0"]);
    assert_eq!(rows[2][4], project);
    assert_eq!(&rows[2][5..12], ["-", "20k", "-", "-", "67%", "60k", "-"]);
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "listing_filters_closed_and_other_projects_and_displays_launch_and_usage",
        ])
        .env(REMOVE_CHILD, root.path())
        .env("HOME", root.path())
        .env("GREMLINS_SANDBOX_ROOT", root.path())
        .env_remove("GREMLINS_PROJECT_ROOT")
        .current_dir(root.path())
        .output()
        .unwrap();
    success(child);
}

async fn remove_project_and_verify(root: &Path) {
    use gremlins::{
        config,
        executor::{socket, supervisor},
    };

    config::init_global().unwrap();
    let state_root = config::state_root();
    let _lock = socket::GremlinsDaemonLock::try_acquire(&state_root)
        .unwrap()
        .expect("isolated removal supervisor");
    let listener = socket::bind_socket(&state_root).unwrap();
    let mut connection = socket::connect_socket(&state_root).await.unwrap();
    let daemon = tokio::spawn(supervisor::run_supervisor(listener, state_root));
    // Keep this fixture's daemon alive between the separate removal requests.
    socket::write_json_line(&mut connection, &json!({"op": "version"}))
        .await
        .unwrap();
    let mut connection = tokio::io::BufReader::new(connection);
    socket::read_json_line(&mut connection)
        .await
        .unwrap()
        .expect("supervisor ready");
    success(cli(root, &["rm", "--all"]));
    let listing = success(cli(root, &["ls", "--all"]));
    drop(connection);
    daemon.abort();
    let _ = daemon.await;
    let ids: Vec<_> = listing
        .lines()
        .skip(1)
        .map(|row| row.split_whitespace().next().unwrap())
        .collect();
    assert_eq!(ids, ["gr-other-fixture"]);
}

#[test]
fn land_uses_saved_definition() {
    let root = tempfile::tempdir().unwrap();
    seed_cli_land(&root);
    assert_eq!(
        success(cli(root.path(), &["land", "gr-land-fixture"])),
        "landed"
    );
}
