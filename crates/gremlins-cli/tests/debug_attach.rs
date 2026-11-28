//! Pure CLI validation and help coverage for exact, input-only debug sessions.
#![cfg(unix)]

use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::timeout;

struct Fixture {
    root: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        Self {
            root: tempfile::tempdir().unwrap(),
        }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_gremlins"));
        command
            .env_clear()
            .env("HOME", self.root.path())
            .env("GREMLINS_SANDBOX_ROOT", self.root.path())
            .current_dir(self.root.path())
            .stdin(Stdio::null())
            .kill_on_drop(true);
        command
    }
}

#[tokio::test]
async fn run_only_is_usage_error() {
    let fixture = Fixture::new();
    let output = timeout(
        Duration::from_secs(10),
        fixture.command().args(["debug", "run"]).output(),
    )
    .await
    .expect("CLI did not exit promptly")
    .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Usage:"), "{stderr}");
    assert!(stderr.contains("STAGE_RUN_ID"), "{stderr}");
}

#[tokio::test]
async fn help_documents_exact_input_and_local_exit() {
    let fixture = Fixture::new();
    let output = timeout(
        Duration::from_secs(10),
        fixture.command().args(["debug", "--help"]).output(),
    )
    .await
    .expect("CLI did not exit promptly")
    .unwrap();
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    for term in [
        "STAGE_RUN_ID",
        "input",
        "/pause",
        "/step",
        "/continue",
        "/quit",
        "/exit",
        "EOF",
    ] {
        assert!(help.contains(term), "missing {term}: {help}");
    }
    assert!(!help.contains("debugger mode"), "{help}");
}
