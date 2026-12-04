//! Pure CLI validation and help coverage for exact, input-only debug sessions.
#![cfg(unix)]

use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::timeout;

async fn debug(args: &[&str]) -> std::process::Output {
    let root = tempfile::tempdir().unwrap();
    timeout(
        Duration::from_secs(10),
        Command::new(env!("CARGO_BIN_EXE_gremlins"))
            .arg("debug")
            .args(args)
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
    .unwrap()
}

#[tokio::test]
async fn run_only_is_usage_error() {
    let output = debug(&["run"]).await;
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("Usage:"), "{stderr}");
    assert!(stderr.contains("STAGE_RUN_ID"), "{stderr}");
}

#[tokio::test]
async fn help_documents_exact_input_and_local_exit() {
    let output = debug(&["--help"]).await;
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
