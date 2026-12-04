//! Pure CLI validation coverage for passive watch filters.
#![cfg(unix)]

use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::timeout;

#[test]
fn help_has_no_snapshot_flag() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_gremlins"))
        .args(["watch", "--help"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stdout).contains("--snapshot"));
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
