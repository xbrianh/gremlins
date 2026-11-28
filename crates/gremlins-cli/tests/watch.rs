//! Pure CLI validation coverage for passive watch filters.
#![cfg(unix)]

use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::timeout;

#[tokio::test]
async fn malformed_filters_fail_before_connecting() {
    for flag in ["--stage", "--stage-run-id"] {
        for value in ["", "   "] {
            let root = tempfile::tempdir().unwrap();
            let output = timeout(
                Duration::from_secs(10),
                Command::new(env!("CARGO_BIN_EXE_gremlins"))
                    .args(["watch", "parent", flag, value, "--snapshot"])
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
            assert!(!output.status.success());
            assert!(String::from_utf8_lossy(&output.stderr).contains("must be a nonempty string"));
        }
    }
}
