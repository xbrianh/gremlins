#![cfg(unix)]

use std::process::Command;

#[test]
fn invalid_levels_fail_before_daemon_startup() {
    for level in ["trace", "INFO", "invalid", ""] {
        for args in [
            vec!["launch", "--log-level", level, "missing"],
            vec!["launch", "missing", "--goal", "text", "--log-level", level],
        ] {
            let root = tempfile::tempdir().unwrap();
            let output = Command::new(env!("CARGO_BIN_EXE_gremlins"))
                .args(&args)
                .env_clear()
                .env("HOME", root.path())
                .env("GREMLINS_SANDBOX_ROOT", root.path())
                .current_dir(root.path())
                .output()
                .unwrap();
            assert!(!output.status.success(), "{args:?}");
            assert!(output.stdout.is_empty(), "{args:?}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            let reports_invalid_level = stderr.contains("off, error, warn, info, debug");
            let reports_empty_value =
                level.is_empty() && stderr.contains("--log-level requires a value");
            assert!(
                reports_invalid_level || reports_empty_value,
                "{args:?}: {stderr}"
            );
            assert!(
                !root.path().join("state").exists(),
                "validation started daemon"
            );
        }
    }
}
