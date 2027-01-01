//! `gremlins artifact <id> --exists` validation before daemon dispatch.

use std::process::Command;

#[test]
fn invalid_config_is_not_a_missing_artifact() {
    let root = tempfile::tempdir().unwrap();
    let config = root.path().join("config");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(config.join("settings.yaml"), "invalid: [").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_gremlins"))
        .args(["artifact", "gr-1", "--exists", "artifact://a"])
        .env_clear()
        .env("HOME", root.path())
        .env("GREMLINS_SANDBOX_ROOT", root.path())
        .env_remove("GREMLINS_PROJECT_ROOT")
        .current_dir(root.path())
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty() && !out.stderr.is_empty());
}
