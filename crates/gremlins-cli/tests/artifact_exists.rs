//! `gremlins artifact <id> --exists` validation before daemon dispatch.

use std::process::{Command, Output};

struct Fixture {
    root: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        Self {
            root: tempfile::tempdir().unwrap(),
        }
    }

    fn cli(&self, args: &[&str]) -> Output {
        self.command()
            .args(["artifact", "gr-1"])
            .args(args)
            .output()
            .unwrap()
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_gremlins"));
        cmd.env_clear()
            .env("HOME", self.root.path())
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("GREMLINS_SANDBOX_ROOT", self.root.path())
            .current_dir(self.root.path());
        cmd
    }
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn invalid_config_is_not_a_missing_artifact() {
    let fx = Fixture::new();
    let config = fx.root.path().join("config");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(config.join("settings.yaml"), "invalid: [").unwrap();
    let out = fx.cli(&["--exists", "artifact://a"]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    assert!(out.stdout.is_empty() && !out.stderr.is_empty());
}
