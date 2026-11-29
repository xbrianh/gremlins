//! Shared, lifetime-safe credential test isolation.

use std::ffi::OsStr;

use crate::test_support::EnvGuard;

pub(super) struct IsolatedEnv {
    // Restore the environment before removing its sandbox.
    guard: EnvGuard,
    _sandbox: tempfile::TempDir,
}

impl IsolatedEnv {
    pub(super) fn set(&mut self, key: &'static str, value: impl AsRef<OsStr>) {
        self.guard.set(key, value);
    }
}

/// Keep an empty sandbox and the environment lock alive for the entire test.
pub(super) fn isolated_env() -> IsolatedEnv {
    let mut guard = EnvGuard::lock();
    for key in [
        "GITHUB_COPILOT_API_KEY",
        "COPILOT_API_KEY",
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "XDG_CONFIG_HOME",
    ] {
        guard.remove(key);
    }
    let sandbox = tempfile::tempdir().unwrap();
    guard.set("GREMLINS_SANDBOX_ROOT", sandbox.path());
    guard.set("HOME", sandbox.path());
    IsolatedEnv {
        guard,
        _sandbox: sandbox,
    }
}

#[test]
fn isolated_env_keeps_empty_sandbox_alive() {
    let _env = isolated_env();
    let home = std::path::PathBuf::from(std::env::var_os("HOME").unwrap());
    let root = std::path::PathBuf::from(std::env::var_os("GREMLINS_SANDBOX_ROOT").unwrap());
    assert_eq!(home, root);
    assert!(root.is_dir());
    assert_eq!(std::fs::read_dir(root).unwrap().count(), 0);
}
