//! `gremlins artifact <id> --exists` persisted-file and CLI validation tests.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use gremlins::executor::state::FileSystemStateStore;

/// Fixtures set a process-wide env var, so tests must not overlap.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct Fixture {
    _serial: std::sync::MutexGuard<'static, ()>,
    root: tempfile::TempDir,
    artifacts: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let root = tempfile::tempdir().unwrap();
        std::env::set_var("GREMLINS_SANDBOX_ROOT", root.path());
        let mut initial = serde_json::Map::new();
        initial.insert("id".into(), "gr-1".into());
        let store = FileSystemStateStore::create("gr-1", &initial, false).unwrap();
        let artifacts = store.root_dir().join("artifacts");
        std::fs::create_dir_all(&artifacts).unwrap();
        Fixture {
            _serial: serial,
            root,
            artifacts,
        }
    }

    fn store(&self) -> FileSystemStateStore {
        FileSystemStateStore::open("gr-1").unwrap()
    }

    async fn bind(&self, name: &str, path: &Path) {
        let key = format!("artifact://{name}");
        self.store()
            .commit(&key, path.to_str().unwrap())
            .await
            .unwrap();
    }

    fn cli(&self, id: &str, args: &[&str]) -> Output {
        self.command()
            .args(["artifact", id])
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

    /// Every file and directory under the sandbox, sorted, with sizes.
    fn tree(&self) -> Vec<(PathBuf, u64)> {
        fn walk(dir: &Path, out: &mut Vec<(PathBuf, u64)>) {
            for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                let path = entry.path();
                if path.extension().is_some_and(|e| e == "sock" || e == "lock") {
                    continue;
                }
                let meta = entry.metadata().unwrap();
                out.push((path.clone(), meta.len()));
                if meta.is_dir() {
                    walk(&path, out);
                }
            }
        }
        let mut out = Vec::new();
        walk(self.store().root_dir(), &mut out);
        out.sort();
        out
    }
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn exists_contract_on_persisted_run() {
    let fx = Fixture::new();
    let marker = fx.artifacts.join("marker");
    std::fs::write(&marker, "").unwrap();
    let moved = fx.root.path().join("elsewhere.txt");
    std::fs::write(&moved, "data").unwrap();
    fx.bind("marker", &marker).await;
    fx.bind("moved", &moved).await;
    // Orphan at an unbound key's default destination.
    std::fs::write(fx.artifacts.join("orphan"), "x").unwrap();
    // Bound but deleted, and bound to a directory.
    let deleted = fx.artifacts.join("deleted");
    std::fs::write(&deleted, "").unwrap();
    fx.bind("deleted", &deleted).await;
    std::fs::remove_file(deleted).unwrap();
    std::fs::create_dir(fx.artifacts.join("dir")).unwrap();
    fx.bind("dir", &fx.artifacts.join("dir")).await;

    let ok = fx.cli(
        "gr-1",
        &["--exists", "artifact://marker", "artifact://moved"],
    );
    assert_eq!(ok.status.code(), Some(0), "{}", stderr(&ok));
    assert!(ok.stdout.is_empty() && ok.stderr.is_empty());

    let registry = fx.store().root_dir().join("registry.json");
    let bindings = std::fs::read(&registry).unwrap();
    let before = fx.tree();
    let mixed = fx.cli(
        "gr-1",
        &[
            "--exists",
            "artifact://orphan",
            "artifact://marker",
            "artifact://deleted",
            "artifact://dir",
            "artifact://deleted",
            "artifact://nested/never/made.txt",
        ],
    );
    assert_eq!(mixed.status.code(), Some(1), "{}", stderr(&mixed));
    assert_eq!(
        stderr(&mixed).lines().collect::<Vec<_>>(),
        [
            "artifact://orphan",
            "artifact://deleted",
            "artifact://dir",
            "artifact://nested/never/made.txt"
        ]
    );
    assert!(mixed.stdout.is_empty());
    assert_eq!(before, fx.tree(), "query must not write");
    assert_eq!(bindings, std::fs::read(registry).unwrap());

    // Operational failures never exit 1.
    let bad_uri = fx.cli("gr-1", &["--exists", "artifact://orphan", "http://nope"]);
    let unknown = fx.cli("gr-nope", &["--exists", "artifact://marker"]);
    let conflict = fx.cli("gr-1", &["--exists", "artifact://marker", "--list"]);
    let conflict_put = fx.cli("gr-1", &["--exists", "artifact://marker", "--put", "x"]);
    let conflict_get = fx.cli("gr-1", &["artifact://a", "--exists", "artifact://b"]);
    let conflict_json = fx.cli("gr-1", &["--json-path", "foo", "--exists", "artifact://b"]);
    let empty = fx.cli("gr-1", &["--exists"]);
    for out in [
        &bad_uri,
        &unknown,
        &conflict,
        &conflict_put,
        &conflict_get,
        &conflict_json,
        &empty,
    ] {
        assert!(out.status.code().is_some_and(|c| c >= 2), "{}", stderr(out));
        assert!(!stderr(out).is_empty());
    }

    // A corrupt registry is an error, not "missing".
    std::fs::write(fx.store().root_dir().join("registry.json"), "{not json").unwrap();
    let corrupt = fx.cli("gr-1", &["--exists", "artifact://marker"]);
    assert!(
        corrupt.status.code().is_some_and(|c| c >= 2),
        "{}",
        stderr(&corrupt)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn scope_token_requires_utf8_but_is_ignored_for_registered_reads() {
    use std::os::unix::ffi::OsStrExt;
    let fx = Fixture::new();
    let marker = fx.artifacts.join("marker");
    std::fs::write(&marker, "").unwrap();
    fx.bind("marker", &marker).await;

    let run = |token: &std::ffi::OsStr| {
        fx.command()
            .args(["artifact", "gr-1", "--exists", "artifact://marker"])
            .env("GREMLINS_ARTIFACT_CHECK_SCOPE", token)
            .output()
            .unwrap()
    };
    let non_utf8 = run(std::ffi::OsStr::from_bytes(&[0xff, 0xfe]));
    assert!(
        non_utf8.status.code().is_some_and(|c| c >= 2),
        "{}",
        stderr(&non_utf8)
    );
    assert!(!stderr(&non_utf8).is_empty());
    assert!(non_utf8.stdout.is_empty());
    // Registered reads must ignore the token entirely.
    let read = fx
        .command()
        .args(["artifact", "gr-1", "artifact://marker"])
        .env("GREMLINS_ARTIFACT_CHECK_SCOPE", "guessed-token")
        .output()
        .unwrap();
    assert_eq!(read.status.code(), Some(0), "{}", stderr(&read));
}

#[test]
fn invalid_config_is_not_a_missing_artifact() {
    let fx = Fixture::new();
    let config = fx.root.path().join("config");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(config.join("settings.yaml"), "invalid: [").unwrap();
    let out = fx.cli("gr-1", &["--exists", "artifact://a"]);
    assert!(out.status.code().is_some_and(|c| c >= 2));
    assert!(out.stdout.is_empty() && !out.stderr.is_empty());
}
