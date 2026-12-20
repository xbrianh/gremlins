//! Test-only scaffolding for the state gremlins keeps per process.
//!
//! The path resolvers read `GREMLINS_SANDBOX_ROOT` and `GREMLINS_PROJECT_ROOT`
//! straight from the environment, and cache parsed `settings.yaml` in a
//! process-global. A test that changes either state races every other test that
//! resolves a path. One lock, taken by every module that touches that state,
//! turns the race into an ordering.
//!
//! [`EnvGuard`] owns that lock together with an undo log of the variables its
//! holder touched, so the environment is put back when the guard drops rather
//! than by a `clear_sandbox_env()` at the end of every test — a line that is
//! easy to forget on a new test and to misplace when one panics. [`Sandbox`]
//! and [`with_sandbox`] are the common case: a throwaway sandbox root wired
//! into `GREMLINS_SANDBOX_ROOT`.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use crate::clients::backend::{Backend, RunParams};
use crate::clients::error::ClientError;
use crate::clients::protocol::CompletedRun;
use crate::clients::InteractiveSession;
use crate::config;

#[path = "test_support/event_tests.rs"]
mod events;
pub(crate) use events::{drain_events, drain_log_lines, position, within, Subscription};

pub(crate) use events::tool_process::ToolProcess;

#[track_caller]
pub(crate) fn assert_contains(actual: impl std::fmt::Display, expected: &str) {
    assert!(
        actual.to_string().contains(expected),
        "expected {expected:?} in {actual}"
    );
}

/// A synchronous fixture run on the blocking pool, so gates never stall the runtime.
pub(crate) struct ClosureBackend<F> {
    model: String,
    run: std::sync::Arc<F>,
}

impl<F> ClosureBackend<F>
where
    F: Fn(&RunParams) -> Result<CompletedRun, ClientError> + Send + Sync + 'static,
{
    pub(crate) fn new(model: impl Into<String>, run: F) -> Self {
        Self {
            model: model.into(),
            run: std::sync::Arc::new(run),
        }
    }
}

#[async_trait::async_trait]
impl<F> Backend for ClosureBackend<F>
where
    F: Fn(&RunParams) -> Result<CompletedRun, ClientError> + Send + Sync + 'static,
{
    async fn run(
        &self,
        params: RunParams,
        _interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let run = self.run.clone();
        tokio::task::spawn_blocking(move || run(&params))
            .await
            .expect("fixture backend panicked")
    }

    fn model(&self) -> &str {
        &self.model
    }
}

/// Environment variables cleared while a test owns process state.
const OVERRIDES: &[&str] = &[
    "GREMLINS_SANDBOX_ROOT",
    "GREMLINS_PROJECT_ROOT",
    "GREMLINS_AZURE_OPENAI_ENDPOINT",
    "GREMLINS_AZURE_OPENAI_API_VERSION",
    "GREMLINS_AZURE_OPENAI_TOKEN",
    "GREMLINS_AZURE_OPENAI_API_KEY",
    "GREMLINS_AZURE_OPENAI_AUTH",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_TOKEN",
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_AUTH",
    "ANTHROPIC_AUTH_SCOPE",
    "GREMLINS_AZURE_OPENAI_AUTH_SCOPE",
    "OPENAI_API_KEY",
    "OPENROUTER_API_KEY",
    "XAI_API_KEY",
    "COPILOT_API_KEY",
    "GITHUB_COPILOT_API_KEY",
    "GH_TOKEN",
    "GITHUB_TOKEN",
    "CHATGPT_ACCESS_TOKEN",
    "CHATGPT_API_KEY",
    "OPENAI_BASE_URL",
    "XAI_BASE_URL",
    "OPENROUTER_BASE_URL",
    "GREMLINS_MAX_TOOL_OUTPUT_BYTES",
    "GREMLINS_MAX_PROMPT_BYTES",
    "GREMLINS_COMPACTION_THRESHOLD_TOKENS",
    "GREMLINS_MAX_LANDSCAPE_TOOL_TOKENS",
];

/// Holds the process-state lock and undoes the environment changes its holder
/// made, newest first, when it drops.
///
/// The lock is the one thing every test that resolves a path or parses a
/// config has to share: `config::GLOBAL_CONFIG` caches a `settings.yaml` that was
/// read against whatever `GREMLINS_SANDBOX_ROOT` said at the time, so two tests
/// swapping that variable must not overlap — in any module, not just the same
/// file.
///
/// Poisoning is ignored on purpose: a panicking holder still unwinds through
/// this `Drop`, so the environment is restored even when a test fails.
pub(crate) struct EnvGuard {
    _lock: MutexGuard<'static, ()>,
    undo: Vec<(&'static str, Option<OsString>)>,
}

impl EnvGuard {
    /// Take the lock, start from a clean slate, and keep it until drop.
    pub(crate) fn lock() -> Self {
        static LOCK: Mutex<()> = Mutex::new(());
        let mut guard = EnvGuard {
            _lock: LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
            undo: Vec::new(),
        };
        for key in OVERRIDES {
            guard.remove(key);
        }
        config::clear_global();
        guard
    }

    pub(crate) fn set(&mut self, key: &'static str, value: impl AsRef<OsStr>) {
        self.remember(key);
        std::env::set_var(key, value);
    }

    pub(crate) fn remove(&mut self, key: &'static str) {
        self.remember(key);
        std::env::remove_var(key);
    }

    /// Record a variable's pre-test value once, however often it is rewritten.
    fn remember(&mut self, key: &'static str) {
        if !self.undo.iter().any(|(seen, _)| *seen == key) {
            self.undo.push((key, std::env::var_os(key)));
        }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (key, value) in self.undo.drain(..).rev() {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
        // The cache is keyed to a root that no longer exists.
        config::clear_global();
    }
}

/// A throwaway `GREMLINS_SANDBOX_ROOT`, live for as long as the value is.
///
/// The lock is held until the sandbox drops: the root and the rule that no
/// other test may observe it are the same thing.
pub(crate) struct Sandbox {
    _env: EnvGuard,
    dir: tempfile::TempDir,
}

impl Sandbox {
    /// A sandbox with no `settings.yaml`, so client and stage lookups see the
    /// empty config a fresh machine would.
    pub(crate) fn new() -> Self {
        Self::with_config(None)
    }

    /// A sandbox whose `config/settings.yaml` holds `config_json`.
    pub(crate) fn with_config(config_json: Option<&str>) -> Self {
        Sandbox::with_config_file("settings.yaml", config_json)
    }

    /// A sandbox whose `config/providers.yaml` holds `json` — the file
    /// [`crate::clients::config::Providers`] reads API keys from.
    pub(crate) fn with_providers(json: &str) -> Self {
        Sandbox::with_config_file("providers.yaml", Some(json))
    }

    fn with_config_file(name: &str, contents: Option<&str>) -> Self {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        if let Some(contents) = contents {
            let config_dir = dir.path().join("config");
            std::fs::create_dir_all(&config_dir).unwrap();
            std::fs::write(config_dir.join(name), contents).unwrap();
        }
        env.set("GREMLINS_SANDBOX_ROOT", dir.path());

        Sandbox { _env: env, dir }
    }

    /// The sandbox root: `$GREMLINS_SANDBOX_ROOT` for the duration.
    pub(crate) fn path(&self) -> &Path {
        self.dir.path()
    }

    /// A path inside the sandbox, for asserting where a run put its files.
    #[allow(dead_code)]
    pub(crate) fn join(&self, sub: impl AsRef<Path>) -> PathBuf {
        self.dir.path().join(sub)
    }
}

/// Run `body` against a sandbox root that is gone — and an environment that is
/// restored — by the time it returns.
pub(crate) fn with_sandbox<T>(config_json: Option<&str>, body: impl FnOnce(&Sandbox) -> T) -> T {
    let sandbox = Sandbox::with_config(config_json);
    body(&sandbox)
}

/// A throwaway git repository inside a throwaway sandbox root, wired together
/// so that [`Gremlin::init`] and [`Gremlin::from`] see a real project with a
/// `.gremlins/demo.json` fixture.
///
/// The constructor checks for `git` on `PATH` and runs `git init` + commit;
/// when either fails the fixture is marked skipped and the test should return
/// early without touching any path.
pub(crate) struct GitSandbox {
    _env: EnvGuard,
    sandbox: tempfile::TempDir,
    repo: tempfile::TempDir,
    definition_path: PathBuf,
    skipped: bool,
}

impl GitSandbox {
    /// A sandbox with a strict expanded definition and empty stages.
    pub(crate) fn new() -> Self {
        Self::with_definition(r#"{ "default_model": "openai/true", "stages": [] }"#)
    }

    /// A sandbox whose `.gremlins/demo.json` fixture holds `json`.
    pub(crate) fn with_definition(json: &str) -> Self {
        let mut env = EnvGuard::lock();
        let sandbox = tempfile::tempdir().unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", sandbox.path());

        let repo = tempfile::tempdir().unwrap();
        let definition_path = repo.path().join(".gremlins").join("demo.json");
        let skipped = !git_available() || !init_repo(repo.path(), json);

        GitSandbox {
            _env: env,
            sandbox,
            repo,
            definition_path,
            skipped,
        }
    }

    /// True when git is unavailable or `init_repo` failed — the test should
    /// return early.
    pub(crate) fn is_skipped(&self) -> bool {
        self.skipped
    }

    /// The `.gremlins/demo.json` fixture inside the repo.
    pub(crate) fn definition_path(&self) -> &Path {
        &self.definition_path
    }

    /// The git repository root.
    pub(crate) fn repo_path(&self) -> &Path {
        self.repo.path()
    }

    /// A path inside the sandbox, for asserting where a run put its files.
    pub(crate) fn join(&self, sub: impl AsRef<Path>) -> PathBuf {
        self.sandbox.path().join(sub)
    }
}

fn git_available() -> bool {
    std::process::Command::new("git")
        .arg("--version")
        .output()
        .map(|output| output.status.success())
        .unwrap_or(false)
}

pub(crate) fn git(root: &Path, args: &[&str]) -> std::process::Output {
    std::process::Command::new("git")
        .args(args)
        .current_dir(root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .expect("failed to run git")
}

/// A repository with one commit and a `.gremlins/demo.json` fixture holding `json`.
fn init_repo(root: &Path, json: &str) -> bool {
    if !git(root, &["init", "-q"]).status.success() {
        return false;
    }
    let overlay = root.join(".gremlins");
    if std::fs::create_dir_all(&overlay).is_err() {
        return false;
    }
    if std::fs::write(overlay.join("demo.json"), json).is_err() {
        return false;
    }
    if !git(root, &["add", "."]).status.success() {
        return false;
    }
    git(
        root,
        &[
            "-c",
            "user.email=test@example.com",
            "-c",
            "user.name=Test",
            "commit",
            "-q",
            "-m",
            "init",
        ],
    )
    .status
    .success()
}
