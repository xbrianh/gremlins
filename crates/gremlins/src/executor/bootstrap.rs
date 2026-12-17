//! Worktree bootstrap, before a definition's stages:
//!
//! 1. `bootstrap.bind` — launch-only source-to-artifact bindings.
//! 2. `bootstrap.launch_cmds` — launch-only, `{var}`-substituted shell commands.
//! 3. `bootstrap.cmds` — per-worktree shell setup, including forks.
//! 4. `bootstrap.outputs` — launch-only registration of command outputs.

use std::collections::HashMap;
use std::path::Path;

use crate::artifacts::uri::Uri;
use crate::core::proc::{run_logged_commands, ProcError};
use crate::core::text::{truncate, truncate_tail};
use crate::executor::gremlin::Gremlin;
use crate::executor::state::contracts::BlobMode;
use crate::executor::RunError;
use crate::schemas::bootstrap::substitute_bootstrap_vars;

// ---------------------------------------------------------------------------
// Shell runner
// ---------------------------------------------------------------------------

/// Run `cmds` in `cwd` under `env`. A non-zero exit is a
/// [`RunError::BootstrapFailed`].
///
/// Each command runs in one instrumented bash session so shell state
/// (variables, `cd`, etc.) is preserved across command boundaries, and the
/// script stops at the first failure (mirroring the old `&&` semantics).
///
/// `GREMLINS_BOOTSTRAP_CWD` is injected alongside the gremlin's resolved
/// environment, so bootstrap sees the same system variables as every stage —
/// plus the one variable that tells it where it is.
pub async fn run_bootstrap(
    cmds: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    log_writer: Option<Box<dyn std::io::Write + Send>>,
) -> Result<(), RunError> {
    let cmds: Vec<String> = cmds
        .iter()
        .filter(|cmd| !cmd.trim().is_empty())
        .map(|cmd| cmd.trim().to_string())
        .collect();
    if cmds.is_empty() {
        return Ok(());
    }

    // Canonicalize: on macOS /var and /tmp are symlinks to /private/…,
    // so the path the caller hands us may differ from the physical path
    // the kernel reports to `pwd` when the child process starts.
    let cwd = std::fs::canonicalize(cwd).map_err(|error| RunError::BootstrapFailed {
        exit_code: 1,
        stderr: format!("canonicalize cwd: {error}"),
    })?;

    let mut env = env.clone();
    env.insert(
        "GREMLINS_BOOTSTRAP_CWD".to_string(),
        cwd.to_string_lossy().into_owned(),
    );

    let empty_env = HashMap::new();
    let result = run_logged_commands(
        "bootstrap",
        &cmds,
        &cwd,
        &env,
        &empty_env,
        None,
        log_writer,
        None,
    )
    .await;

    match result {
        Ok(r) if r.rc == 0 => {
            log::info!("bootstrap ok");
            Ok(())
        }
        Ok(r) => {
            // Prefer stderr: the instrumented script prints `printf` headers
            // to stdout, and the real failure reason lands on stderr.  When
            // stderr is blank, fall back to the combined output so silent
            // failures still surface *something* (e.g. `exit 1` with no
            // message).  Grab the tail of combined output — the failing
            // command is at the end, not the beginning.
            let (detail, tail) = if !r.stderr.is_empty() {
                (
                    truncate_tail(&r.stderr, 2000),
                    truncate_tail(&r.stderr, 500),
                )
            } else {
                (
                    truncate_tail(&r.output, 2000),
                    truncate_tail(&r.output, 500),
                )
            };
            let msg = format!("bootstrap failed (exit {}): {}", r.rc, detail);
            log::error!("{msg}");
            Err(RunError::BootstrapFailed {
                exit_code: r.rc,
                stderr: tail,
            })
        }
        Err(ProcError::CalledProcessError(rc, stdout, stderr)) => {
            let detail = failure_detail(&stdout, &stderr);
            let msg = format!("bootstrap failed (exit {rc}): {}", truncate(&detail, 2000));
            log::error!("{msg}");
            Err(RunError::BootstrapFailed {
                exit_code: rc,
                stderr: truncate(&detail, 500),
            })
        }
        Err(error) => Err(RunError::BootstrapFailed {
            exit_code: 1,
            stderr: error.to_string(),
        }),
    }
}

/// The failure text for a non-zero bootstrap exit.
///
/// `stderr` is the interesting stream, but a command that fails silently on it
/// still said something on stdout — and a stream carrying only whitespace says
/// nothing at all, so it is no reason to ignore the other one.
fn failure_detail(stdout: &[u8], stderr: &[u8]) -> String {
    let stderr = String::from_utf8_lossy(stderr);
    let trimmed = stderr.trim();
    if trimmed.is_empty() {
        String::from_utf8_lossy(stdout).trim().to_string()
    } else {
        trimmed.to_string()
    }
}

/// Resolve a bootstrap source value and bind it as the artifact at `uri_str`.
///
/// A value that is an already-existing absolute path — or, when relative,
/// one that exists under `project_root` — is copied into the registry;
/// anything else is inline text and written. Relative values are deliberately
/// never checked against the process cwd: a daemon might have a same-named
/// file in its own working directory, and that must not steal a mixed
/// `filepath`/`string` inline value. An absent or empty source is an optional
/// source with nothing to bind, so it is a no-op rather than an error.
async fn bind_argument(
    source_key: &str,
    uri_str: &str,
    gremlin: &mut Gremlin,
) -> Result<(), RunError> {
    let value = match gremlin.stage_inputs.get(source_key) {
        Some(value) if !value.is_empty() => value.clone(),
        _ => return Ok(()),
    };

    let uri = Uri::parse(uri_str).map_err(|error| RunError::BootstrapFailed {
        exit_code: 1,
        stderr: error.to_string(),
    })?;

    let direct = Path::new(&value);
    let from_project = (!gremlin.project_root.as_os_str().is_empty())
        .then(|| gremlin.project_root.join(&value))
        .filter(|path| path.is_file());

    let bound = if direct.is_absolute() && direct.is_file() {
        gremlin.state.copy_into_registry(&uri, direct).await
    } else if let Some(path) = from_project {
        gremlin.state.copy_into_registry(&uri, &path).await
    } else {
        gremlin.state.write_into_registry(&uri, &value).await
    };

    bound
        .map_err(|error| RunError::BootstrapFailed {
            exit_code: 1,
            stderr: error.to_string(),
        })
        .map(|_| ())
}

// ---------------------------------------------------------------------------
// Definition bootstrap
// ---------------------------------------------------------------------------

/// Run a gremlin's bootstrap, in order, against its own worktree.
///
/// Every piece of state it needs — the worktree, the resolved environment, the
/// stage inputs, the registry — already lives on `gremlin`, so the caller is a
/// single guard and a single call.
pub async fn run_definition_bootstrap(
    gremlin: &mut Gremlin,
    skip_launch: bool,
) -> Result<(), RunError> {
    // Snapshot the bootstrap block: binding borrows `gremlin` mutably for
    // its registry, so the commands cannot stay borrowed from the definition.
    let bootstrap = gremlin.definition.bootstrap().clone();
    let cwd = gremlin.cwd();
    let env = gremlin.env.clone();

    // For the initial launch (not a fork), run launch_cmds first so the
    // workspace checkout exists before per-workspace cmds run against it.
    // For a fork, launch_cmds already ran in the parent; only cmds need to
    // execute here.
    if !skip_launch
        && (!bootstrap.launch_cmds.is_empty()
            || !bootstrap.bind.is_empty()
            || !bootstrap.outputs.is_empty())
    {
        let msg = format!(
            "running {} binding(s) and {} launch command(s)",
            bootstrap.bind.len(),
            bootstrap.launch_cmds.len()
        );
        log::info!("{msg}");

        // Every declared source key gets a value, even an absent one, so an
        // optional `{plan}` substitutes to an empty string instead of leaking
        // the literal placeholder into a shell command.
        // When a source has a `default`, that default is used instead of an
        // empty string — CLI overrides take priority via `stage_inputs`.
        let mut values: HashMap<String, String> = gremlin.stage_inputs.clone();
        if let Some(source) = &bootstrap.source {
            for key in source.all_sources() {
                // Compute the default (if any) before the entry call so that
                // `key` can be moved directly without cloning.
                // CLI-provided `stage_inputs` take priority — the default is
                // only used when no value was supplied at all.
                let default = source
                    .get(&key)
                    .and_then(|s| s.default.clone())
                    .unwrap_or_default();
                values.entry(key).or_insert(default);
            }
        }

        // Push the merged effective values back into stage_inputs so that
        // bindings see the same defaults as shell-command
        // substitution. CLI-provided values still take priority because
        // `values` started as a clone of `stage_inputs`.
        gremlin.stage_inputs = values.clone();

        for (source_key, uri) in &bootstrap.bind {
            bind_argument(source_key, uri, gremlin).await?;
        }

        // Output paths are launch-only bindings, not argument values. Prepare
        // their directories before any launch command can write to them.
        for (name, uri_str) in &bootstrap.outputs {
            let failed = |error: String| RunError::BootstrapFailed {
                exit_code: 1,
                stderr: format!("bootstrap output {name:?}: {error}"),
            };
            let uri = Uri::parse(uri_str).map_err(|error| failed(error.to_string()))?;
            let path = gremlin
                .state
                .path_for_uri(&uri)
                .await
                .map_err(|error| failed(error.to_string()))?;
            let path = std::path::absolute(path).map_err(|error| failed(error.to_string()))?;
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(|error| failed(error.to_string()))?;
            }
            let name = name.strip_suffix('?').unwrap_or(name);
            let value = path.to_string_lossy().into_owned();
            values.insert(name.to_owned(), value.clone());
            values.insert(name.replace('-', "_"), value.clone());
            values.insert(name.replace('_', "-"), value);
        }

        let shell_cmds: Vec<String> = bootstrap
            .launch_cmds
            .iter()
            .map(|command| substitute_bootstrap_vars(command, &cwd, &values))
            .collect();

        if !shell_cmds.is_empty() {
            let log_writer = gremlin
                .state
                .open_blob("command_logs/bootstrap.log", BlobMode::Append)
                .ok()
                .map(|b| b as Box<dyn std::io::Write + Send>);
            run_bootstrap(&shell_cmds, &cwd, &env, log_writer).await?;
        }
    }

    if !bootstrap.cmds.is_empty() {
        let log_writer = gremlin
            .state
            .open_blob("command_logs/bootstrap.log", BlobMode::Append)
            .ok()
            .map(|b| b as Box<dyn std::io::Write + Send>);
        run_bootstrap(&bootstrap.cmds, &cwd, &env, log_writer).await?;
    }

    if !skip_launch && !bootstrap.outputs.is_empty() {
        let msg = format!(
            "registering {} bootstrap output(s)",
            bootstrap.outputs.len()
        );
        log::info!("{msg}");
        run_outputs(gremlin, &bootstrap.outputs).await?;
    }

    Ok(())
}

/// Register bootstrap outputs directly in the main registry.
///
/// Output registration stands outside the pipeline stage model — it is a mechanical
/// binding step that registers files already written by bootstrap commands.
/// The file already lives at the path resolved by `path_for_uri`, so we commit
/// the binding directly rather than copying the file onto itself.
async fn run_outputs(
    gremlin: &mut Gremlin,
    outputs: &HashMap<String, String>,
) -> Result<(), RunError> {
    for (name, uri_str) in outputs {
        let failed = |error: String| RunError::BootstrapFailed {
            exit_code: 1,
            stderr: format!("bootstrap output {name:?}: {error}"),
        };
        let uri = Uri::parse(uri_str).map_err(|e| failed(e.to_string()))?;
        let path = gremlin
            .state
            .path_for_uri(&uri)
            .await
            .map_err(|e| failed(e.to_string()))?;
        match std::fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => {
                return Err(failed(format!(
                    "artifact {uri_str:?} at {path} is not a file"
                )));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && name.ends_with('?') => {
                continue;
            }
            Err(error) => {
                return Err(failed(format!(
                    "cannot inspect artifact {uri_str:?} at {path}: {error}"
                )));
            }
        }
        gremlin
            .state
            .commit(&uri.to_string(), &path)
            .await
            .map_err(|e| failed(e.to_string()))?;
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::test_harness::GremlinBuilder;

    use crate::schemas::bootstrap::{Bootstrap, InputSource, InputSources};

    // --- failure detail ---

    #[test]
    fn failure_detail_prefers_stderr() {
        assert_eq!(failure_detail(b"", b"boom\n"), "boom");
        assert_eq!(failure_detail(b"chatter", b"boom"), "boom");
    }

    #[test]
    fn failure_detail_falls_back_to_stdout() {
        // An absent stderr and a whitespace-only one are equally silent.
        assert_eq!(failure_detail(b"only stdout", b""), "only stdout");
        assert_eq!(failure_detail(b"only stdout", b"\n\t  "), "only stdout");
        assert_eq!(failure_detail(b"", b"\n"), "");
    }

    // --- run_bootstrap ---

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).into()).collect()
    }

    async fn bootstrap_commands(commands: &[&str]) -> Result<(), RunError> {
        let dir = tempfile::tempdir().unwrap();
        let env = std::env::vars().collect();
        run_bootstrap(&strings(commands), dir.path(), &env, None).await
    }

    #[tokio::test]
    async fn run_bootstrap_is_a_noop_without_commands() {
        assert!(bootstrap_commands(&[]).await.is_ok());
        assert!(bootstrap_commands(&["   "]).await.is_ok());
    }

    #[tokio::test]
    async fn run_bootstrap_reports_the_exit_code() {
        let error = bootstrap_commands(&["exit 7"]).await.unwrap_err();
        assert_exit_code(error, 7);
    }

    #[tokio::test]
    async fn run_bootstrap_reports_stdout_when_stderr_is_blank() {
        // stderr says nothing but a newline; the reason is on stdout.
        let error = bootstrap_commands(&["printf 'the reason'; printf '\\n' >&2; exit 9"])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("the reason"), "got: {error}");
    }

    #[tokio::test]
    async fn run_bootstrap_injects_the_cwd_variable() {
        bootstrap_commands(&["test \"$GREMLINS_BOOTSTRAP_CWD\" = \"$(pwd)\""])
            .await
            .unwrap();
    }

    // --- definition bootstrap ---

    #[tokio::test]
    async fn cmds_run_in_the_worktree() {
        let (sandbox, _gremlin) =
            bootstrapped(command_bootstrap("echo hello > marker.txt"), &[]).await;

        assert!(sandbox.path().join("worktree").join("marker.txt").is_file());
    }

    #[tokio::test]
    async fn bind_copies_a_source_file() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("plan.md");
        std::fs::write(&source, "# plan\n").unwrap();

        let bootstrap = binding_bootstrap("plan", "artifact://plan.md");
        let (_sandbox, gremlin) =
            bootstrapped(bootstrap, &[("plan", &source.to_string_lossy())]).await;

        assert!(gremlin.state.is_registered("artifact://plan.md").await);
        assert_artifact(&gremlin, "artifact://plan.md", "# plan\n").await;
    }

    #[tokio::test]
    async fn bind_preserves_relative_inline_text_from_process_cwd() {
        let cwd = std::env::current_dir().unwrap();
        let cwd_file = tempfile::NamedTempFile::new_in(&cwd).unwrap();
        std::fs::write(cwd_file.path(), "same-named file in process cwd").unwrap();
        let file_name = cwd_file.path().file_name().unwrap().to_str().unwrap();

        let (_sandbox, gremlin) = bootstrapped(bind_note(), &[("note", file_name)]).await;

        assert_eq!(
            artifact(&gremlin, "artifact://note.txt").await,
            file_name,
            "relative inline text must stay verbatim even when the process cwd has a same-named file"
        );
    }

    #[tokio::test]
    async fn bind_skips_an_absent_source() {
        let bootstrap = binding_bootstrap("plan", "artifact://plan.md");
        let (_sandbox, gremlin) = bootstrapped(bootstrap, &[]).await;

        assert!(!gremlin.state.is_registered("artifact://plan.md").await);
    }

    #[tokio::test]
    async fn launch_shell_commands_are_substituted() {
        let bootstrap = launch_bootstrap("echo {greeting} > greeting.txt");
        let (sandbox, _gremlin) = bootstrapped(bootstrap, &[("greeting", "hi")]).await;

        let written =
            std::fs::read_to_string(sandbox.path().join("worktree").join("greeting.txt")).unwrap();
        assert_eq!(written.trim(), "hi");
    }

    #[tokio::test]
    async fn outputs_registers_artifacts() {
        let bootstrap = Bootstrap {
            launch_cmds: strings(&["printf '123' > {pr_number}"]),
            outputs: HashMap::from([
                (
                    "pr-number".to_string(),
                    "artifact://nested/pr.txt".to_string(),
                ),
                ("report?".to_string(), "artifact://report.txt".to_string()),
            ]),
            ..Default::default()
        };
        let (_sandbox, gremlin) = bootstrapped(bootstrap, &[]).await;

        assert!(
            gremlin
                .state
                .is_registered("artifact://nested/pr.txt")
                .await
        );
        assert_artifact(&gremlin, "artifact://nested/pr.txt", "123").await;
        assert!(!gremlin.state.is_registered("artifact://report.txt").await);
    }

    #[tokio::test]
    async fn mixed_style_output_resolves_authored_name_and_both_aliases() {
        let uri = "artifact://notes.txt";
        let bootstrap = Bootstrap {
            outputs: HashMap::from([("review-notes_v2".into(), uri.into())]),
            launch_cmds: strings(&[
                "printf A > {review-notes_v2}",
                "printf B >> {review_notes_v2}",
                "printf C >> {review-notes-v2}",
            ]),
            ..Default::default()
        };
        let (_sandbox, gremlin) = bootstrapped(bootstrap, &[]).await;

        assert!(gremlin.state.is_registered(uri).await);
        assert_artifact(&gremlin, uri, "ABC").await;
    }

    #[tokio::test]
    async fn failing_cmds_are_reported() {
        let error = bootstrap_error(command_bootstrap("exit 3")).await;
        assert_exit_code(error, 3);
    }

    fn assert_exit_code(error: RunError, expected: i32) {
        assert!(
            matches!(error, RunError::BootstrapFailed { exit_code, .. } if exit_code == expected)
        );
    }

    async fn bootstrap_error(bootstrap: Bootstrap) -> RunError {
        let (_sandbox, mut gremlin) = bootstrap_fixture(bootstrap, &[]);
        run_definition_bootstrap(&mut gremlin, false)
            .await
            .unwrap_err()
    }

    fn command_bootstrap(command: &str) -> Bootstrap {
        Bootstrap {
            cmds: strings(&[command]),
            ..Default::default()
        }
    }

    fn launch_bootstrap(command: &str) -> Bootstrap {
        Bootstrap {
            launch_cmds: vec![command.into()],
            ..Default::default()
        }
    }

    async fn assert_artifact(gremlin: &Gremlin, uri: &str, expected: &str) {
        assert_eq!(artifact(gremlin, uri).await, expected);
    }

    async fn artifact(gremlin: &Gremlin, uri: &str) -> String {
        gremlin.state.content(uri, None).await.unwrap()
    }

    fn bootstrap_fixture(
        bootstrap: Bootstrap,
        inputs: &[(&str, &str)],
    ) -> (crate::test_support::Sandbox, Gremlin) {
        let inputs = inputs.iter().map(|&(k, v)| (k.into(), v.into())).collect();
        GremlinBuilder::new([])
            .bootstrap(bootstrap)
            .inputs(inputs)
            .env(std::env::vars().collect())
            .worktree()
            .build()
    }

    async fn bootstrapped(
        bootstrap: Bootstrap,
        inputs: &[(&str, &str)],
    ) -> (crate::test_support::Sandbox, Gremlin) {
        let (sandbox, mut gremlin) = bootstrap_fixture(bootstrap, inputs);
        run_definition_bootstrap(&mut gremlin, false).await.unwrap();
        (sandbox, gremlin)
    }

    fn binding_bootstrap(source: &str, uri: &str) -> Bootstrap {
        Bootstrap {
            bind: HashMap::from([(source.into(), uri.into())]),
            ..Default::default()
        }
    }

    fn bind_note() -> Bootstrap {
        binding_bootstrap("note", "artifact://note.txt")
    }

    fn default_note_bootstrap() -> Bootstrap {
        let source = InputSource::new(
            "note".into(),
            vec!["string".into()],
            true,
            Some("default value".into()),
        )
        .unwrap();
        Bootstrap {
            source: Some(InputSources::new(HashMap::from([("note".into(), source)]))),
            ..bind_note()
        }
    }

    #[tokio::test]
    async fn bind_uses_default_when_input_is_absent() {
        // No stage_input for "note" — the default should be used.
        let (_sandbox, gremlin) = bootstrapped(default_note_bootstrap(), &[]).await;

        assert!(gremlin.state.is_registered("artifact://note.txt").await);
        assert_artifact(&gremlin, "artifact://note.txt", "default value").await;
    }

    #[tokio::test]
    async fn cli_input_overrides_default_for_bind() {
        let (_sandbox, gremlin) =
            bootstrapped(default_note_bootstrap(), &[("note", "cli override")]).await;

        assert_artifact(&gremlin, "artifact://note.txt", "cli override").await;
    }

    #[tokio::test]
    async fn an_empty_bootstrap_does_nothing() {
        let (_sandbox, mut gremlin) = bootstrap_fixture(Bootstrap::default(), &[]);
        assert!(run_definition_bootstrap(&mut gremlin, false).await.is_ok());
    }
}
