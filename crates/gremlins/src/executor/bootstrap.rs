//! Worktree bootstrap: the shell commands and `gremlins:` DSL that run before
//! a definition's stages.
//!
//! Every first-start launch has to prepare its checkout — a virtualenv, a
//! dependency sync, an artifact bound from a CLI flag — before any stage can
//! use it. [`run_definition_bootstrap`] is that preparation, in the order the
//! Python executor ran it:
//!
//! 1. `bootstrap.cmds` — per-worktree setup, run in the worktree.
//! 2. `bootstrap.launch_cmds` — launch-only commands. An entry that parses as
//!    a `gremlins:` DSL call runs inline; everything else is a shell command,
//!    `{var}`-substituted and joined with `&&`.
//! 3. `bootstrap.cli_out` — artifact bindings computed at launch, registered
//!    directly into the main registry via
//!    [`crate::executor::state::StateStore::copy_into_registry`].
//!
//! The DSL exists so a launch can *bind* a source value into the registry —
//! today only `gremlins:bind_artifact(uri, source_key)` — without shelling out
//! and reaching back into the harness. Its parsers are deliberately small and
//! pure; the one handler is the only thing that touches the registry.

use std::collections::HashMap;
use std::path::Path;
use std::sync::LazyLock;

use regex::Regex;

use crate::artifacts::uri::Uri;
use crate::core::proc::{run_logged_commands, ProcError};
use crate::core::text::{truncate, truncate_tail};
use crate::executor::gremlin::Gremlin;
use crate::executor::state::BlobMode;
use crate::executor::RunError;
use crate::schemas::bootstrap::substitute_bootstrap_vars;

/// `gremlins:<name>(<args>)`, anchored at the start — the DSL marker is a
/// prefix, never an infix, so a shell line that merely mentions one is not a
/// DSL call.
static GREMLINS_CMD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^gremlins:([a-z_]+)\(([^)]*)\)").unwrap());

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

// ---------------------------------------------------------------------------
// gremlins: DSL parsing
// ---------------------------------------------------------------------------

/// Parse a `gremlins:` DSL call out of a launch command.
///
/// Returns `(name, args)` for a well-formed call and `None` for anything else —
/// a plain shell command, or a line with trailing junk after the closing
/// paren, which is a shell command that happens to look like one.
pub fn parse_gremlins_command(raw: &str) -> Option<(String, Vec<String>)> {
    let caps = GREMLINS_CMD_RE.captures(raw)?;
    let cmd_name = caps.get(1)?.as_str().to_string();
    let args_raw = caps.get(2)?.as_str();

    // The whole string must be the call: anything after `)` means this was
    // never meant as DSL.
    if !raw[caps.get(0)?.end()..].trim().is_empty() {
        return None;
    }

    Some((cmd_name, split_dsl_args(args_raw)))
}

/// Split comma-separated DSL arguments, honouring quotes.
///
/// Commas inside a quoted run are literal, the quotes themselves are stripped,
/// and each piece is trimmed. Every piece between commas is an argument,
/// including an empty one — `a,,b` is three, and a trailing comma opens a last
/// empty argument — so the arity check sees the argument list the caller
/// actually wrote. An explicitly quoted empty string is an argument too; only
/// an entirely blank `args_raw` yields no arguments at all.
pub fn split_dsl_args(args_raw: &str) -> Vec<String> {
    let mut parts: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    // Whether the piece being built was quoted or followed a comma: either way
    // an empty tail is a written argument, not absent whitespace.
    let mut piece_declared = false;

    for ch in args_raw.chars() {
        match quote {
            Some(open) if ch == open => {
                quote = None;
                piece_declared = true;
            }
            Some(_) => current.push(ch),
            None if ch == '"' || ch == '\'' => {
                quote = Some(ch);
                piece_declared = true;
            }
            None if ch == ',' => {
                parts.push(current.trim().to_string());
                current.clear();
                piece_declared = true;
            }
            None => current.push(ch),
        }
    }

    let tail = current.trim();
    if !tail.is_empty() || piece_declared {
        parts.push(tail.to_string());
    }
    parts
}

/// Validate `bind_artifact`'s arguments and unpack them as `(source_key, uri)`.
///
/// The artifact key is the URI itself; `source_key` names the bootstrap source
/// whose value gets bound. Optional sources are *not* handled here — an absent
/// or empty value is a silent no-op in the handler, not a parse error.
pub fn parse_bind_artifact_args(args: &[String]) -> Result<(String, String), String> {
    if args.len() != 2 {
        return Err(format!(
            "bind_artifact requires 2 arguments (uri, source_key), got {}",
            args.len()
        ));
    }
    let uri_str = &args[0];
    let source_key = &args[1];

    if uri_str.is_empty() {
        return Err("bind_artifact: uri must be non-empty".to_string());
    }
    if source_key.is_empty() {
        return Err("bind_artifact: source_key must be non-empty".to_string());
    }
    if !uri_str.contains("://") {
        return Err(format!(
            "bind_artifact: first argument {uri_str:?} does not look like a URI \
             (expected 'artifact://...'); use bind_artifact(uri, source_key)"
        ));
    }

    Ok((source_key.clone(), uri_str.clone()))
}

// ---------------------------------------------------------------------------
// gremlins: DSL execution
// ---------------------------------------------------------------------------

/// Dispatch a parsed DSL call to its handler.
///
/// A match, not a table: there is one command, and a table would be a
/// one-entry indirection. Adding a second means adding an arm here and a
/// handler beside it.
async fn run_dsl_command(
    cmd_name: &str,
    args: &[String],
    gremlin: &mut Gremlin,
) -> Result<(), RunError> {
    match cmd_name {
        "bind_artifact" => {
            let (source_key, uri_str) =
                parse_bind_artifact_args(args).map_err(|message| RunError::BootstrapFailed {
                    exit_code: 1,
                    stderr: message,
                })?;
            bind_artifact(&source_key, &uri_str, gremlin).await
        }
        unknown => Err(RunError::BootstrapFailed {
            exit_code: 1,
            stderr: format!("unknown gremlins: command {unknown:?}; known: bind_artifact"),
        }),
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
async fn bind_artifact(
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
    // Snapshot the bootstrap block: the DSL step borrows `gremlin` mutably for
    // its registry, so the commands cannot stay borrowed from the definition.
    let bootstrap = gremlin.definition.bootstrap().clone();
    let cwd = gremlin.cwd();
    let env = gremlin.env.clone();

    // For the initial launch (not a fork), run launch_cmds first so the
    // workspace checkout exists before per-workspace cmds run against it.
    // For a fork, launch_cmds already ran in the parent; only cmds need to
    // execute here.
    if !skip_launch && !bootstrap.launch_cmds.is_empty() {
        let msg = format!("running {} launch command(s)", bootstrap.launch_cmds.len());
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
        // DSL handlers (bind_artifact) see the same defaults as shell-command
        // substitution. CLI-provided values still take priority because
        // `values` started as a clone of `stage_inputs`.
        gremlin.stage_inputs = values.clone();

        let mut shell_cmds: Vec<String> = Vec::new();
        for command in &bootstrap.launch_cmds {
            match parse_gremlins_command(command) {
                Some((cmd_name, args)) => {
                    let msg = format!("launch DSL: {}({})", cmd_name, args.join(", "));
                    log::info!("{msg}");
                    run_dsl_command(&cmd_name, &args, gremlin).await?;
                }
                None => shell_cmds.push(substitute_bootstrap_vars(command, &cwd, &values)),
            }
        }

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

    if !skip_launch && !bootstrap.cli_out.is_empty() {
        let msg = format!("running {} cli_out binding(s)", bootstrap.cli_out.len());
        log::info!("{msg}");
        run_cli_out(gremlin, &bootstrap.cli_out).await?;
    }

    Ok(())
}

/// Bind `cli_out`'s artifacts directly into the main registry.
///
/// `cli_out` stands outside the pipeline stage model — it is a mechanical
/// binding step that registers files already written by bootstrap commands.
/// The file already lives at the path resolved by `path_for_uri`, so we commit
/// the binding directly rather than copying the file onto itself.
async fn run_cli_out(
    gremlin: &mut Gremlin,
    cli_out: &HashMap<String, String>,
) -> Result<(), RunError> {
    let failed = |error: String| RunError::BootstrapFailed {
        exit_code: 1,
        stderr: error,
    };

    for uri_str in cli_out.values() {
        let uri = Uri::parse(uri_str).map_err(|e| failed(e.to_string()))?;
        let path = gremlin
            .state
            .path_for_uri(&uri)
            .await
            .map_err(|e| failed(e.to_string()))?;
        if !Path::new(&path).exists() {
            return Err(failed(format!(
                "cli_out: artifact {uri_str:?} not found at {path}"
            )));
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

    // --- DSL parsing ---

    #[test]
    fn parses_a_well_formed_command() {
        let (name, args) =
            parse_gremlins_command(r#"gremlins:bind_artifact("artifact://plan.md", plan)"#)
                .expect("a DSL call");
        assert_eq!(name, "bind_artifact");
        assert_eq!(args, vec!["artifact://plan.md", "plan"]);
    }

    #[test]
    fn parses_a_command_with_no_arguments() {
        let (name, args) = parse_gremlins_command("gremlins:bind_artifact()").expect("a DSL call");
        assert_eq!(name, "bind_artifact");
        assert!(args.is_empty());
    }

    #[test]
    fn plain_shell_is_not_a_command() {
        assert!(parse_gremlins_command("uv sync").is_none());
        assert!(parse_gremlins_command("").is_none());
        // The marker must be a prefix.
        assert!(parse_gremlins_command("echo gremlins:bind_artifact(a, b)").is_none());
    }

    #[test]
    fn trailing_junk_disqualifies_a_command() {
        assert!(parse_gremlins_command("gremlins:bind_artifact(a, b) && echo hi").is_none());
        assert!(parse_gremlins_command("gremlins:bind_artifact(a, b)   ").is_some());
    }

    #[test]
    fn command_name_must_be_lowercase() {
        assert!(parse_gremlins_command("gremlins:Bind(1, 2)").is_none());
        assert!(parse_gremlins_command("gremlins:bind-artifact(1, 2)").is_none());
    }

    #[test]
    fn splits_arguments_on_commas_outside_quotes() {
        assert_eq!(split_dsl_args("a, b ,c"), vec!["a", "b", "c"]);
        assert_eq!(split_dsl_args(r#""a, b", c"#), vec!["a, b", "c"]);
        assert_eq!(
            split_dsl_args("'single, quoted', x"),
            vec!["single, quoted", "x"]
        );
        assert_eq!(split_dsl_args(""), Vec::<String>::new());
        assert_eq!(split_dsl_args("   "), Vec::<String>::new());
        // Empty pieces are arguments whether interior or trailing: a trailing
        // comma declares one, so arity checks can see the malformed call.
        assert_eq!(split_dsl_args("a,,b"), vec!["a", "", "b"]);
        assert_eq!(split_dsl_args("a,"), vec!["a", ""]);
        // So is an explicitly quoted empty string — quotes mean an argument
        // was written, not whitespace.
        assert_eq!(split_dsl_args(r#"a, """#), vec!["a", ""]);
        assert_eq!(split_dsl_args("a, ''"), vec!["a", ""]);
        assert_eq!(split_dsl_args(r#""""#), vec![""]);
    }

    #[test]
    fn bind_artifact_args_are_validated() {
        assert_eq!(
            parse_bind_artifact_args(&strings(&["artifact://plan.md", "plan"])).unwrap(),
            ("plan".into(), "artifact://plan.md".into())
        );
        assert_bind_error(&["artifact://plan.md"], "requires 2 arguments");
        assert_bind_error(&["", "plan"], "uri must be non-empty");
        assert_bind_error(&["artifact://plan.md", ""], "source_key must be non-empty");
        assert_bind_error(&["plan.md", "plan"], "does not look like a URI");

        // A trailing comma declares a third, empty argument: three args, so
        // the exact-arity check rejects it rather than silently reading two.
        let trailing_comma = split_dsl_args(r#""artifact://plan.md", plan,"#);
        assert_eq!(trailing_comma.len(), 3);
        assert!(parse_bind_artifact_args(&trailing_comma)
            .unwrap_err()
            .contains("requires 2 arguments"));
    }

    fn assert_bind_error(args: &[&str], message: &str) {
        let error = parse_bind_artifact_args(&strings(args)).unwrap_err();
        assert!(error.contains(message), "{args:?}: {error}");
    }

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
    async fn launch_dsl_binds_a_source_file() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("plan.md");
        std::fs::write(&source, "# plan\n").unwrap();

        let bootstrap = launch_bootstrap(r#"gremlins:bind_artifact("artifact://plan.md", plan)"#);
        let (_sandbox, gremlin) =
            bootstrapped(bootstrap, &[("plan", &source.to_string_lossy())]).await;

        assert!(gremlin.state.is_registered("artifact://plan.md").await);
        assert_artifact(&gremlin, "artifact://plan.md", "# plan\n").await;
    }

    #[tokio::test]
    async fn launch_dsl_writes_inline_text() {
        let (_sandbox, gremlin) = bootstrapped(bind_note(), &[("note", "hello")]).await;

        assert_artifact(&gremlin, "artifact://note.txt", "hello").await;
    }

    #[tokio::test]
    async fn launch_dsl_does_not_bind_relative_inline_text_from_process_cwd() {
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
    async fn launch_dsl_skips_an_absent_source() {
        let bootstrap = launch_bootstrap(r#"gremlins:bind_artifact("artifact://plan.md", plan)"#);
        let (_sandbox, gremlin) = bootstrapped(bootstrap, &[]).await;

        assert!(!gremlin.state.is_registered("artifact://plan.md").await);
    }

    #[tokio::test]
    async fn unknown_dsl_command_fails() {
        let error = bootstrap_error(launch_bootstrap("gremlins:nonsense(a, b)")).await;
        assert!(error.to_string().contains("unknown gremlins: command"));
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
    async fn cli_out_registers_artifacts() {
        let bootstrap = Bootstrap {
            cli_out: HashMap::from([("pr".to_string(), "artifact://pr.txt".to_string())]),
            ..Default::default()
        };
        let (_sandbox, mut gremlin) = bootstrap_fixture(bootstrap, &[]);

        // run_cli_out verifies the bound file exists, so stage the output first.
        let uri = Uri::parse("artifact://pr.txt").unwrap();
        let path = gremlin.state.path_for_uri(&uri).await.unwrap();
        std::fs::write(&path, "123").unwrap();

        run_definition_bootstrap(&mut gremlin, false).await.unwrap();

        assert!(gremlin.state.is_registered("artifact://pr.txt").await);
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

    fn bind_note() -> Bootstrap {
        launch_bootstrap(r#"gremlins:bind_artifact("artifact://note.txt", note)"#)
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
    async fn launch_dsl_sees_default_when_input_is_absent() {
        // No stage_input for "note" — the default should be used.
        let (_sandbox, gremlin) = bootstrapped(default_note_bootstrap(), &[]).await;

        assert!(gremlin.state.is_registered("artifact://note.txt").await);
        assert_artifact(&gremlin, "artifact://note.txt", "default value").await;
    }

    #[tokio::test]
    async fn cli_input_overrides_default_for_dsl() {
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
