use std::collections::HashMap;
use std::ffi::OsString;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Parser, Subcommand};
use gremlins::config;
// The crate-level `gremlins::config` module already binds the name `config`,
// so import the provider-credential helpers from `clients::config` under an
// alias to avoid a name collision.
use gremlins::clients::backends::copilot as copilot_backend;
use gremlins::clients::config as provider_config;
use gremlins::clients::github_auth;
use gremlins::core::discovery;
use gremlins::core::proc::run_shell_async;
use gremlins::definition::{ExecutorStage, GremlinDefinition, StaticDefinition};
use gremlins::executor::gremlin::{
    list_runs, system_env, validate_gremlin_id, DefinitionReadError, GremlinStatus, GremlinView,
    LandPreparation,
};
use gremlins::executor::socket::{self, GremlinsDaemonLock};
use gremlins::executor::supervisor;
use gremlins::schemas::bootstrap;
use serde_json::{json, Value};

mod daemon_client;
use daemon_client::{check as check_error, LaunchOptions};
// Must precede `mod daemon_logging;` (textual macro scope). The integration
// test defines a no-op twin so these unit tests run only in this binary.
#[cfg(test)]
macro_rules! daemon_logging_tests {
    ($($item:item)*) => { $($item)* };
}
mod daemon_logging;
use daemon_client::SessionRequest;
mod display;
mod foundry_login;
mod presentation;
mod spawn;
mod tui;
mod watch;

#[derive(Parser)]
#[command(name = "gremlins", about = "AI-backed gremlin definition runner", version = gremlins::VERSION)]
struct Cli {
    /// Increase log verbosity (once for info, twice for debug).
    #[arg(short = 'v', long = "verbose", action = clap::ArgAction::Count, global = true)]
    verbose: u8,

    #[command(subcommand)]
    command: Option<Cmds>,
}

fn model_help() -> String {
    let providers = gremlins::clients::provider_names()
        .collect::<Vec<_>>()
        .join(", ");
    format!("Model spec supplying `default_model` only when the definition has none. Providers: {providers}.")
}

#[derive(Subcommand)]
enum Cmds {
    /// Query or change the daemon or a gremlin's run log level.
    LogLevel {
        /// Gremlin id to inspect or update; omit for the daemon.
        #[arg(long)]
        id: Option<String>,
        /// New log level; omit to query the current level.
        level: Option<String>,
    },
    /// Start a definition in the executor; optionally wait for its first outcome.
    Launch {
        /// Gremlin definition: a bare name (resolved under .gremlins/) or a path.
        definition: String,
        /// Free-form --key value pairs passed to bootstrap sources.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
        /// Wait for this run's first outcome. Prints and flushes its ID immediately.
        /// Exit: 0 success, 1 failure, 2 invalid invocation, 3 bail, 4 stop,
        /// 5 launch failed or unconfirmed outcome. Ctrl-C exits 130 without stopping the run.
        /// May appear before the definition or after its arguments; diagnostics use stderr.
        #[arg(long)]
        wait: bool,
        /// Run with temp-backed storage — no footprint on disk after completion.
        #[arg(long)]
        ephemeral: bool,
        /// Run log threshold (default: info).
        #[arg(long, value_parser = ["off", "error", "warn", "info", "debug"])]
        log_level: Option<String>,
        #[arg(long, help = model_help())]
        model: Option<String>,
    },
    /// Validate a definition — parse, resolve, and check bootstrap inputs
    /// without launching a gremlin.
    Validate {
        /// Gremlin definition: a bare name (resolved under .gremlins/) or a path.
        definition: String,
        /// Free-form --key value pairs passed to bootstrap sources.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
        #[arg(long, help = model_help())]
        model: Option<String>,
    },
    /// List gremlins from the state root as a plain-column table.
    #[command(
        after_help = "Listing metrics (run totals):\n  ◷  Duration: whole-run wall time, including pauses\n  ↑  Uncached input: total prompt tokens minus cached input tokens\n  ↓  Tokens down: completion tokens\n  ∴  Reasoning: reasoning tokens\n  %  Cached input: cached input tokens / prompt tokens, rounded to a whole percent\n  Σ↑ Total tokens up: all prompt input, including cached tokens\n  ↻  Turns: total turns"
    )]
    Ls {
        /// Only list gremlins whose `project_root` is the current directory.
        #[arg(long)]
        here: bool,
    },
    /// Print the full runtime state of one gremlin as pretty-printed JSON.
    Info {
        /// Gremlin id to inspect.
        id: String,
    },
    /// Stop a running gremlin.
    Stop {
        /// Gremlin id to stop.
        id: String,
    },
    /// Resume a stopped or bailed gremlin from its last recorded stage.
    ///
    /// After an explicit resume --model replacement, omitting --model reuses that
    /// frozen model selection. Otherwise launch-time resolution is unchanged.
    /// History is immutable; ordinary resume keeps artifacts, while --stage forks
    /// and preserves the parent.
    Resume {
        /// Gremlin id to resume.
        id: String,
        /// Fork from this top-level stage and rerun onward, preserving the parent.
        #[arg(long)]
        stage: Option<String>,
        /// Replace all model-selection pins for remaining or rerun work.
        ///
        /// Accepts model://provider/model, provider/model, or profile/<name>.
        /// Replaces definition, stage, composite, and task-model selections.
        /// Profiles select exact stage, then longest prefix, then profile default.
        /// Installs new task mappings; unmapped tasks use the effective stage model.
        /// Completed history is unchanged.
        #[arg(long)]
        model: Option<String>,
    },
    /// Re-snapshot a gremlin's definition from its .gremlin.md or expanded .json file.
    Snapshot {
        /// Gremlin id whose definition snapshot to refresh.
        id: String,
    },
    /// Read or write a gremlin's artifacts.
    Artifact {
        /// Gremlin id to inspect or mutate.
        id: String,
        /// Artifact URI (e.g. artifact://drag/target.txt).
        artifact: Option<String>,
        /// Write content into the artifact registry.
        #[arg(long)]
        put: Option<String>,
        /// List all registered artifact keys.
        #[arg(long)]
        list: bool,
        /// Extract a JSON path from artifact content when reading.
        #[arg(long)]
        json_path: Option<String>,
        /// Check that every listed artifact exists (batch mode).
        ///
        /// Exit 0 silently when all exist; exit 1 with each missing URI on
        /// stderr (request order) otherwise; exit 2 or more on invalid
        /// arguments, an invalid run or scope, or transport/store errors.
        /// Inside a producer command, GREMLINS_ARTIFACT_CHECK_SCOPE selects
        /// that invocation's declared, not-yet-registered outputs.
        #[arg(
            long,
            num_args = 1..,
            value_name = "ARTIFACT_URI",
            conflicts_with_all = ["artifact", "put", "list", "json_path"]
        )]
        exists: Vec<String>,
    },
    /// Print a run's log; in a terminal, follow until the run ends.
    Log {
        /// Gremlin id whose log to follow.
        id: String,
        /// Print structured log records as JSON lines.
        #[arg(long)]
        json: bool,
        /// Filter by a CorrId prefix inside the given run. r/s/k match dot-boundary
        /// descendants; other segments match exactly; unset fields are wildcards.
        /// Example: gremlins log RUN --corr 'r:RUN:s:inspect'.
        #[arg(long)]
        corr: Option<String>,
    },
    /// Send input only to known run and stage invocation IDs.
    ///
    /// Controls: /pause, /step, /continue (resume), /quit [reason] (bail).
    /// /exit and EOF close locally after final receipts; observe via the bus-backed UI.
    Debug {
        /// Known run ID.
        #[arg(value_name = "RUN_ID")]
        id: String,
        /// Exact known stage invocation ID.
        #[arg(value_name = "STAGE_RUN_ID")]
        stage_run_id: String,
    },
    /// Observe native run events as JSONL without input or a TUI.
    #[command(
        after_long_help = "Workflow: gremlins info SOURCE_RUN_ID\nInspect active_invocations for stage_run_id, stage, and stage_type.\nChoose an entry with stage_type: \"agent\"; exec invocations are read-only.\nUse the inspected run ID unchanged as SOURCE_RUN_ID in both exact input and watch:\nFirst attach exact watch in a separate terminal/process:\ngremlins watch SOURCE_RUN_ID --stage-run-id STAGE_RUN_ID\nWait for its watched acknowledgment before sending input.\nThen send once: printf '%s\\n' 'message' | gremlins debug SOURCE_RUN_ID STAGE_RUN_ID\nWatch does not determine input support, including for unknown-type invocations.\nEven an apparently active agent may reject exact input. Report any exact-target\nrejection; never retarget automatically.\nInfo lists only that run's own invocations, not child-run invocations.\nWatch is live-only and does not replay earlier output.\nIt shows nothing that happened before it attached; use gremlins log SOURCE_RUN_ID for history.\nNotices include lagged, reconnecting, and reconnected.\nLive mode follows until server EOF; --stage spans invocations until run end.\nStage paths use dots: --stage inspect includes inspect.plan but not inspector."
    )]
    Watch {
        /// Known source run ID.
        #[arg(value_name = "RUN_ID")]
        id: String,
        /// Filter by dot-separated stage path and its subtree (across invocations).
        #[arg(long, value_name = "NAME")]
        stage: Option<String>,
        /// Filter by exact stage invocation ID.
        #[arg(long, value_name = "ID")]
        stage_run_id: Option<String>,
    },
    /// Remove a gremlin's filesystem assets.
    Clean {
        /// Gremlin id to clean.
        id: String,
        /// Preserve the state directory (with a `closed` marker).
        #[arg(long)]
        keep: bool,
    },
    /// Remove a gremlin and all its filesystem assets.
    Rm {
        /// Gremlin id to remove.
        #[arg(required_unless_present = "all")]
        id: Option<String>,
        /// Remove every gremlin in a terminal state (done/stopped/orphaned).
        #[arg(long, conflicts_with = "id")]
        all: bool,
        /// Fully delete the state directory (default: preserve state with a closed marker).
        #[arg(long)]
        purge: bool,
    },
    /// Run the definition's land block in the current working directory.
    Land {
        /// Gremlin id whose land block to run.
        id: String,
    },
    /// Bundle a Markdown or expanded JSON definition into self-contained JSON.
    Bundle {
        /// Gremlin definition: a bare name (resolved under .gremlins/) or a path.
        definition: String,
    },
    /// List the models a backend offers to your account, one model URI per line.
    ///
    /// Examples: gremlins list-models chatgpt; gremlins list-models copilot
    ListModels {
        /// Backend name (`chatgpt` or `copilot` supports listing).
        backend: String,
    },
    /// Manage provider authentication credentials.
    Auth {
        #[command(subcommand)]
        command: AuthCmds,
    },
    #[command(hide = true, name = "serve")]
    Serve {
        /// Lock file descriptor (internal, inherited from parent).
        #[arg(hide = true)]
        lock_fd: i32,
    },
    /// Print CLI and daemon build versions.
    Version,
    /// `gremlins <id>` — print detailed status for one gremlin.
    #[command(external_subcommand)]
    External(Vec<OsString>),
}

#[derive(Subcommand)]
enum AuthCmds {
    /// Configure and check Microsoft Foundry Entra ID authentication.
    Foundry {
        #[command(subcommand)]
        command: FoundryAuthCmds,
    },
    /// Copilot OAuth device-flow authentication.
    Copilot {
        #[command(subcommand)]
        command: CopilotAuthCmds,
    },
    /// ChatGPT OAuth sign-in.
    #[command(name = "chatgpt")]
    ChatGpt {
        #[command(subcommand)]
        command: ChatGptAuthCmds,
    },
}

#[derive(Subcommand)]
enum FoundryAuthCmds {
    /// Interactively configure a Foundry connection using discovery or manual entry.
    Login,
    /// Show local configuration and variable presence without contacting Azure.
    Status,
    /// Test access with one small billable request per deployment.
    Test {
        /// Configured deployment name; test all configured deployments when omitted.
        deployment: Option<String>,
        /// Confirm the billable requests without prompting.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Subcommand)]
enum ChatGptAuthCmds {
    /// Show local credential state (no provider check).
    Status,
    /// Remove the stored OAuth sign-in (static credentials are untouched).
    Logout,
    /// Sign in with a browser, or a device code when forced or headless.
    Login {
        /// Use the device-code flow instead of the browser.
        #[arg(long)]
        device_code: bool,
    },
}

#[derive(Subcommand)]
enum CopilotAuthCmds {
    /// Log in via GitHub OAuth device flow.
    Login {
        /// GitHub App client ID (defaults to the first-party Copilot OAuth app).
        #[arg(long)]
        client_id: Option<String>,
    },
    /// Check whether a Copilot OAuth credential is valid.
    Status,
    /// Remove Copilot OAuth credentials from providers.yaml.
    Logout,
}

fn main() {
    // Consume the capability before creating worker threads. A CLI that has to
    // start a daemon must not leak the token into that daemon or its children.
    let scope = std::env::var_os(ARTIFACT_CHECK_SCOPE_ENV);
    if scope.is_some() {
        std::env::remove_var(ARTIFACT_CHECK_SCOPE_ENV);
    }
    start_cli(Cli::parse(), scope);
}

#[tokio::main]
async fn start_cli(cli: Cli, scope: Option<std::ffi::OsString>) {
    run_cli(cli, scope).await;
}

#[cfg(test)]
mod copilot_cli_tests;
#[cfg(test)]
mod log_level_cli_tests;

async fn run_cli(cli: Cli, scope: Option<std::ffi::OsString>) {
    if matches!(&cli.command, Some(Cmds::Serve { .. })) {
        daemon_logging::install();
    } else {
        let default_level = match cli.verbose {
            0 => "warn",
            1 => "info",
            _ => "debug",
        };
        env_logger::Builder::from_env(
            env_logger::Env::new().filter_or("GREMLINS_LOG_LEVEL", default_level),
        )
        .format_timestamp_millis()
        .write_style(env_logger::WriteStyle::Never)
        .init();
    }

    let result = match cli.command {
        Some(Cmds::Launch {
            definition,
            args,
            ephemeral,
            model,
            log_level,
            wait,
        }) => {
            let mut args = args;
            let trailing_wait = args.iter().any(|arg| arg == "--wait");
            args.retain(|arg| arg != "--wait");
            if wait || trailing_wait {
                std::process::exit(
                    launch_wait(&definition, args, ephemeral, model, log_level).await,
                );
            }
            launch(&definition, args, ephemeral, model, log_level).await
        }
        Some(Cmds::Validate {
            definition,
            args,
            model,
        }) => validate(&definition, args, model).await,
        Some(Cmds::Ls { here }) => ls(here).await,
        Some(Cmds::Info { id }) => info(&id).await,
        Some(Cmds::Stop { id }) => stop(&id).await,
        Some(Cmds::Resume { id, stage, model }) => {
            resume(&id, stage.as_deref(), model.as_deref()).await
        }
        Some(Cmds::Snapshot { id }) => snapshot(&id).await,
        Some(Cmds::Artifact { id, exists, .. }) if !exists.is_empty() => {
            exists_cmd(&id, &exists, scope).await
        }
        Some(Cmds::Artifact {
            id,
            artifact,
            put,
            list,
            json_path,
            ..
        }) => {
            artifact_cmd(
                &id,
                artifact.as_deref(),
                put.as_deref(),
                list,
                json_path.as_deref(),
            )
            .await
        }
        Some(Cmds::Log { id, json, corr }) => log_gremlin(&id, json, corr.as_deref()).await,
        Some(Cmds::Debug { id, stage_run_id }) => debug_gremlin(&id, &stage_run_id).await,
        Some(Cmds::Watch {
            id,
            stage,
            stage_run_id,
        }) => watch::run(&id, stage.as_deref(), stage_run_id.as_deref()).await,
        Some(Cmds::Clean { id, keep }) => clean(&id, keep).await,
        Some(Cmds::Rm { id, all, purge }) => {
            if all {
                rm_all(purge).await
            } else if let Some(ref id) = id {
                rm_one(id, purge).await
            } else {
                Err("gremlins rm requires an <id> or --all".to_string())
            }
        }
        Some(Cmds::Land { id }) => land(&id).await,
        Some(Cmds::Bundle { definition }) => bundle(&definition).await,
        Some(Cmds::Serve { lock_fd }) => serve_daemon(lock_fd).await,
        Some(Cmds::Version) => version_cmd().await,
        Some(Cmds::LogLevel { id, level }) => log_level_cmd(id, level).await,
        Some(Cmds::ListModels { backend }) => list_models_cmd(&backend).await,
        Some(Cmds::Auth { command }) => match command {
            AuthCmds::Foundry { command } => auth_foundry(command).await,
            AuthCmds::ChatGpt {
                command: ChatGptAuthCmds::Login { device_code },
            } => auth_chatgpt_login(device_code).await,
            AuthCmds::ChatGpt {
                command: ChatGptAuthCmds::Status,
            } => auth_chatgpt_status(),
            AuthCmds::ChatGpt {
                command: ChatGptAuthCmds::Logout,
            } => auth_chatgpt_logout().await,
            AuthCmds::Copilot { command } => match command {
                CopilotAuthCmds::Login { client_id } => {
                    auth_copilot_login(copilot_login_client_id(client_id.as_deref())).await
                }
                CopilotAuthCmds::Status => auth_copilot_status().await,
                CopilotAuthCmds::Logout => auth_copilot_logout(),
            },
        },
        Some(Cmds::External(args)) => status_external(&args).await,
        None => match tui::run().await {
            Ok(()) => Ok(()),
            Err(tui::RunError::Reported) => std::process::exit(1),
            Err(tui::RunError::Unreported(e)) => Err(e),
        },
    };
    if let Err(e) = result {
        eprintln!("gremlins: {e}");
        std::process::exit(1);
    }
}

// ---------------------------------------------------------------------------
// Socket helpers
// ---------------------------------------------------------------------------

async fn log_level_cmd(id: Option<String>, level: Option<String>) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;
    let is_set = level.is_some();
    let response = executor_request(SessionRequest::LogLevel {
        id: id.clone(),
        level,
    })
    .await?;
    println!("{}", log_level_output(id.as_deref(), &response, is_set)?);
    Ok(())
}

fn log_level_output(
    id: Option<&str>,
    response: &serde_json::Value,
    is_set: bool,
) -> Result<String, String> {
    check_error(response)?;
    let id = id.unwrap_or("daemon");
    let level = response["level"]
        .as_str()
        .ok_or_else(|| format!("missing {id} log level in response"))?;
    if is_set {
        let previous = response["previous"]
            .as_str()
            .ok_or_else(|| format!("missing previous {id} log level in response"))?;
        Ok(format!("{id} log level: {previous} -> {level}"))
    } else {
        Ok(format!("{id} log level: {level}"))
    }
}

/// Send a request after checking the CLI/daemon version match.
/// Returns the daemon response; callers must check it for errors.
async fn executor_request(request: SessionRequest) -> Result<serde_json::Value, String> {
    let session = spawn::ensure_executor().await?;
    let result = session.execute(request).await;
    session.close().await;
    result
}

/// Print CLI and daemon build versions.
async fn version_cmd() -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    println!("gremlins CLI {}", gremlins::VERSION);

    match spawn::connect().await {
        Ok(session) => {
            let response = session.execute(SessionRequest::Version).await;
            session.close().await;
            match response {
                Ok(resp) => {
                    if resp.get("type").and_then(|v| v.as_str()) == Some("error") {
                        let msg = resp.get("message").and_then(|v| v.as_str()).unwrap_or("");
                        if msg.contains("unknown op") {
                            println!(
                                "gremlins daemon too old to report its version (CLI is {})",
                                gremlins::VERSION,
                            );
                        } else {
                            println!("gremlins daemon error: {msg}");
                        }
                    } else {
                        let daemon_version = resp
                            .get("version")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown");
                        if daemon_version == "unknown" {
                            println!("gremlins daemon version unknown");
                        } else {
                            println!("gremlins daemon {}", daemon_version);
                        }
                    }
                }
                Err(_) => println!("no daemon running"),
            }
        }
        Err(_) => println!("no daemon running"),
    }

    Ok(())
}

/// Run the executor daemon.
///
/// Called via `gremlins serve <lock_fd>` (a hidden subcommand, spawned as a
/// detached child by the first CLI that claims the executor lock).
/// Reconstructs the lock file from the inherited fd, binds the socket, and
/// runs the supervisor accept loop until the last gremlin drains.
async fn serve_daemon(lock_fd: i32) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    let state_root = config::state_root();

    // Validate the inherited fd and reconstruct the lock. When this
    // process exits the lock file descriptor closes and the kernel
    // releases the lock.
    let _lock = GremlinsDaemonLock::from_inherited_fd(lock_fd, &state_root)?;

    let _log_writer = daemon_logging::start(&state_root).map_err(|e| e.to_string())?;
    let listener = socket::bind_socket(&state_root)?;

    // Signal the parent CLI that we are ready. This must be the first
    // and only output on stdout — the parent reads this line as a
    // deterministic readiness signal.
    println!("ready");
    daemon_logging::redirect_stderr(&state_root);

    log::info!(target: "gremlins_cli",
        "executor: listening on {}",
        socket::socket_path(&state_root).display()
    );

    supervisor::run_supervisor(listener, state_root).await;
    // Drain the log worker before releasing the daemon lock so no other
    // CLI can observe partial logs or start a new daemon mid-write.
    drop(_log_writer);
    drop(_lock);
    Ok(())
}

// ---------------------------------------------------------------------------
// ls & status
// ---------------------------------------------------------------------------

use presentation::LIST_COLUMNS;

async fn ls(here: bool) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    let cwd = std::env::current_dir()
        .map(|path| path.canonicalize().unwrap_or(path))
        .unwrap_or_else(|_| PathBuf::from("."));

    let now = chrono::Utc::now();
    let mut rows: Vec<Vec<String>> = Vec::new();

    for listing in list_runs() {
        let project = listing.view.project_root.to_string_lossy();
        let project = project.as_ref();
        if here {
            if project.is_empty() {
                continue;
            }
            let Ok(project_path) = PathBuf::from(project).canonicalize() else {
                continue;
            };
            if project_path != cwd {
                continue;
            }
        }

        rows.push(ls_row(listing, now));
    }

    rows.sort_by(|a, b| a[3].cmp(&b[3]));
    print_table(&LIST_COLUMNS, &mut rows);
    Ok(())
}

fn ls_row(
    listing: gremlins::executor::gremlin::RunListing,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<String> {
    let mut view = listing.view;
    view.stage = listing.root_stage;
    let project = view.project_root.to_string_lossy();
    let project_display = Path::new(project.as_ref())
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(project.as_ref());
    let usage = presentation::Usage::from_json(view.token_usage.as_ref());
    presentation::listing_row(
        &view,
        project_display.to_owned(),
        listing.launch_cmd,
        &usage,
        now,
    )
}

/// The fallback arm for `gremlins <id>`: an unknown subcommand is exactly the
/// single-id status command, provided it was given exactly one token.
async fn status_external(args: &[OsString]) -> Result<(), String> {
    // Check if the first arg looks like a mistyped subcommand — do this
    // before the arity check so single-token typos (e.g. `gremlins lnch`)
    // get a suggestion instead of being treated as a gremlin ID.
    if let Some(first) = args.first() {
        let first = first.to_string_lossy();
        if let Some(closest) = closest_subcommand(&first) {
            return Err(format!(
                "unknown subcommand \"{first}\" — did you mean \"{closest}\"?"
            ));
        }
    }
    if args.len() != 1 {
        return Err("expected exactly one gremlin id".to_string());
    }
    let id = args[0].to_string_lossy();
    status(&id).await
}

/// Known subcommand names (including hidden `serve`).
const KNOWN_SUBCOMMANDS: &[&str] = &[
    "launch",
    "ls",
    "info",
    "stop",
    "resume",
    "log",
    "debug",
    "clean",
    "rm",
    "land",
    "auth",
    "serve",
    "log-level",
];

/// If `arg` looks like a mistyped subcommand, return the closest match by
/// Levenshtein distance (threshold ≤ 3). Returns `None` when the arg contains
/// a `/` (looks like a path), is longer than 16 chars, matches a known
/// subcommand exactly, or has no close match.
fn closest_subcommand(arg: &str) -> Option<String> {
    if arg.contains('/') {
        return None;
    }
    if arg.len() > 16 {
        return None;
    }
    if KNOWN_SUBCOMMANDS.contains(&arg) {
        return None;
    }
    let (closest, dist) = KNOWN_SUBCOMMANDS
        .iter()
        .map(|&cmd| (cmd, levenshtein(arg, cmd)))
        .min_by_key(|&(_, d)| d)
        .unwrap();
    if dist <= 3 {
        Some(closest.to_string())
    } else {
        None
    }
}

/// Compute the Levenshtein (edit) distance between two strings.
fn levenshtein(a: &str, b: &str) -> usize {
    let a_chars: Vec<char> = a.chars().collect();
    let b_chars: Vec<char> = b.chars().collect();
    let n = a_chars.len();
    let m = b_chars.len();

    let mut prev: Vec<usize> = (0..=m).collect();
    let mut curr: Vec<usize> = vec![0; m + 1];

    for i in 1..=n {
        curr[0] = i;
        for j in 1..=m {
            let cost = if a_chars[i - 1] == b_chars[j - 1] {
                0
            } else {
                1
            };
            curr[j] = (prev[j] + 1).min(curr[j - 1] + 1).min(prev[j - 1] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }

    prev[m]
}

/// Print the detailed status block for one gremlin.
async fn status(id: &str) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;

    let gremlin = GremlinView::from(id)
        .map_err(|_| format!("unknown gremlin {id:?} — use `gremlins ls` to list gremlins"))?;
    let view = gremlin.status_view();

    println!("id:            {}", view.id);
    println!("status:        {}", view.status);
    println!("stage:         {}", view.stage);
    println!("definition:    {}", view.definition);
    println!("project_root:  {}", view.project_root.display());
    println!("workdir:       {}", view.workdir.display());
    println!("state_dir:     {}", view.state_dir.display());
    println!("artifact_dir:  {}", view.artifact_dir().display());
    println!("started_at:    {}", view.started_at);
    println!("ended_at:      {}", view.ended_at_display());
    println!("exit_code:     {}", view.exit_code_display());
    println!("pid:           {}", view.pid_display());
    println!("model:        {}", view.model);
    println!("attempt:       {}", view.attempt);
    println!("kind:          {}", view.kind);
    Ok(())
}

// ---------------------------------------------------------------------------
// info
// ---------------------------------------------------------------------------

async fn info(id: &str) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;

    let gremlin = GremlinView::from(id)
        .map_err(|_| format!("unknown gremlin {id:?} — use `gremlins show` to list gremlins"))?;
    let response = info_response(gremlin);

    println!(
        "{}",
        serde_json::to_string_pretty(&response).map_err(|e| format!("failed to serialize: {e}"))?
    );
    Ok(())
}

fn info_response(view: GremlinView) -> serde_json::Map<String, Value> {
    let active_invocations = view.active_invocations();
    let mut response = view.status_view().info_json();
    response.insert(
        "active_invocations".into(),
        Value::Array(
            active_invocations
                .into_iter()
                .map(|invocation| {
                    json!({
                        "stage_run_id": invocation.stage_run_id,
                        "stage": invocation.stage,
                        "stage_type": invocation.stage_type,
                    })
                })
                .collect(),
        ),
    );
    response
}

// ---------------------------------------------------------------------------
// stop
// ---------------------------------------------------------------------------

async fn stop(id: &str) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;

    let response = executor_request(SessionRequest::Stop { id: id.to_owned() }).await?;
    check_error(&response)?;

    let status = response
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let message = response
        .get("message")
        .and_then(|v| v.as_str())
        .unwrap_or("");

    if !message.is_empty() {
        println!("gremlin {id}: {message}");
    } else {
        println!("gremlin {id} {status}");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// resume
// ---------------------------------------------------------------------------

fn resume_request(id: &str, stage: Option<&str>, model: Option<&str>) -> SessionRequest {
    SessionRequest::ResumeWithOptions {
        id: id.to_owned(),
        stage: stage.map(str::to_owned),
        model: model.map(str::to_owned),
    }
}

async fn resume(id: &str, stage: Option<&str>, model: Option<&str>) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;

    let response = executor_request(resume_request(id, stage, model)).await?;
    check_error(&response)?;

    println!("{id}");
    Ok(())
}

// ---------------------------------------------------------------------------
// snapshot
// ---------------------------------------------------------------------------

/// Re-snapshot a gremlin's definition from its `.gremlin.md` or expanded `.json` file.
///
/// Useful after editing a pipeline definition: `resume` loads the hermetic
/// `definition.json` snapshot, so a stale snapshot would replay the old
/// (buggy) definition. This op re-serializes the current source file back
/// into the state directory before resume.
async fn snapshot(id: &str) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;

    let response = executor_request(SessionRequest::Snapshot { id: id.to_owned() }).await?;
    check_error(&response)?;

    let path = response
        .get("definition_path")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let bytes = response.get("bytes").and_then(|v| v.as_u64()).unwrap_or(0);
    println!("gremlin {id}: snapshot refreshed from {path} ({bytes} bytes)");
    Ok(())
}

// ---------------------------------------------------------------------------
// artifact (read/write)
// ---------------------------------------------------------------------------

/// Environment variable carrying a pending-output scope token to `--exists`.
const ARTIFACT_CHECK_SCOPE_ENV: &str = "GREMLINS_ARTIFACT_CHECK_SCOPE";

/// Exit status for operational failures of `artifact --exists`.
const EXISTS_ERROR_EXIT: i32 = 2;

/// `artifact --exists`: exit 0 when all present, 1 when some are missing,
/// 2 on any operational failure.
async fn exists_cmd(
    id: &str,
    uris: &[String],
    scope: Option<std::ffi::OsString>,
) -> Result<(), String> {
    match query_missing(id, uris, scope).await {
        Ok(missing) if missing.is_empty() => Ok(()),
        Ok(missing) => {
            for uri in &missing {
                eprintln!("{uri}");
            }
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("gremlins: {e}");
            std::process::exit(EXISTS_ERROR_EXIT);
        }
    }
}

async fn query_missing(
    id: &str,
    uris: &[String],
    scope: Option<std::ffi::OsString>,
) -> Result<Vec<String>, String> {
    config::init_global().map_err(|e| e.to_string())?;
    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;
    let scope = parse_artifact_check_scope(scope)?;
    let response = executor_request(SessionRequest::ArtifactExists {
        id: id.to_owned(),
        uris: uris.to_vec(),
        scope,
    })
    .await?;
    check_error(&response)?;
    if response.get("type").and_then(Value::as_str) != Some("ok")
        || response.get("id").and_then(Value::as_str) != Some(id)
    {
        return Err("daemon reply has wrong type or run id (protocol mismatch?)".into());
    }
    parse_missing(&response, uris)
}

fn parse_artifact_check_scope(scope: Option<OsString>) -> Result<Option<String>, String> {
    scope
        .map(|scope| {
            scope
                .into_string()
                .map_err(|_| format!("{ARTIFACT_CHECK_SCOPE_ENV} is not valid UTF-8"))
        })
        .transpose()
}

/// Validate an `--exists` reply: `missing` must be a strictly ordered
/// subsequence of the deduplicated request.
fn parse_missing(response: &Value, uris: &[String]) -> Result<Vec<String>, String> {
    let missing: Vec<String> = response
        .get("missing")
        .and_then(|v| v.as_array())
        .ok_or_else(|| "daemon response missing 'missing' field (protocol mismatch?)".to_string())?
        .iter()
        .map(|v| {
            v.as_str()
                .map(String::from)
                .ok_or_else(|| "daemon returned a non-string missing entry".to_string())
        })
        .collect::<Result<_, _>>()?;
    // Replies must be a strictly ordered subsequence of the deduplicated request.
    let mut remaining = uris
        .iter()
        .enumerate()
        .filter(|(i, u)| !uris[..*i].contains(u))
        .map(|(_, u)| u);
    if !missing.iter().all(|m| remaining.any(|u| u == m)) {
        return Err(
            "daemon reported unrequested, duplicate or reordered missing URIs (protocol mismatch?)"
                .into(),
        );
    }
    Ok(missing)
}

/// Read or write a gremlin's artifacts through the daemon.
async fn artifact_cmd(
    id: &str,
    artifact_uri: Option<&str>,
    put: Option<&str>,
    list: bool,
    json_path: Option<&str>,
) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;

    if list {
        // Reject conflicting flags early so user intent is not silently ignored.
        if put.is_some() {
            return Err("--list and --put are mutually exclusive".to_string());
        }
        if artifact_uri.is_some() {
            return Err("--list takes no <artifact> URI".to_string());
        }
        let response = executor_request(SessionRequest::Artifact {
            id: id.to_owned(),
            uri: None,
            json_path: None,
        })
        .await?;
        check_error(&response)?;
        let keys = response
            .get("keys")
            .and_then(|v| v.as_array())
            .map(|a| a.iter().filter_map(|v| v.as_str()).collect::<Vec<_>>())
            .ok_or_else(|| {
                "daemon response missing 'keys' field (protocol mismatch?)".to_string()
            })?;
        for key in &keys {
            println!("{key}");
        }
        return Ok(());
    }

    let Some(uri) = artifact_uri else {
        return Err(
            "<artifact> URI is required (use --list to enumerate registered keys)".to_string(),
        );
    };

    // Reject conflicting read/write flags.
    if put.is_some() && json_path.is_some() {
        return Err("--put and --json-path are mutually exclusive".to_string());
    }

    let request = if let Some(content) = put {
        SessionRequest::ArtifactPut {
            id: id.to_owned(),
            uri: uri.to_owned(),
            content: content.to_owned(),
        }
    } else {
        SessionRequest::Artifact {
            id: id.to_owned(),
            uri: Some(uri.to_owned()),
            json_path: json_path.map(str::to_owned),
        }
    };

    let response = executor_request(request).await?;
    check_error(&response)?;

    if put.is_some() {
        let path = response
            .get("path")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                "daemon response missing 'path' field (protocol mismatch?)".to_string()
            })?;
        println!("gremlin {id}: wrote {uri} -> {path}");
    } else {
        let content = response
            .get("content")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                "daemon response missing 'content' field (protocol mismatch?)".to_string()
            })?;
        println!("{content}");
    }
    Ok(())
}

/// Read the run log directly; terminal output follows until the run ends.
async fn log_gremlin(id: &str, json: bool, corr: Option<&str>) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;

    let follow = std::io::stdout().is_terminal();

    let format = if json {
        daemon_client::Format::Json
    } else {
        daemon_client::Format::Text
    };
    let (mut follower, initial) = daemon_client::LogFollow::start(id, None, format, corr)?;
    for line in initial {
        println!("{line}");
    }
    if !follow {
        return Ok(());
    }
    loop {
        let tick = follower.tick();
        for line in tick.lines {
            println!("{line}");
        }
        match tick.end {
            Some(daemon_client::End::Finished(code)) => std::process::exit(code.unwrap_or(1)),
            Some(daemon_client::End::Error(error)) => return Err(error),
            None => {}
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// Input-only session bound to one exact stage invocation.
async fn debug_gremlin(id: &str, stage_run_id: &str) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;
    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;

    let stream = spawn::connect().await?;
    let input = std::sync::Arc::new(stream);
    let execution = daemon_client::Execution {
        run_id: id.to_owned(),
        stage_run_id: stage_run_id.to_owned(),
        nonce: 0,
    };

    let result = async {
        const MAX_LINE_BYTES: usize = 64 * 1024;
        const MAX_OUTSTANDING: usize = 128;
        // Backpressure the pipe without blocking controls behind delivery receipts.
        let (stdin_tx, mut stdin_rx) = tokio::sync::mpsc::channel::<Result<String, String>>(16);
        std::thread::spawn(move || {
            let stdin = std::io::stdin();
            let mut stdin = stdin.lock();
            loop {
                let mut line = String::new();
                if stdin_tx.is_closed() {
                    break;
                }
                let mut limited = std::io::Read::take(&mut stdin, (MAX_LINE_BYTES + 1) as u64);
                match std::io::BufRead::read_line(&mut limited, &mut line) {
                    Ok(0) => break,
                    Ok(_) => {
                        if line.len() > MAX_LINE_BYTES {
                            let _ = stdin_tx.blocking_send(Err(format!(
                                "stdin line exceeds {MAX_LINE_BYTES} bytes"
                            )));
                            break;
                        }
                        let command = line.trim();
                        let closes =
                            matches!(command, "/exit" | "/quit") || command.starts_with("/quit ");
                        if stdin_tx.blocking_send(Ok(line)).is_err() || closes {
                            break;
                        }
                    }
                    Err(error) => {
                        let _ = stdin_tx.blocking_send(Err(format!("read stdin: {error}")));
                        break;
                    }
                }
            }
        });

        let mut counter = 0u64;
        let mut closing = false;
        let mut receipts = tokio::task::JoinSet::<Result<(), String>>::new();
        loop {
            if closing {
                stdin_rx.close();
                if receipts.is_empty() {
                    return Ok(());
                }
            }
            let line = tokio::select! {
                biased;
                // Final receipts own the delivery outcome. Once closing, a later
                // end/disconnect must not override confirmations already received.
                receipt = receipts.join_next(), if !receipts.is_empty() => {
                    receipt.unwrap().map_err(|error| format!("receipt task failed: {error}"))??;
                    continue;
                },
                line = stdin_rx.recv(), if !closing => match line {
                    Some(line) => line?,
                    None => {
                        closing = true;
                        continue;
                    }
                },
            };
            let text = line.strip_suffix('\n').unwrap_or(&line);
            let text = text.strip_suffix('\r').unwrap_or(text);
            let command = text.trim();
            if command.is_empty() {
                continue;
            }
            if command == "/exit" {
                closing = true;
                continue;
            }
            if command == "/help" {
                eprintln!("available commands:");
                eprintln!("  /pause          — pause the stage");
                eprintln!("  /step           — run one turn, then re-pause");
                eprintln!("  /continue       — resume without closing input");
                eprintln!(
                    "  /quit [reason]  — bail the stage (default: operator stopped), then close"
                );
                eprintln!("  /exit           — close locally (EOF does the same)");
                eprintln!("  /help           — show this help");
                eprintln!("  <anything else> — send a message");
                eprintln!("Delivery waits for final receipts; observe via the bus-backed UI.");
                continue;
            }

            let mut request = match command {
                "/pause" => serde_json::json!({"cmd": "pause"}),
                "/step" => serde_json::json!({"cmd": "step"}),
                "/continue" => serde_json::json!({"cmd": "resume"}),
                "/quit" => serde_json::json!({"cmd": "bail", "reason": "operator stopped"}),
                _ => {
                    if let Some(reason) = command.strip_prefix("/quit ") {
                        serde_json::json!({"cmd": "bail", "reason": reason.trim()})
                    } else {
                        serde_json::json!({"cmd": "message", "text": text})
                    }
                }
            };
            if receipts.len() >= MAX_OUTSTANDING {
                return Err(format!(
                "outstanding input limit ({MAX_OUTSTANDING}) exceeded; delivery may be unconfirmed"
            ));
            }
            let bail = request["cmd"] == "bail";
            counter += 1;
            let req_id = format!("input-{counter}");
            request["req_id"] = serde_json::json!(req_id);
            // Enqueue in stdin order; final delivery receipts remain concurrent.
            let receipt = input.enqueue_input(execution.clone(), request).await?;
            receipts.spawn(async move {
                receipt.await?;
                eprintln!("debug: delivered {req_id}");
                Ok(())
            });
            if bail {
                closing = true;
            }
        }
    }
    .await;
    input.close().await;
    result
}

// ---------------------------------------------------------------------------
// rm
// ---------------------------------------------------------------------------

/// Ask the daemon to serialize teardown against mutations for this run.
async fn remove_request(id: &str, purge: bool) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;
    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;

    let session = spawn::connect()
        .await
        .map_err(|e| format!("cannot reach executor daemon to remove gremlin {id}: {e}"))?;
    let response = session
        .execute(SessionRequest::CliRemove {
            id: id.to_owned(),
            purge,
        })
        .await;
    session.close().await;
    let response = response.map_err(|e| {
        format!("daemon removal request for gremlin {id} could not be confirmed: {e}")
    })?;
    check_error(&response)?;
    if response["type"].as_str() != Some("ok")
        || response["id"].as_str() != Some(id)
        || response["removed"].as_bool() != Some(true)
    {
        return Err("daemon returned unexpected removal response".to_string());
    }
    Ok(())
}

/// Remove a single gremlin only after the daemon confirms teardown.
async fn rm_one(id: &str, purge: bool) -> Result<(), String> {
    remove_request(id, purge).await?;
    println!("gremlin {id} removed");
    Ok(())
}

/// Remove every gremlin in a terminal state (done/stopped/orphaned).
async fn rm_all(purge: bool) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;

    let entries = list_runs();
    if entries.is_empty() {
        return Ok(());
    }

    let mut removed = 0usize;
    let mut skipped = 0usize;
    let mut executor_reachable: Option<bool> = None;

    for entry in &entries {
        let id = &entry.view.id;
        let (outcome, next_reachable) = rm_all_entry(&entry.view, executor_reachable, purge).await;
        executor_reachable = next_reachable;
        match outcome {
            RmAllEntry::Removed => removed += 1,
            RmAllEntry::Skipped(msg) => {
                println!("gremlin {id}: skipped ({msg})");
                skipped += 1;
            }
            RmAllEntry::Ignored => {}
        }
    }

    if removed > 0 || skipped > 0 {
        log::info!("rm --all: {removed} removed, {skipped} skipped");
    }
    Ok(())
}

/// Per-entry outcome for `rm --all`.
enum RmAllEntry {
    /// Entry was removed.
    Removed,
    /// Entry was skipped with a reason.
    Skipped(String),
    /// Entry was not eligible (closed marker, unknown status, etc.) — no message.
    Ignored,
}

/// Evaluate a single gremlin entry for `rm --all` eligibility and, if eligible,
/// remove it. Returns the outcome and the (possibly updated) executor
/// reachability flag so the caller can thread it across iterations.
async fn rm_all_entry(
    view: &GremlinStatus,
    mut executor_reachable: Option<bool>,
    purge: bool,
) -> (RmAllEntry, Option<bool>) {
    let id = view.id.as_str();
    match view.status.as_str() {
        "done" | "stopped" => {
            // Terminal — safe to remove.
        }
        "running" => {
            // Lazily check executor reachability on first running entry.
            let reachable = match executor_reachable {
                Some(r) => r,
                None => {
                    let r = spawn::connect().await.is_ok();
                    executor_reachable = Some(r);
                    r
                }
            };
            if reachable {
                match is_live_in_executor(id).await {
                    Ok(true) => {
                        return (
                            RmAllEntry::Skipped("still running".to_string()),
                            executor_reachable,
                        );
                    }
                    Err(e) => {
                        return (RmAllEntry::Skipped(e), executor_reachable);
                    }
                    Ok(false) => {
                        // Orphaned — safe to remove.
                    }
                }
            } else {
                return (
                    RmAllEntry::Skipped("executor unreachable".to_string()),
                    executor_reachable,
                );
            }
        }
        _ => {
            // Unknown or empty status — skip.
            return (RmAllEntry::Ignored, executor_reachable);
        }
    }

    // Delegate to the single-id helper. Errors are logged, not fatal.
    match rm_one(id, purge).await {
        Ok(()) => (RmAllEntry::Removed, executor_reachable),
        Err(e) => (RmAllEntry::Skipped(e), executor_reachable),
    }
}

/// Check whether a gremlin is truly live in the executor's run_map.
/// Returns `Ok(true)` if live, `Ok(false)` if confirmed not live,
/// or `Err(...)` if the executor is unreachable and liveness cannot be determined.
async fn is_live_in_executor(id: &str) -> Result<bool, String> {
    let session = spawn::connect()
        .await
        .map_err(|e| format!("cannot reach executor daemon to verify gremlin {id}: {e}"))?;
    let response = session
        .execute(SessionRequest::CliStatus { id: id.to_owned() })
        .await;
    session.close().await;
    let response = response
        .map_err(|e| format!("executor request failed while checking gremlin {id}: {e}"))?;
    Ok(response.get("status").and_then(|v| v.as_str()) == Some("running"))
}

// ---------------------------------------------------------------------------
// clean
// ---------------------------------------------------------------------------

async fn clean(id: &str, keep: bool) -> Result<(), String> {
    remove_request(id, !keep).await?;
    println!("gremlin {id} cleaned");
    Ok(())
}

// ---------------------------------------------------------------------------
// land
// ---------------------------------------------------------------------------

fn read_land_definition(
    preparation: &LandPreparation,
    default_model: Option<&str>,
) -> Result<StaticDefinition, String> {
    read_land_definition_bytes(
        preparation.definition_bytes(),
        &preparation.status_view().id,
        default_model,
    )
}

fn read_land_definition_bytes(
    definition_result: Result<Vec<u8>, DefinitionReadError>,
    id: &str,
    default_model: Option<&str>,
) -> Result<StaticDefinition, String> {
    let bytes = definition_result.map_err(|error| {
        let error = match error {
            DefinitionReadError::InvalidRevision => "invalid definition_revision".to_owned(),
            DefinitionReadError::Revision(detail) => {
                format!("failed to read definition revision: {detail}")
            }
            DefinitionReadError::MissingRevision => {
                "saved definition has no committed revision".to_owned()
            }
        };
        format!("gremlin {id}: {error}")
    })?;
    StaticDefinition::from_expanded_bytes(&bytes, None, default_model)
        .map_err(|e| format!("gremlin {id}: failed to load definition: {e}"))
}

async fn land(id: &str) -> Result<(), String> {
    let settings = config::init_global().map_err(|e| e.to_string())?;

    validate_gremlin_id(id).map_err(|_| {
        format!("invalid gremlin id {id:?} — ids may contain only letters, numbers, '-', and '_'")
    })?;

    let preparation = LandPreparation::open(id)
        .map_err(|_| format!("unknown gremlin {id:?} — use `gremlins ls` to list gremlins"))?;
    let view = preparation.status_view();

    let definition = read_land_definition(&preparation, settings.default_model())?;

    let exec = match definition.land() {
        Some(ExecutorStage::Exec { stage, .. }) => stage,
        Some(_) => {
            return Err(format!(
                "gremlin {id}: land stage is not an exec (internal error)"
            ));
        }
        None => {
            return Err(format!("gremlin {id}: definition has no land block"));
        }
    };

    if view.status == "running" {
        match is_live_in_executor(id).await {
            Ok(true) => {
                return Err(format!(
                    "gremlin {id} is running — use `gremlins stop {id}` first"
                ));
            }
            Err(e) => return Err(e),
            Ok(false) => {}
        }
    }

    let project_root = &view.project_root;
    let worktree = (!view.workdir.as_os_str().is_empty()).then_some(view.workdir.as_path());

    let prepared = preparation
        .prepare(&exec)
        .await
        .map_err(|e| format!("gremlin {id}: {e}"))?;

    if prepared.commands().is_empty() {
        return Ok(());
    }

    let joined = prepared.commands().join(" && ");
    let cwd =
        std::env::current_dir().map_err(|e| format!("failed to get current directory: {e}"))?;

    let scripts = preparation
        .materialize_scripts()
        .map_err(|e| format!("gremlin {id}: land: {e}"))?;
    let mut env: HashMap<String, String> = std::env::vars().collect();
    env.extend(system_env(id, project_root, worktree, scripts.path()));
    for (k, v) in prepared.substitution_env() {
        env.insert(k.clone(), v.clone());
    }

    let result = run_shell_async(
        &joined,
        Some(&cwd),
        Some(&env),
        prepared.timeout(),
        None,
        None,
    )
    .await;
    drop(scripts);
    drop(prepared);
    let result = result.map_err(|e| format!("gremlin {id}: land: {e}"))?;

    {
        use std::io::Write;
        let stdout = std::io::stdout();
        let mut handle = stdout.lock();
        let _ = handle.write_all(&result.stdout);
        let _ = handle.write_all(&result.stderr);
        let _ = handle.flush();
    }

    if result.returncode != 0 {
        std::process::exit(result.returncode);
    }
    Ok(())
}

/// Print a bundled (self-contained) JSON for the given definition to stdout.
async fn bundle(definition: &str) -> Result<(), String> {
    config::init_global().map_err(|e| e.to_string())?;
    let project_root = config::project_root();
    let definition_path = discovery::resolve_definition_path(definition, project_root.clone())
        .map_err(|e| format!("definition not found: {e}"))?;

    let bundled = gremlins::definition::bundle_definition(&definition_path)
        .map_err(|e| format!("failed to bundle: {e}"))?;

    let json_str =
        serde_json::to_string(&bundled).map_err(|e| format!("failed to serialize: {e}"))?;

    print!("{json_str}");
    Ok(())
}
// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// print_table
// ---------------------------------------------------------------------------

fn print_table(columns: &[display::ColumnSpec], rows: &mut [Vec<String>]) {
    // When stdout is a terminal, fit the LAUNCH column within the terminal
    // width so the table never wraps.
    let term_width = if std::io::stdout().is_terminal() {
        crossterm::terminal::size()
            .ok()
            .map(|(cols, _)| cols as usize)
    } else {
        None
    };
    for line in display::render_table(columns, rows, term_width, display::FinalColumn::Verbatim) {
        println!("{line}");
    }
}

// ---------------------------------------------------------------------------
// launch / validate — shared preparation
// ---------------------------------------------------------------------------

/// Result of preparing a definition for launch: everything the daemon needs
/// to create and run the gremlin.
struct PreparedLaunch {
    definition: String,
    definition_path: PathBuf,
    built_definition: StaticDefinition,
    resolved_args: Vec<String>,
    project_root: PathBuf,
    model_override: Option<String>,
}

enum PreparationError {
    InvalidInvocation(String),
    Operational(String),
}

impl std::fmt::Display for PreparationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidInvocation(message) | Self::Operational(message) => f.write_str(message),
        }
    }
}

impl PreparedLaunch {
    fn into_options(self, ephemeral: bool, log_level: Option<String>) -> LaunchOptions {
        LaunchOptions {
            definition: self.definition,
            args: self.resolved_args,
            project_root: self.project_root.to_string_lossy().into_owned(),
            ephemeral,
            model: self.model_override,
            log_level,
        }
    }
}

/// Parse, resolve, and validate a definition and its bootstrap inputs.
/// Returns everything needed to either launch or validate-only.
async fn prepare_launch(
    definition: &str,
    mut raw_args: Vec<String>,
    cli_model: Option<String>,
) -> Result<PreparedLaunch, PreparationError> {
    use PreparationError::{InvalidInvocation, Operational};
    // `--model` is a reserved launch option, but the free-form bootstrap-arg
    // list is a trailing var-arg, so clap captures `--model` there once any
    // bootstrap input has been seen. Pull it back out before bootstrap
    // parsing so `gremlins launch demo --goal text --model openai/gpt-5` works.
    let model_override =
        extract_model_override(&mut raw_args, cli_model).map_err(InvalidInvocation)?;
    let model_override_str = model_override.clone();

    // Parse --key value pairs up front so malformed trailing args fail fast,
    // before any config or definition resolution.
    parse_stage_inputs(&raw_args).map_err(InvalidInvocation)?;

    // Bootstrap the global config so path resolvers work.
    config::init_global().map_err(|e| Operational(e.to_string()))?;

    // Resolve the definition to a definition path.
    let project_root = config::project_root();
    let definition_path = discovery::resolve_definition_path(definition, project_root.clone())
        .map_err(|e| InvalidInvocation(format!("definition not found: {e}")))?;

    let settings =
        config::Config::load_for_overlay(&StaticDefinition::overlay_for(&definition_path))
            .map_err(|e| Operational(e.to_string()))?;

    // Load the definition just enough to validate --key args against
    // bootstrap.source.
    let gremlin_def =
        StaticDefinition::from_source_file(&definition_path, model_override.as_deref(), &settings)
            .map_err(|e| InvalidInvocation(format!("invalid definition: {e}")))?;

    // Resolve `filepath`-typed bootstrap sources to absolute paths so the
    // daemon can bind them regardless of its own working directory. The
    // precedence mirrors `gremlins::executor::bootstrap::bind_argument`: the
    // invoking cwd wins, then `project_root`.
    let resolved_args = match &gremlin_def.bootstrap.source {
        Some(source) => {
            let cwd = std::env::current_dir()
                .map_err(|e| Operational(format!("current directory: {e}")))?;
            resolve_filepath_args(&raw_args, source, &project_root, &cwd)
        }
        None => raw_args.to_vec(),
    };

    // Parse --key value pairs from the (possibly rewritten) free-form args,
    // so validation sees the same absolute paths sent to the daemon.
    let stage_inputs = parse_stage_inputs(&resolved_args).map_err(InvalidInvocation)?;

    match &gremlin_def.bootstrap.source {
        Some(source) => {
            let declared: Vec<String> = source.all_sources();
            for key in stage_inputs.keys() {
                if !declared.iter().any(|d| d == key) {
                    return Err(InvalidInvocation(format!(
                        "unknown input {key:?} — definition declares sources: {}",
                        declared.join(", ")
                    )));
                }
            }
            bootstrap::validate_source_values(source, &stage_inputs)
                .map_err(|e| InvalidInvocation(format!("{e}")))?;
        }
        None => {
            if !stage_inputs.is_empty() {
                return Err(InvalidInvocation(
                    "definition declares no bootstrap.source — no --key args allowed".to_string(),
                ));
            }
        }
    }

    Ok(PreparedLaunch {
        definition: definition.to_string(),
        definition_path,
        built_definition: gremlin_def,
        resolved_args,
        project_root,
        model_override: model_override_str,
    })
}

async fn launch_wait(
    definition: &str,
    mut args: Vec<String>,
    ephemeral: bool,
    model: Option<String>,
    log_level: Option<String>,
) -> i32 {
    let prepared = async {
        let log_level =
            extract_log_level(&mut args, log_level).map_err(PreparationError::InvalidInvocation)?;
        let prepared = prepare_launch(definition, args, model).await?;
        Ok::<_, PreparationError>((prepared, log_level))
    }
    .await;
    let (prepared, log_level) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            eprintln!("gremlins: {error}");
            return match error {
                PreparationError::InvalidInvocation(_) => 2,
                PreparationError::Operational(_) => 5,
            };
        }
    };
    let result = daemon_client::launch_wait(prepared.into_options(ephemeral, log_level)).await;
    match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("gremlins: {error}");
            5
        }
    }
}

async fn launch(
    definition: &str,
    raw_args: Vec<String>,
    ephemeral: bool,
    cli_model: Option<String>,
    cli_log_level: Option<String>,
) -> Result<(), String> {
    let mut raw_args = raw_args;
    let log_level = extract_log_level(&mut raw_args, cli_log_level)?;
    let prepared = prepare_launch(definition, raw_args, cli_model)
        .await
        .map_err(|error| error.to_string())?;

    // Send launch request to executor.
    let response = executor_request(SessionRequest::LaunchWithOptions(
        prepared.into_options(ephemeral, log_level),
    ))
    .await?;

    check_error(&response)?;

    let id = response.get("id").and_then(|v| v.as_str()).unwrap_or("");
    println!("{id}");
    Ok(())
}

async fn validate(
    definition: &str,
    raw_args: Vec<String>,
    cli_model: Option<String>,
) -> Result<(), String> {
    let prepared = prepare_launch(definition, raw_args, cli_model)
        .await
        .map_err(|error| error.to_string())?;
    if let Some(model) = prepared.built_definition.default_model() {
        gremlins::clients::client::Client::from_uri(model.clone())?;
    }
    {
        use std::io::Write;
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(prepared.built_definition.stage_tree().as_bytes())
            .and_then(|()| stdout.flush())
            .map_err(|error| format!("cannot print stage tree: {error}"))?;
    }
    for warning in prepared.built_definition.warnings() {
        eprintln!("warning: {warning}");
    }
    eprintln!(
        "valid: {} (root: {})",
        prepared.definition_path.display(),
        prepared.project_root.display()
    );
    Ok(())
}

/// Rewrite `--key value` args so that `filepath`-typed bootstrap sources carry
/// absolute paths. Other args pass through verbatim, in order.
///
/// Resolution precedence mirrors `gremlins::executor::bootstrap::bind_argument`:
/// an already-absolute path is kept as-is; otherwise the value is rooted at
/// `cwd` when that names an existing file, then at `project_root` when that
/// names an existing file. Values that resolve to no existing file are left
/// untouched so validation still reports the original `expected an existing
/// file` error.
fn resolve_filepath_args(
    args: &[String],
    source: &bootstrap::InputSources,
    project_root: &Path,
    cwd: &Path,
) -> Vec<String> {
    let mut resolved = Vec::with_capacity(args.len());
    let mut i = 0;
    while i < args.len() {
        let token = &args[i];
        resolved.push(token.clone());

        if let Some(key) = token.strip_prefix("--") {
            let is_filepath = source
                .sources
                .get(key)
                .is_some_and(|src| src.types.iter().any(|t| t == "filepath"));
            if is_filepath && i + 1 < args.len() && !args[i + 1].starts_with("--") {
                i += 1;
                let value = &args[i];
                resolved.push(resolve_filepath_value(value, project_root, cwd));
            }
        }
        i += 1;
    }
    resolved
}

/// Resolve one `filepath` source value to an absolute path, mirroring
/// `bind_argument`'s cwd-first, then `project_root` precedence. A relative
/// `project_root` is anchored to `cwd` before joining so the resulting path is
/// absolute even when `GREMLINS_PROJECT_ROOT` (or an equivalent override) is
/// relative.
fn resolve_filepath_value(value: &str, project_root: &Path, cwd: &Path) -> String {
    let path = Path::new(value);
    if path.is_absolute() {
        return value.to_string();
    }

    let from_cwd = cwd.join(value);
    if from_cwd.is_file() {
        return from_cwd.to_string_lossy().into_owned();
    }

    let from_project = absolute_from(project_root, cwd).join(value);
    if from_project.is_file() {
        return from_project.to_string_lossy().into_owned();
    }

    value.to_string()
}

/// Return `path` as an absolute path, joining it to `cwd` when it is relative.
/// An already-absolute path is returned unchanged.
fn absolute_from(path: &Path, cwd: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    }
}

/// Remove and validate the reserved `--log-level` option from bootstrap args.
fn extract_log_level(
    args: &mut Vec<String>,
    cli_level: Option<String>,
) -> Result<Option<String>, String> {
    extract_flag(args, "--log-level", cli_level, |value| {
        gremlins::events::RunLogLevel::parse(value)
            .map(|_| ())
            .map_err(|e| format!("invalid --log-level {value:?}: {e}"))
    })
}

fn extract_flag(
    args: &mut Vec<String>,
    name: &str,
    cli_value: Option<String>,
    validate: impl FnOnce(&str) -> Result<(), String>,
) -> Result<Option<String>, String> {
    let mut flag_value = cli_value;
    let prefix = format!("{name}=");
    let mut remaining = Vec::with_capacity(args.len());
    let mut tokens = args.iter();
    while let Some(token) = tokens.next() {
        let inline_value = token.strip_prefix(&prefix);
        if token != name && inline_value.is_none() {
            remaining.push(token.clone());
            continue;
        }
        if flag_value.is_some() {
            return Err(format!("{name} may only be supplied once"));
        }
        let value = match inline_value {
            Some(value) => value,
            None => tokens
                .next()
                .filter(|v| !v.starts_with("--"))
                .ok_or_else(|| format!("{name} requires a value"))?
                .as_str(),
        };
        if value.is_empty() {
            return Err(format!("{name} requires a value"));
        }
        flag_value = Some(value.to_owned());
    }
    if let Some(value) = &flag_value {
        validate(value)?;
    }
    *args = remaining;
    Ok(flag_value)
}

/// Remove the reserved `--model` option from the free-form bootstrap args.
///
/// Supports both `--model value` and `--model=value` spellings. The
/// `cli_model` value (if clap happened to parse the flag before the trailing
/// var-arg began) is used as the initial value, so supplying `--model` twice is
/// still caught.
fn extract_model_override(
    args: &mut Vec<String>,
    cli_model: Option<String>,
) -> Result<Option<String>, String> {
    extract_flag(args, "--model", cli_model, |_| Ok(()))
}

fn parse_stage_inputs(raw: &[String]) -> Result<HashMap<String, String>, String> {
    let mut map = HashMap::new();
    let mut i = 0;
    while i < raw.len() {
        let key = raw[i]
            .strip_prefix("--")
            .ok_or_else(|| format!("expected --key value, got {}", raw[i]))?;
        if key.is_empty() {
            return Err("-- with no key name".to_string());
        }
        i += 1;
        let value = if i < raw.len() && !raw[i].starts_with("--") {
            let v = raw[i].clone();
            i += 1;
            v
        } else {
            return Err(format!(
                "--{key} requires a value (found {})",
                if i < raw.len() {
                    &raw[i]
                } else {
                    "end of arguments"
                }
            ));
        };
        map.insert(key.to_string(), value);
    }
    Ok(map)
}

// ── auth copilot ─────────────────────────────────────────────────────────

/// Resolve the Copilot OAuth client-id supplied on the CLI, defaulting to the
/// first-party Copilot OAuth app when none was given.
fn copilot_login_client_id(client_id: Option<&str>) -> &str {
    client_id.unwrap_or(github_auth::DEFAULT_COPILOT_OAUTH_CLIENT_ID)
}

async fn auth_foundry(command: FoundryAuthCmds) -> Result<(), String> {
    use gremlins::clients::foundry_auth;

    config::init_global().map_err(|e| e.to_string())?;
    match command {
        FoundryAuthCmds::Login => foundry_login::run(),
        FoundryAuthCmds::Status => {
            let status = foundry_auth::status()?;
            println!(
                "Config: {} (no environment overrides)",
                status.config_path.display()
            );
            println!("Endpoint: {}", status.endpoint);
            println!("Auth: {}", status.auth);
            for variable in status.variables {
                println!(
                    "  {}: {}",
                    variable.name,
                    if variable.set { "set" } else { "not set" }
                );
            }
            println!("Deployments:");
            for deployment in status.deployments {
                println!(
                    "  {} ({}) {}",
                    deployment.model_reference, deployment.protocol, deployment.inference_url
                );
            }
            println!("Checked only local configuration; no sign-in or inference attempted. gremlins auth foundry test verifies access.");
            Ok(())
        }
        FoundryAuthCmds::Test { deployment, yes } => {
            let deployments =
                select_foundry_deployments(deployment, foundry_auth::status()?.deployments)?;
            confirm_foundry_test(&deployments, yes)?;
            foundry_auth::check_sign_in()
                .await
                .map_err(foundry_failure)?;
            let mut failed = false;
            for name in deployments {
                match foundry_auth::probe(&name).await {
                    Ok(()) => println!("✓ {name}"),
                    Err(failure) => {
                        println!(
                            "✗ {name}: {}: {}\n  Next step: {}",
                            failure.kind,
                            failure.detail,
                            failure.next_step()
                        );
                        failed = true;
                    }
                }
            }
            if failed {
                Err("One or more Foundry deployment tests failed".into())
            } else {
                Ok(())
            }
        }
    }
}

fn foundry_failure(failure: gremlins::clients::foundry_auth::Failure) -> String {
    format!(
        "Foundry {}: {}\nNext step: {}",
        failure.kind,
        failure.detail,
        failure.next_step()
    )
}

fn select_foundry_deployments(
    requested: Option<String>,
    deployments: Vec<gremlins::clients::foundry_auth::DeploymentStatus>,
) -> Result<Vec<String>, String> {
    let names: Vec<String> = deployments
        .into_iter()
        .map(|deployment| deployment.name)
        .collect();
    if let Some(name) = requested {
        if !names.contains(&name) {
            return Err(format!(
                "Unknown Foundry deployment {name:?}. Configured names: {}",
                if names.is_empty() {
                    "(none)".into()
                } else {
                    names.join(", ")
                }
            ));
        }
        return Ok(vec![name]);
    }
    if names.is_empty() {
        return Err("no Foundry deployments configured in providers.yaml".into());
    }
    Ok(names)
}

fn confirm_foundry_test(deployments: &[String], yes: bool) -> Result<(), String> {
    eprintln!(
        "Warning: sends one small billable inference request to EACH deployment: {}.",
        deployments.join(", ")
    );
    if yes {
        return Ok(());
    }
    if !std::io::stdin().is_terminal() {
        return Err("stdin is not a terminal; rerun gremlins auth foundry test with --yes. No sign-in or inference attempted.".into());
    }
    let answer = foundry_prompt("Continue? [y/N] ")?;
    if answer.eq_ignore_ascii_case("y") {
        Ok(())
    } else {
        Err("Foundry test cancelled; no sign-in or inference attempted".into())
    }
}

fn foundry_prompt(prompt: &str) -> Result<String, String> {
    use std::io::Write;

    eprint!("{prompt}");
    std::io::stderr().flush().map_err(|e| e.to_string())?;
    let mut answer = String::new();
    std::io::stdin()
        .read_line(&mut answer)
        .map_err(|e| e.to_string())?;
    Ok(answer.trim().to_string())
}

fn auth_chatgpt_status() -> Result<(), String> {
    use gremlins::clients::chatgpt_auth::{self, RecordState, SelectedSource};

    gremlins::config::init_global().map_err(|e| e.to_string())?;
    let status = chatgpt_auth::status();
    println!(
        "Source: {}",
        match status.source {
            SelectedSource::Environment => "environment (CHATGPT_ACCESS_TOKEN)",
            SelectedSource::Config => "config (chatgpt.token in providers.yaml)",
            SelectedSource::OAuth => "stored OAuth sign-in",
            SelectedSource::None => "none",
        }
    );
    match status.record {
        RecordState::Absent => {
            println!("OAuth record: absent");
            Ok(())
        }
        RecordState::Stored(info) => {
            println!("OAuth record: stored (local state; not validated with the provider)");
            println!(
                "  account: {}",
                info.account_id.as_deref().unwrap_or("unknown")
            );
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .ok()
                .and_then(|d| i64::try_from(d.as_secs()).ok());
            match info.expires_at.zip(now) {
                None => println!("  access token expiry: unknown"),
                Some((at, now)) if at <= now => {
                    println!("  access token expired (unix {at}); it may still be refreshable")
                }
                Some((at, _)) => println!(
                    "  access token expires at unix {at}; not proof of a live subscription"
                ),
            }
            Ok(())
        }
        RecordState::Unreadable { path, reason } => {
            println!("OAuth record: unreadable");
            Err(format!(
                "credential record at {} is unusable: {reason}",
                path.display()
            ))
        }
    }
}

async fn list_models_cmd(backend: &str) -> Result<(), String> {
    use gremlins::clients::{list_models, ListModelsError};

    match list_models(backend).await {
        Ok(uris) => {
            for uri in uris {
                println!("{uri}");
            }
            Ok(())
        }
        Err(ListModelsError::Unknown { registered }) => Err(format!(
            "unknown backend '{backend}'; registered backends: {}",
            registered.join(", ")
        )),
        Err(ListModelsError::Unsupported { backend }) => Err(format!(
            "listing models is not supported for '{backend}'; supported backends: {}",
            gremlins::clients::model_catalog_names()
                .map(|name| format!("'{name}'"))
                .collect::<Vec<_>>()
                .join(", ")
        )),
        Err(ListModelsError::Failed(message)) => Err(message),
    }
}

async fn auth_chatgpt_logout() -> Result<(), String> {
    use gremlins::clients::chatgpt_auth::{self, LogoutOutcome};

    gremlins::config::init_global().map_err(|e| e.to_string())?;
    let outcome = chatgpt_auth::logout().await;
    let result = match outcome {
        LogoutOutcome::NotSignedIn => {
            println!("No stored ChatGPT sign-in.");
            Ok(())
        }
        LogoutOutcome::Revoked => {
            println!(
                "✓ Signed out: the provider confirmed revocation and the local record was removed."
            );
            Ok(())
        }
        LogoutOutcome::RemovedUnconfirmed => {
            println!("Local sign-in record removed.");
            eprintln!("warning: the provider did not confirm revocation of the tokens.");
            Err("revocation unconfirmed".to_string())
        }
        LogoutOutcome::StoreFailure { path } => Err(format!(
            "could not sign out: credential store failed at {}",
            path.display()
        )),
    };
    if let Some(source) = chatgpt_auth::static_source_label() {
        println!("Static credential {source} remains set and was not changed.");
    }
    result
}

async fn auth_chatgpt_login(device_code: bool) -> Result<(), String> {
    use gremlins::clients::chatgpt_auth::{self, LoginEvent};

    gremlins::config::init_global().map_err(|e| e.to_string())?;
    if let Some(source) = chatgpt_auth::static_source_label() {
        return Err(format!(
            "{} is set — OAuth login would be ignored. Remove it first \
             (unset the environment variable, or delete the entry from providers.yaml).",
            source
        ));
    }
    let events: std::sync::Arc<dyn Fn(LoginEvent) + Send + Sync> =
        std::sync::Arc::new(|event| match event {
            LoginEvent::Browser { launched: true, .. } => {
                eprintln!("Complete sign-in in your browser.")
            }
            LoginEvent::Browser {
                url,
                launched: false,
            } => {
                eprintln!("Could not open a browser. Open this URL to sign in:\n  {url}")
            }
            LoginEvent::BrowserUnavailable(reason) => {
                eprintln!("Browser sign-in unavailable ({reason}); falling back to a device code.")
            }
            LoginEvent::DeviceCode { url, code } => {
                eprintln!("Open {url} and enter the code: {code}")
            }
        });
    let account = chatgpt_auth::login(device_code, events).await?;
    match account {
        Some(id) => println!("✓ Signed in to ChatGPT (account {id})."),
        None => println!("✓ Signed in to ChatGPT."),
    }
    Ok(())
}

async fn auth_copilot_login(client_id: &str) -> Result<(), String> {
    // Ensure global config so user_config_root resolves.
    gremlins::config::init_global().map_err(|e| e.to_string())?;

    // Refuse if a higher-precedence credential already exists.
    if std::env::var("GITHUB_COPILOT_API_KEY").is_ok_and(|v| !v.trim().is_empty())
        || std::env::var("COPILOT_API_KEY").is_ok_and(|v| !v.trim().is_empty())
    {
        return Err(
            "GITHUB_COPILOT_API_KEY or COPILOT_API_KEY is set — OAuth login would be ignored. \
             Unset those env vars first."
                .to_string(),
        );
    }

    // Check if credentials already exist.
    let existing = provider_config::load_providers_file()
        .map_err(|e| format!("failed to load providers.yaml: {e}"))?;
    if let Some(entry) = existing.0.get("copilot") {
        if entry.api_key().is_some() {
            return Err(
                "copilot api-key already configured in providers.yaml — OAuth login would be \
                 ignored. Remove the api-key first with a text editor, or use \
                 \"gremlins auth copilot logout\" to remove OAuth credentials."
                    .to_string(),
            );
        }
        if entry.client_id().is_some()
            || entry.refresh_token().is_some()
            || entry.github_token().is_some()
        {
            return Err(
                "copilot OAuth already configured — use \"gremlins auth copilot logout\" to \
                 remove existing credentials first"
                    .to_string(),
            );
        }
    }

    // Start device flow — these are blocking HTTP calls, so run them
    // off the tokio runtime.
    let cid = client_id.to_string();
    let device = tokio::task::spawn_blocking(move || github_auth::start_device_flow(&cid))
        .await
        .map_err(|e| format!("device flow panicked: {e}"))??;

    // Print instructions.
    eprintln!(
        "\nTo authorize, open this URL in a browser:\n\n    {}\n\nAnd enter the code: {}\n",
        device.verification_uri, device.user_code
    );

    let interval = Duration::from_secs(device.interval.unwrap_or(5));
    let expires_in = device.expires_in.unwrap_or(900);
    let deadline = std::time::Instant::now() + Duration::from_secs(expires_in);

    eprintln!("Waiting for authorization (press Ctrl+C to cancel)...");

    let cid = client_id.to_string();
    let device_code = device.device_code.clone();
    let credentials = tokio::task::spawn_blocking(move || {
        github_auth::complete_device_flow(&cid, &device_code, interval, deadline)
    })
    .await
    .map_err(|e| format!("device flow panicked: {e}"))??;

    // Write to providers.yaml.
    let mut file = provider_config::load_providers_file()
        .map_err(|e| format!("failed to load providers.yaml: {e}"))?;
    let entry = file.0.entry("copilot".to_string()).or_default();
    entry.set_client_id(client_id.to_string());
    match credentials.refresh_token {
        Some(refresh_token) => {
            entry.set_refresh_token(refresh_token);
        }
        None => {
            // First-party Copilot OAuth client-id returns a long-lived static
            // access token with no refresh token; persist it directly as
            // github-token.
            entry.set_github_token(credentials.access_token.clone());
        }
    }
    provider_config::save_providers_file(&file)
        .map_err(|e| format!("failed to save providers.yaml: {e}"))?;

    eprintln!(
        "✓ Authenticated successfully! Access token expires in {} seconds.",
        credentials.expires_in.unwrap_or(0)
    );
    Ok(())
}

async fn auth_copilot_status() -> Result<(), String> {
    gremlins::config::init_global().map_err(|e| e.to_string())?;

    let file = provider_config::load_providers_file()
        .map_err(|e| format!("failed to load providers.yaml: {e}"))?;
    let entry = match file.0.get("copilot") {
        Some(e) => e,
        None => {
            println!("copilot: not configured in providers.yaml");
            return Ok(());
        }
    };

    match (
        entry.client_id(),
        entry.refresh_token(),
        entry.github_token(),
    ) {
        (Some(_client_id), Some(_refresh_token), _) => {
            // Run validation on a blocking worker — the checker uses
            // reqwest::blocking internally and must never run on a tokio
            // worker thread.
            let cid = _client_id.to_string();
            let rt = _refresh_token.to_string();
            match tokio::task::spawn_blocking(move || {
                copilot_backend::check_copilot_oauth_credential(&cid, &rt)
            })
            .await
            .map_err(|e| format!("credential check panicked: {e}"))?
            {
                Ok(status) => {
                    println!("copilot: ✓ OAuth credential valid");
                    if let Some(exp) = status.expires_at {
                        let now = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs() as i64;
                        let remaining = exp.saturating_sub(now);
                        println!("  Copilot session expires in {} seconds", remaining);
                    }
                }
                Err(e) => println!("copilot: ✗ credential invalid: {e}"),
            }
        }
        (_, _, Some(github_token)) => {
            // Static GitHub access token — validate by exchanging for a
            // Copilot session. This accepts github-token alongside leftover
            // refresh-token (with no client-id) rather than falling through
            // to "no credentials configured"; complete client-id/refresh-token
            // pairs are handled by the preceding arm.
            let token = github_token.to_string();
            match tokio::task::spawn_blocking(move || {
                copilot_backend::check_copilot_github_token(&token)
            })
            .await
            .map_err(|e| format!("credential check panicked: {e}"))?
            {
                Ok(status) => {
                    println!("copilot: ✓ github-token valid");
                    if let Some(exp) = status.expires_at {
                        let now = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs() as i64;
                        let remaining = exp.saturating_sub(now);
                        println!("  Copilot session expires in {} seconds", remaining);
                    }
                }
                Err(e) => println!("copilot: ✗ credential invalid: {e}"),
            }
        }
        (Some(_), None, None) => {
            println!("copilot: client-id configured but no refresh-token or github-token — run \"gremlins auth copilot login\"");
        }
        (None, _, _) => {
            if entry.api_key().is_some() {
                println!("copilot: api-key configured (OAuth not set)");
            } else {
                println!("copilot: no credentials configured");
            }
        }
    }
    Ok(())
}

fn auth_copilot_logout() -> Result<(), String> {
    gremlins::config::init_global().map_err(|e| e.to_string())?;

    let mut file = provider_config::load_providers_file()
        .map_err(|e| format!("failed to load providers.yaml: {e}"))?;
    if let Some(entry) = file.0.get_mut("copilot") {
        if entry.client_id().is_none()
            && entry.refresh_token().is_none()
            && entry.github_token().is_none()
        {
            println!("copilot: no OAuth credentials to remove");
            return Ok(());
        }
        entry.clear_oauth();
        if entry.is_empty() {
            // Keep the empty entry in the file so save_providers_file
            // removes it from the persisted YAML.
            println!("copilot: removed");
        } else {
            println!("copilot: OAuth credentials removed (api-key preserved)");
        }
    } else {
        println!("copilot: not configured");
        return Ok(());
    }
    provider_config::save_providers_file(&file)
        .map_err(|e| format!("failed to save providers.yaml: {e}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn ls_shows_root_stage_with_compact_usage() {
        let _sandbox = LandSandbox::new();
        use gremlins::executor::state::FileSystemStateStore;

        let store = FileSystemStateStore::create(
            "gr-ls-usage",
            json!({
                "id": "gr-ls-usage", "status": "done",
                "cursor": {
                    "name": "address-2", "type": "sequence", "done": false, "iteration": 2,
                    "child": {
                        "name": "judged-implementation", "type": "sequence", "done": false,
                        "child": {"name": "implement", "type": "agent", "done": false}
                    }
                },
                "token_usage": {
                    "prompt_tokens": 1000, "completion_tokens": 36,
                    "reasoning_tokens": 5, "cached_input_tokens": 260,
                    "cache_creation_input_tokens": 0, "turns": 4
                }
            })
            .as_object()
            .unwrap(),
            false,
        )
        .unwrap();
        let listing = list_runs()
            .into_iter()
            .find(|run| run.view.id == "gr-ls-usage")
            .unwrap();
        let row = ls_row(listing, chrono::Utc::now());
        assert_eq!(row[2], "address-2");
        assert_eq!(&row[6..12], ["740", "36", "5", "26%", "1k", "4"]);
        drop(store);
    }

    #[test]
    fn info_lists_sorted_active_invocations_and_ignores_finished_leftovers() {
        use gremlins::executor::state::contracts::StateStore;
        use gremlins::executor::state::FileSystemStateStore;

        let _sandbox = LandSandbox::new();
        let store = FileSystemStateStore::create(
            "gr-info-active",
            json!({
                "id": "gr-info-active", "status": "running", "kind": "test",
                "active_invocations": {
                    "z-exec": {"stage": "build", "stage_type": "exec"},
                    "a-agent": {"stage": "implement", "stage_type": "agent"}
                }
            })
            .as_object()
            .unwrap(),
            false,
        )
        .unwrap();
        let view = GremlinView::from("gr-info-active").unwrap();
        assert_eq!(
            info_response(view)["active_invocations"],
            json!([
                {"stage_run_id": "a-agent", "stage": "implement", "stage_type": "agent"},
                {"stage_run_id": "z-exec", "stage": "build", "stage_type": "exec"}
            ])
        );
        store.patch(&[], json!({"status": "done"}).as_object().unwrap());
        assert_eq!(
            info_response(GremlinView::from("gr-info-active").unwrap())["active_invocations"],
            json!([])
        );
        assert!(store.read_field("active_invocations").unwrap().is_object());
    }

    fn watch_help() -> String {
        match Cli::try_parse_from(["gremlins", "watch", "--help"]) {
            Err(error) if error.kind() == clap::error::ErrorKind::DisplayHelp => error.to_string(),
            Err(error) => panic!("expected watch help, got {error}"),
            Ok(_) => panic!("expected DisplayHelp, but parsing succeeded"),
        }
    }

    #[test]
    fn watch_help_preserves_discovered_source_for_exact_input_and_follow() {
        let help = watch_help();
        let help = help.split_whitespace().collect::<Vec<_>>().join(" ");
        for text in [
            "gremlins info SOURCE_RUN_ID",
            "Inspect active_invocations for stage_run_id, stage, and stage_type",
            "Use the inspected run ID unchanged as SOURCE_RUN_ID in both exact input and watch",
            "printf '%s\\n' 'message' | gremlins debug SOURCE_RUN_ID STAGE_RUN_ID",
            "First attach exact watch in a separate terminal/process:",
            "gremlins watch SOURCE_RUN_ID --stage-run-id STAGE_RUN_ID",
            "Wait for its watched acknowledgment before sending input.",
            "Then send once:",
            "Watch does not determine input support, including for unknown-type invocations",
            "Even an apparently active agent may reject exact input",
            "Report any exact-target rejection; never retarget automatically",
            "Watch is live-only and does not replay earlier output.",
            "Live mode follows until server EOF; --stage spans invocations until run end",
        ] {
            assert!(help.contains(text), "missing {text:?} in {help}");
        }
    }

    #[test]
    fn watch_help_selects_an_agent_start_not_known_to_have_ended_before_sending() {
        let help = watch_help();
        let help = help.split_whitespace().collect::<Vec<_>>().join(" ");
        let selection =
            "Choose an entry with stage_type: \"agent\"; exec invocations are read-only.";
        let selection_position = help.find(selection).expect("agent selection guidance");
        let copy_position = help.find("Use the inspected run ID unchanged").unwrap();
        let watch_position = help
            .find("gremlins watch SOURCE_RUN_ID --stage-run-id STAGE_RUN_ID")
            .unwrap();
        let ready_position = help
            .find("Wait for its watched acknowledgment before sending input.")
            .unwrap();
        let send_position = help.find("Then send once:").unwrap();
        assert!(selection_position < copy_position);
        assert!(copy_position < watch_position);
        assert!(watch_position < ready_position);
        assert!(ready_position < send_position);
    }

    #[test]
    fn exists_rejects_conflicting_or_missing_arguments() {
        use clap::error::ErrorKind;

        for (args, kind) in [
            (
                vec!["--exists", "artifact://marker", "--list"],
                ErrorKind::ArgumentConflict,
            ),
            (
                vec!["--exists", "artifact://marker", "--put", "x"],
                ErrorKind::ArgumentConflict,
            ),
            (
                vec!["artifact://a", "--exists", "artifact://b"],
                ErrorKind::ArgumentConflict,
            ),
            (
                vec!["--json-path", "foo", "--exists", "artifact://b"],
                ErrorKind::ArgumentConflict,
            ),
            (vec!["--exists"], ErrorKind::InvalidValue),
        ] {
            let error = Cli::try_parse_from(
                ["gremlins", "artifact", "gr-1"]
                    .into_iter()
                    .chain(args.iter().copied()),
            )
            .err()
            .expect("invalid artifact arguments must fail parsing");
            assert_eq!(error.kind(), kind, "{args:?}: {error}");
            assert_eq!(error.exit_code(), 2);
        }
    }

    #[test]
    fn exists_parser_preserves_batch_order_and_duplicates() {
        let cli = Cli::try_parse_from([
            "gremlins",
            "artifact",
            "gr-1",
            "--exists",
            "artifact://a",
            "artifact://b",
            "artifact://a",
        ])
        .unwrap();
        let Some(Cmds::Artifact {
            id,
            artifact,
            put,
            list,
            json_path,
            exists,
        }) = cli.command
        else {
            panic!("expected artifact command");
        };
        assert_eq!(id, "gr-1");
        assert_eq!(exists, ["artifact://a", "artifact://b", "artifact://a"]);
        assert!(artifact.is_none() && put.is_none() && json_path.is_none());
        assert!(!list);
    }

    #[test]
    fn artifact_check_scope_validation() {
        use std::os::unix::ffi::OsStringExt;

        assert_eq!(parse_artifact_check_scope(None).unwrap(), None);
        for scope in ["", "scope-token"] {
            assert_eq!(
                parse_artifact_check_scope(Some(OsString::from(scope))).unwrap(),
                Some(scope.to_owned())
            );
        }
        assert_eq!(
            parse_artifact_check_scope(Some(OsString::from_vec(vec![0xff, 0xfe]))),
            Err("GREMLINS_ARTIFACT_CHECK_SCOPE is not valid UTF-8".to_owned())
        );
    }

    #[test]
    fn exists_reply_validation() {
        let uris: Vec<String> = ["artifact://a", "artifact://b", "artifact://a"]
            .map(String::from)
            .to_vec();
        let parse = |v: serde_json::Value| super::parse_missing(&v, &uris);
        assert!(parse(serde_json::json!({})).is_err());
        assert!(parse(serde_json::json!({"missing": [1]})).is_err());
        assert!(parse(serde_json::json!({"missing": ["artifact://z"]})).is_err());
        assert!(parse(serde_json::json!({"missing": ["artifact://b", "artifact://a"]})).is_err());
        assert!(parse(serde_json::json!({"missing": ["artifact://a", "artifact://a"]})).is_err());
        assert_eq!(
            parse(serde_json::json!({"missing": ["artifact://a", "artifact://b"]})).unwrap(),
            ["artifact://a", "artifact://b"]
        );
    }

    use super::*;
    use gremlins::executor::gremlin::{Gremlin, GremlinConfig};
    use gremlins::schemas::bootstrap::{InputSource, InputSources};
    use std::fs;

    fn land_definition_fixture(with_land: bool) -> Vec<u8> {
        let mut definition = serde_json::json!({
            "name": "land-test",
            "default_model": "openai/gpt-4",
            "stages": []
        });
        if with_land {
            definition["land"] = serde_json::json!({"land_cmds": ["echo committed"]});
        }
        serde_json::to_vec(&definition).unwrap()
    }

    struct LandSandbox {
        _lock: std::sync::MutexGuard<'static, ()>,
        root: tempfile::TempDir,
        previous_root: Option<std::ffi::OsString>,
    }

    impl LandSandbox {
        fn new() -> Self {
            let lock = tui::test_support::CONFIG_ENV_LOCK.lock().unwrap();
            let root = tempfile::tempdir().unwrap();
            fs::create_dir_all(root.path().join("config")).unwrap();
            fs::write(
                root.path().join("config/settings.yaml"),
                "default-model: openai/gpt-4\n",
            )
            .unwrap();
            let previous_root = std::env::var_os("GREMLINS_SANDBOX_ROOT");
            std::env::set_var("GREMLINS_SANDBOX_ROOT", root.path());
            gremlins::config::clear_global();
            Self {
                _lock: lock,
                root,
                previous_root,
            }
        }

        fn gremlin(&self, with_land: bool) -> Gremlin {
            self.gremlin_with_definition(&land_definition_fixture(with_land))
        }

        fn gremlin_with_definition(&self, bytes: &[u8]) -> Gremlin {
            let definition = StaticDefinition::from_expanded_bytes(bytes, None, None).unwrap();
            Gremlin::init(
                "land-test",
                &self.root.path().join("land-test.json"),
                &definition,
                &HashMap::new(),
                None,
                &GremlinConfig::default(),
                std::sync::Arc::new(gremlins::config::Config::default()),
            )
            .unwrap()
        }
    }

    impl Drop for LandSandbox {
        fn drop(&mut self) {
            match &self.previous_root {
                Some(root) => std::env::set_var("GREMLINS_SANDBOX_ROOT", root),
                None => std::env::remove_var("GREMLINS_SANDBOX_ROOT"),
            }
            gremlins::config::clear_global();
        }
    }

    #[test]
    fn land_definition_reads_initialized_gremlin_snapshot() {
        let sandbox = LandSandbox::new();
        let gremlin = sandbox.gremlin(true);
        let preparation = LandPreparation::open(&gremlin.id).unwrap();
        let bytes = preparation.definition_bytes().unwrap();
        assert!(StaticDefinition::from_expanded_bytes(&bytes, None, None)
            .unwrap()
            .land()
            .is_some());
        assert!(read_land_definition(&preparation, None)
            .unwrap()
            .land()
            .is_some());
    }

    #[test]
    fn land_definition_preserves_typed_read_errors() {
        for (error, expected) in [
            (
                DefinitionReadError::InvalidRevision,
                "invalid definition_revision",
            ),
            (
                DefinitionReadError::Revision("revision detail".into()),
                "failed to read definition revision: revision detail",
            ),
            (
                DefinitionReadError::MissingRevision,
                "saved definition has no committed revision",
            ),
        ] {
            let error = match read_land_definition_bytes(Err(error), "land-test", None) {
                Err(error) => error,
                Ok(_) => panic!("expected a definition read error"),
            };
            assert_eq!(error, format!("gremlin land-test: {expected}"));
        }
    }

    #[test]
    fn land_exec_prepares_through_read_only_checkout() {
        let sandbox = LandSandbox::new();
        let bytes = serde_json::to_vec(&json!({
            "name": "land-test",
            "default_model": "openai/gpt-4",
            "stages": [{
                "name": "produce",
                "type": "exec",
                "interpolation": {"outputs": {
                    "file": "artifact://payload.bin",
                    "text": "artifact://message.txt"
                }},
                "options": {"cmds": [
                    "printf 'binary\\000payload\\n' > \"{file}\"",
                    "printf '%s' \"committed 'text' \\$(must-not-run)\" > \"{text}\""
                ]}
            }],
            "land": {
                "interpolation": {"inputs": {
                    "file": "artifact://payload.bin",
                    "text": "content(\"artifact://message.txt\")"
                }},
                "options": {"timeout": 10.0},
                "land_cmds": [
                    "cat \"{file}\"",
                    "printf '%s' \"{text}\"",
                    "printf edited > \"{file}\""
                ]
            }
        }))
        .unwrap();
        let mut gremlin = sandbox.gremlin_with_definition(&bytes);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(gremlin.run(None)).unwrap();
        let payload = b"binary\0payload\n";
        let text = "committed 'text' $(must-not-run)";
        // Preparation must reopen persisted state, not depend on a writer handle.
        let id = gremlin.id.to_string();
        drop(gremlin);
        let preparation = LandPreparation::open(&id).unwrap();
        let definition = read_land_definition(&preparation, None).unwrap();
        let Some(ExecutorStage::Exec { stage, .. }) = definition.land() else {
            panic!("expected land exec");
        };
        let prepared = runtime.block_on(preparation.prepare(&stage)).unwrap();
        assert_eq!(prepared.timeout(), Some(10.0));
        let checkout_file = prepared
            .substitution_env()
            .values()
            .find(|value| Path::new(value).is_file())
            .unwrap();
        let checkout_file = PathBuf::from(checkout_file);
        assert_eq!(fs::read(&checkout_file).unwrap(), payload);
        let mut env: HashMap<String, String> = std::env::vars().collect();
        env.extend(prepared.substitution_env().clone());
        let result = runtime.block_on(run_shell_async(
            &prepared.commands().join(" && "),
            Some(sandbox.root.path()),
            Some(&env),
            prepared.timeout(),
            None,
            None,
        ));
        drop(prepared);
        let result = result.unwrap();
        assert_eq!(result.returncode, 0, "{:?}", result.stderr);
        assert_eq!(
            result.stdout,
            [payload.as_slice(), text.as_bytes()].concat()
        );
        let reader = Gremlin::from(&id).unwrap();
        assert_eq!(
            runtime
                .block_on(reader.content("artifact://payload.bin", None))
                .unwrap()
                .as_bytes(),
            payload
        );
        assert_eq!(
            runtime
                .block_on(reader.content("artifact://message.txt", None))
                .unwrap(),
            text
        );
        assert!(!checkout_file.exists());
    }

    #[test]
    fn land_prepares_optional_inputs_and_unregistered_outputs() {
        let sandbox = LandSandbox::new();
        let bytes = serde_json::to_vec(&json!({
            "name": "land-test",
            "default_model": "openai/gpt-4",
            "stages": [{
                "name": "produce",
                "type": "exec",
                "interpolation": {"outputs": {"report": "artifact://report"}},
                "options": {"cmds": ["printf committed > \"{report}\""]}
            }],
            "land": {
                "interpolation": {
                    "inputs": {
                        "report": "artifact://report",
                        "detail": "artifact://report/detail?none"
                    },
                    "outputs": {"summary": "artifact://summary"}
                },
                "land_cmds": [
                    "cat \"{report}\"",
                    "printf '%s' \"{detail}\"",
                    "printf temporary > \"{summary}\""
                ]
            }
        }))
        .unwrap();
        let mut gremlin = sandbox.gremlin_with_definition(&bytes);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(gremlin.run(None)).unwrap();
        let id = gremlin.id.to_string();
        drop(gremlin);
        let preparation = LandPreparation::open(&id).unwrap();
        let definition = read_land_definition(&preparation, None).unwrap();
        let Some(ExecutorStage::Exec { stage, .. }) = definition.land() else {
            panic!("expected land exec");
        };
        let prepared = runtime.block_on(preparation.prepare(&stage)).unwrap();
        let mut env: HashMap<String, String> = std::env::vars().collect();
        env.extend(prepared.substitution_env().clone());
        let result = runtime
            .block_on(run_shell_async(
                &prepared.commands().join(" && "),
                Some(sandbox.root.path()),
                Some(&env),
                prepared.timeout(),
                None,
                None,
            ))
            .unwrap();
        assert_eq!(result.returncode, 0, "{:?}", result.stderr);
        assert_eq!(result.stdout, b"committednone");
        let summary = prepared
            .substitution_env()
            .values()
            .map(PathBuf::from)
            .find(|path| fs::read(path).is_ok_and(|bytes| bytes == b"temporary"))
            .expect("land output must have a writable temporary path");
        drop(prepared);
        assert!(!summary.exists());
        let reader = Gremlin::from(&id).unwrap();
        assert_eq!(
            runtime
                .block_on(reader.content("artifact://report", None))
                .unwrap(),
            "committed"
        );
        assert!(runtime
            .block_on(reader.content("artifact://summary", None))
            .is_err());
    }

    #[test]
    fn land_cleanup_only_block_is_a_successful_noop() {
        let sandbox = LandSandbox::new();
        let marker = sandbox.root.path().join("cleanup-ran");
        let bytes = serde_json::to_vec(&json!({
            "name": "land-test",
            "default_model": "openai/gpt-4",
            "stages": [],
            "land": {"clean_cmds": [format!("touch '{}'", marker.display())]}
        }))
        .unwrap();
        let mut gremlin = sandbox.gremlin_with_definition(&bytes);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(gremlin.run(None)).unwrap();
        let id = gremlin.id.to_string();
        drop(gremlin);
        runtime.block_on(land(&id)).unwrap();
        assert!(!marker.exists());
    }

    #[test]
    fn resume_parser_and_request_forwarding() {
        for (args, expected) in [
            (
                vec!["gremlins", "resume", "demo"],
                serde_json::json!({"op": "resume", "id": "demo"}),
            ),
            (
                vec!["gremlins", "resume", "demo", "--model", "openai/true"],
                serde_json::json!({"op": "resume", "id": "demo", "model": "openai/true"}),
            ),
            (
                vec![
                    "gremlins",
                    "resume",
                    "demo",
                    "--stage",
                    "review",
                    "--model",
                    "openai/true",
                ],
                serde_json::json!({
                    "op": "resume", "id": "demo", "stage": "review", "model": "openai/true"
                }),
            ),
        ] {
            let cli = Cli::try_parse_from(args).expect("resume args must parse");
            let Some(Cmds::Resume { id, stage, model }) = cli.command else {
                panic!("expected resume command");
            };
            let SessionRequest::ResumeWithOptions { id, stage, model } =
                resume_request(&id, stage.as_deref(), model.as_deref())
            else {
                panic!("expected typed resume request");
            };
            assert_eq!(id, expected["id"].as_str().unwrap());
            assert_eq!(
                stage.as_deref(),
                expected.get("stage").and_then(Value::as_str)
            );
            assert_eq!(
                model.as_deref(),
                expected.get("model").and_then(Value::as_str)
            );
        }
    }

    #[test]
    fn launch_parser_reserves_model_after_bootstrap_inputs() {
        let cli = Cli::try_parse_from([
            "gremlins",
            "launch",
            "demo",
            "--goal",
            "text",
            "--model",
            "openai/true",
        ])
        .expect("launch args must parse");

        let Some(Cmds::Launch {
            definition,
            mut args,
            model,
            ..
        }) = cli.command
        else {
            panic!("expected launch command");
        };

        assert_eq!(definition, "demo");
        let model_override = extract_model_override(&mut args, model).unwrap();
        assert_eq!(model_override.as_deref(), Some("openai/true"));
        assert_eq!(args, vec!["--goal".to_string(), "text".to_string()]);
    }

    #[test]
    fn extract_model_override_rejects_duplicate_model() {
        let mut args = vec![
            "--goal".to_string(),
            "text".to_string(),
            "--model".to_string(),
            "openai/gpt-4".to_string(),
            "--model=openai/true".to_string(),
        ];
        let err = extract_model_override(&mut args, None).unwrap_err();
        assert!(err.contains("once"), "got: {err}");
    }

    fn inputs(plan_types: &[&str]) -> InputSources {
        let sources = [
            (
                "plan".to_string(),
                InputSource::new(
                    "plan".to_string(),
                    plan_types.iter().map(|t| (*t).to_string()).collect(),
                    true,
                    None,
                )
                .unwrap(),
            ),
            (
                "instructions".to_string(),
                InputSource::new(
                    "instructions".to_string(),
                    vec!["string".to_string()],
                    true,
                    None,
                )
                .unwrap(),
            ),
        ]
        .into_iter()
        .collect();
        InputSources::new(sources)
    }

    #[test]
    fn filepath_args_resolve_relative_to_cwd_first() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().join("cwd");
        let project_root = tmp.path().join("project");
        fs::create_dir_all(&cwd).unwrap();
        fs::create_dir_all(&project_root).unwrap();
        fs::write(cwd.join("plan.md"), "ctor plan").unwrap();
        fs::write(project_root.join("plan.md"), "project plan").unwrap();

        let args = resolve_filepath_args(
            &["--plan".to_string(), "plan.md".to_string()],
            &inputs(&["filepath"]),
            &project_root,
            &cwd,
        );
        assert_eq!(
            args,
            vec![
                "--plan".to_string(),
                cwd.join("plan.md").to_string_lossy().into_owned()
            ]
        );
    }

    #[test]
    fn filepath_args_fall_back_to_project_root() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().join("cwd");
        let project_root = tmp.path().join("project");
        fs::create_dir_all(&cwd).unwrap();
        fs::create_dir_all(project_root.join("plans")).unwrap();
        fs::write(project_root.join("plans/plan.md"), "plan").unwrap();

        let args = resolve_filepath_args(
            &["--plan".to_string(), "plans/plan.md".to_string()],
            &inputs(&["filepath"]),
            &project_root,
            &cwd,
        );
        assert_eq!(
            args,
            vec![
                "--plan".to_string(),
                project_root
                    .join("plans/plan.md")
                    .to_string_lossy()
                    .into_owned()
            ]
        );
    }

    #[test]
    fn filepath_args_anchor_relative_project_root_to_cwd() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().to_path_buf();
        let project_root = PathBuf::from("project");
        fs::create_dir_all(cwd.join("project/plans")).unwrap();
        fs::write(cwd.join("project/plans/plan.md"), "plan").unwrap();

        let args = resolve_filepath_args(
            &["--plan".to_string(), "plans/plan.md".to_string()],
            &inputs(&["filepath"]),
            &project_root,
            &cwd,
        );
        assert_eq!(
            args,
            vec![
                "--plan".to_string(),
                cwd.join("project/plans/plan.md")
                    .to_string_lossy()
                    .into_owned()
            ]
        );
    }

    #[test]
    fn filepath_args_pass_through_absolute_and_missing() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().join("cwd");
        let project_root = tmp.path().join("project");
        fs::create_dir_all(&cwd).unwrap();
        fs::create_dir_all(&project_root).unwrap();

        let args = resolve_filepath_args(
            &[
                "--plan".to_string(),
                "/already/absolute.md".to_string(),
                "--plan".to_string(),
                "nope.md".to_string(),
            ],
            &inputs(&["filepath"]),
            &project_root,
            &cwd,
        );
        assert_eq!(
            args,
            vec![
                "--plan".to_string(),
                "/already/absolute.md".to_string(),
                "--plan".to_string(),
                "nope.md".to_string(),
            ]
        );
    }

    #[test]
    fn filepath_args_leave_string_sources_and_ordering_untouched() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().join("cwd");
        let project_root = tmp.path().join("project");
        fs::create_dir_all(&cwd).unwrap();
        fs::create_dir_all(&project_root).unwrap();
        fs::write(cwd.join("plan.md"), "plan").unwrap();

        let args = resolve_filepath_args(
            &[
                "--instructions".to_string(),
                "write more tests".to_string(),
                "--plan".to_string(),
                "plan.md".to_string(),
                "--instructions".to_string(),
                "also refactor".to_string(),
            ],
            &inputs(&["filepath", "string"]),
            &project_root,
            &cwd,
        );
        assert_eq!(
            args,
            vec![
                "--instructions".to_string(),
                "write more tests".to_string(),
                "--plan".to_string(),
                cwd.join("plan.md").to_string_lossy().into_owned(),
                "--instructions".to_string(),
                "also refactor".to_string(),
            ]
        );
    }

    // --- rm purge flag parsing ---

    #[test]
    fn rm_parse_purge_flag_true() {
        let cli = Cli::try_parse_from(["gremlins", "rm", "--purge", "some-id"])
            .expect("rm --purge args must parse");
        let Some(Cmds::Rm { id, all, purge }) = cli.command else {
            panic!("expected rm command");
        };
        assert_eq!(id.as_deref(), Some("some-id"));
        assert!(!all);
        assert!(purge);
    }

    #[test]
    fn rm_parse_purge_flag_with_all() {
        let cli = Cli::try_parse_from(["gremlins", "rm", "--all", "--purge"])
            .expect("rm --all --purge must parse");
        let Some(Cmds::Rm { id, all, purge }) = cli.command else {
            panic!("expected rm command");
        };
        assert!(id.is_none());
        assert!(all);
        assert!(purge);
    }

    // --- copilot login parsing ---

    #[test]
    fn copilot_login_parse_without_client_id() {
        let cli = Cli::try_parse_from(["gremlins", "auth", "copilot", "login"])
            .expect("login args must parse");
        let Some(Cmds::Auth {
            command:
                AuthCmds::Copilot {
                    command: CopilotAuthCmds::Login { client_id },
                },
        }) = cli.command
        else {
            panic!("expected copilot login command");
        };
        assert_eq!(client_id.as_deref(), None);
        assert_eq!(
            copilot_login_client_id(client_id.as_deref()),
            github_auth::DEFAULT_COPILOT_OAUTH_CLIENT_ID
        );
    }

    #[test]
    fn copilot_login_parse_with_client_id() {
        let cli = Cli::try_parse_from([
            "gremlins",
            "auth",
            "copilot",
            "login",
            "--client-id",
            "Iv1.own-app",
        ])
        .expect("login args must parse");
        let Some(Cmds::Auth {
            command:
                AuthCmds::Copilot {
                    command: CopilotAuthCmds::Login { client_id },
                },
        }) = cli.command
        else {
            panic!("expected copilot login command");
        };
        assert_eq!(client_id.as_deref(), Some("Iv1.own-app"));
        assert_eq!(copilot_login_client_id(client_id.as_deref()), "Iv1.own-app");
    }
}
