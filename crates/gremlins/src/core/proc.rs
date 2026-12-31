//! Process execution with captured output, asynchronous shell streaming, and
//! instrumented command logs.

use std::collections::HashMap;
use std::io;
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use tokio::io::AsyncReadExt;

use crate::executor::state::contracts::{StateError, StreamWriter};

#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;

/// Captured output and exit status of a completed process.
#[derive(Debug)]
pub struct ProcResult {
    pub returncode: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// A line of stdout or stderr from a running process, delivered to a
/// line sink for live streaming.
pub struct LineEvent {
    pub text: String,
    pub is_stderr: bool,
}

/// Process setup, execution, and timeout errors.
#[derive(Debug)]
pub enum ProcError {
    TimeoutExpired(f64, Vec<u8>, Vec<u8>),
    Io(io::Error),
    CommandLog {
        source: StateError,
        outcome: Result<ProcResult, Box<ProcError>>,
    },
    EmptyCommand,
    InvalidTimeout(f64),
}

impl std::fmt::Display for ProcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProcError::TimeoutExpired(timeout, _, _) => {
                write!(f, "Command timed out after {timeout}s")
            }
            ProcError::Io(e) => e.fmt(f),
            ProcError::CommandLog { source, outcome } => match outcome {
                Ok(result) => write!(
                    f,
                    "command log failed (command exit code {}): {source}",
                    result.returncode
                ),
                Err(error) => write!(f, "command log failed (command error: {error}): {source}"),
            },
            ProcError::EmptyCommand => write!(f, "empty command"),
            ProcError::InvalidTimeout(t) => {
                write!(f, "timeout must be a finite non-negative number, got {t}")
            }
        }
    }
}

impl std::error::Error for ProcError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::CommandLog { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// Return a process's exit code, or the negated signal number on Unix when
/// a signal terminated it.
fn exit_code(status: &std::process::ExitStatus) -> i32 {
    #[cfg(unix)]
    {
        status
            .code()
            .unwrap_or_else(|| -status.signal().unwrap_or(1))
    }
    #[cfg(not(unix))]
    {
        status.code().unwrap_or(-1)
    }
}

/// Run `cmd` to completion with exactly the environment `env`, returning its
/// output whether or not it succeeded.
///
/// The environment is replaced wholesale rather than extended: the child sees
/// `env` and nothing else. The caller reads [`ProcResult::returncode`] itself,
/// so the bootstrap-env loader can distinguish a missing executable from a
/// failed script.
///
/// No timeout: a bootstrap script is trusted to finish, and its child is
/// reaped by `wait_with_output`.
pub fn run_with_env(
    cmd: &[String],
    cwd: Option<&Path>,
    env: &HashMap<String, String>,
) -> Result<ProcResult, ProcError> {
    if cmd.is_empty() {
        return Err(ProcError::EmptyCommand);
    }
    let child = command_for(cmd, cwd, env).spawn().map_err(ProcError::Io)?;
    let output = child.wait_with_output().map_err(ProcError::Io)?;
    Ok(ProcResult {
        returncode: exit_code(&output.status),
        stdout: output.stdout,
        stderr: output.stderr,
    })
}

/// Assemble a command with captured pipes, its own process group, and exactly
/// the supplied environment.
fn command_for(cmd: &[String], cwd: Option<&Path>, env: &HashMap<String, String>) -> Command {
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]);
    c.stdout(std::process::Stdio::piped());
    c.stderr(std::process::Stdio::piped());
    if let Some(dir) = cwd {
        c.current_dir(dir);
    }
    c.env_clear();
    c.envs(env);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        c.process_group(0);
    }
    c
}

struct CancelToken {
    pid: u32,
    disarmed: bool,
}

impl CancelToken {
    fn new(pid: u32) -> Self {
        CancelToken {
            pid,
            disarmed: false,
        }
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for CancelToken {
    fn drop(&mut self) {
        if !self.disarmed {
            #[cfg(unix)]
            unsafe {
                libc::killpg(self.pid as i32, libc::SIGKILL);
            }
        }
    }
}

type ShellPublication<'a, 'writer> = std::pin::Pin<
    Box<dyn std::future::Future<Output = &'a mut CommandStream<'writer>> + Send + 'a>,
>;

#[derive(Clone, Copy)]
struct ShellTimeout {
    seconds: f64,
    duration: Duration,
}

impl ShellTimeout {
    fn from_seconds(seconds: f64) -> Result<Self, ProcError> {
        let invalid = || ProcError::InvalidTimeout(seconds);
        let duration = Duration::try_from_secs_f64(seconds).map_err(|_| invalid())?;
        Ok(Self { seconds, duration })
    }
}

pub async fn run_shell_async<'a>(
    shell_cmd: &str,
    cwd: Option<&Path>,
    env: Option<&HashMap<String, String>>,
    timeout: Option<f64>,
    stream_writer: Option<&'a mut (dyn StreamWriter + 'a)>,
    line_tx: Option<mpsc::UnboundedSender<LineEvent>>,
) -> Result<ProcResult, ProcError> {
    if shell_cmd.is_empty() {
        return Err(ProcError::EmptyCommand);
    }
    let timeout = timeout.map(ShellTimeout::from_seconds).transpose()?;
    let mut stream = CommandStream::new(stream_writer);
    let result =
        run_shell_with_timeout(shell_cmd, cwd, env, timeout, Some(&mut stream), line_tx).await;
    command_log_result(stream.error, result)
}

async fn run_shell_with_timeout(
    shell_cmd: &str,
    cwd: Option<&Path>,
    env: Option<&HashMap<String, String>>,
    timeout: Option<ShellTimeout>,
    mut stream_writer: Option<&mut CommandStream<'_>>,
    line_tx: Option<mpsc::UnboundedSender<LineEvent>>,
) -> Result<ProcResult, ProcError> {
    let timeout_seconds = timeout.map(|t| t.seconds);

    let mut command = tokio::process::Command::new("bash");
    command.arg("-c");
    command.arg(shell_cmd);
    command.stdout(std::process::Stdio::piped());
    command.stderr(std::process::Stdio::piped());
    command.kill_on_drop(true);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.as_std_mut().process_group(0);
    }
    if let Some(dir) = cwd {
        command.current_dir(dir);
    }
    if let Some(e) = env {
        command.env_clear();
        command.envs(e.iter());
    }

    log::info!(
        "run_shell_async: starting pid=soon cwd={cwd:?} timeout={timeout_seconds:?}s cmd={:.200}",
        shell_cmd
    );

    let t0 = tokio::time::Instant::now();
    let (deadline, warning) = match timeout {
        Some(t) => {
            let deadline = t0
                .checked_add(t.duration)
                .ok_or(ProcError::InvalidTimeout(t.seconds))?;
            (Some(deadline), Some(t0 + t.duration.mul_f64(0.8)))
        }
        None => (None, None),
    };
    let mut child = command.spawn().map_err(ProcError::Io)?;
    let pid = child
        .id()
        .ok_or_else(|| ProcError::Io(io::Error::other("child process has no pid")))?;
    let mut cancel = CancelToken::new(pid);

    log::info!("run_shell_async: pid={pid} spawned");

    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();

    let mut stdout_buf = Vec::new();
    let mut stderr_buf = Vec::new();
    let mut stdout_line = Vec::new();
    let mut stderr_line = Vec::new();
    let mut out_open = true;
    let mut err_open = true;
    let mut status = None;
    let mut timed_out = false;
    let mut timeout_elapsed = 0.0;
    let mut ps_snapshot = String::new();
    let mut drain_deadline = None;
    let mut batch = stream_writer
        .as_ref()
        .filter(|stream| stream.is_usable())
        .map(|_| Vec::new());
    let mut publication: Option<ShellPublication<'_, '_>> = None;
    let mut warned = false;
    let mut heartbeat = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if drain_deadline.is_some_and(|d| tokio::time::Instant::now() >= d)
            || (status.is_some() && !out_open && !err_open)
        {
            break;
        }
        let mut out = [0u8; 4096];
        let mut err = [0u8; 4096];
        tokio::select! {
            writer = async { publication.as_mut().unwrap().as_mut().await }, if publication.is_some() => {
                publication = None;
                if writer.is_usable() {
                    stream_writer = Some(writer);
                } else {
                    batch = None;
                }
            }
            result = child.wait(), if status.is_none() => {
                status = Some(result.map_err(ProcError::Io)?);
                cancel.disarm();
                drain_deadline = Some(tokio::time::Instant::now() + Duration::from_secs(5));
            }
            result = stdout.read(&mut out), if out_open => {
                out_open = capture_shell_chunk(result, &out, &mut stdout_buf, &mut stdout_line, false, &line_tx, &mut batch);
            }
            result = stderr.read(&mut err), if err_open => {
                err_open = capture_shell_chunk(result, &err, &mut stderr_buf, &mut stderr_line, true, &line_tx, &mut batch);
            }
            _ = sleep_until_optional(deadline), if status.is_none() && !timed_out => {
                timed_out = true;
                timeout_elapsed = t0.elapsed().as_secs_f64();
                #[cfg(unix)]
                {
                    ps_snapshot = capture_process_tree(pid);
                    let text = format!("\n--- process tree at timeout ({timeout_elapsed:.1}s) ---\n{ps_snapshot}");
                    if let Some(batch) = batch.as_mut() {
                        batch.extend_from_slice(text.as_bytes());
                    }
                    unsafe { libc::killpg(pid as i32, libc::SIGKILL); }
                }
                let _ = child.kill().await;
                status = Some(child.wait().await.map_err(ProcError::Io)?);
                cancel.disarm();
                drain_deadline = Some(tokio::time::Instant::now() + Duration::from_secs(5));
            }
            _ = sleep_until_optional(drain_deadline) => { break; }
            _ = sleep_until_optional(warning), if !warned && status.is_none() => {
                warned = true;
                log::warn!("run_shell_async: pid={pid} approaching timeout ({:.1}s elapsed of {:.1}s)", t0.elapsed().as_secs_f64(), timeout_seconds.unwrap());
            }
            _ = tokio::time::sleep_until(heartbeat), if status.is_none() => {
                log::info!("run_shell_async: pid={pid} heartbeat elapsed={:.0}s", t0.elapsed().as_secs_f64());
                heartbeat = tokio::time::Instant::now() + Duration::from_secs(30);
            }
        }
        // Bound ready draining so hot pipes cannot monopolize supervision or publication.
        use futures::FutureExt;
        for _ in 0..32 {
            if status.is_none() {
                if let Some(exited) = child.try_wait().map_err(ProcError::Io)? {
                    status = Some(exited);
                    cancel.disarm();
                    drain_deadline = Some(tokio::time::Instant::now() + Duration::from_secs(5));
                }
                if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                    break;
                }
            }
            if drain_deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                break;
            }
            let mut ready = false;
            if out_open {
                if let Some(result) = stdout.read(&mut out).now_or_never() {
                    ready = true;
                    out_open = capture_shell_chunk(
                        result,
                        &out,
                        &mut stdout_buf,
                        &mut stdout_line,
                        false,
                        &line_tx,
                        &mut batch,
                    );
                }
            }
            if err_open {
                if let Some(result) = stderr.read(&mut err).now_or_never() {
                    ready = true;
                    err_open = capture_shell_chunk(
                        result,
                        &err,
                        &mut stderr_buf,
                        &mut stderr_line,
                        true,
                        &line_tx,
                        &mut batch,
                    );
                }
            }
            if !ready {
                break;
            }
        }
        if batch.as_ref().is_some_and(|b| !b.is_empty()) && publication.is_none() {
            if let Some(writer) = stream_writer.take() {
                let bytes = std::mem::take(batch.as_mut().unwrap());
                publication = Some(Box::pin(async move {
                    write_stream(writer, &bytes).await;
                    writer
                }));
            }
        }
    }
    drop(stdout);
    drop(stderr);
    // Inherited pipes can outlive the drain deadline without reaching EOF.
    emit_shell_tail(&mut stdout_line, false, &line_tx);
    emit_shell_tail(&mut stderr_line, true, &line_tx);
    if let Some(publishing) = publication {
        let writer = publishing.await;
        if writer.is_usable() {
            stream_writer = Some(writer);
        } else {
            batch = None;
        }
    }
    if let (Some(writer), Some(bytes)) = (stream_writer, batch) {
        if !bytes.is_empty() {
            write_stream(writer, &bytes).await;
        }
    }
    if timed_out {
        log::warn!(
            "run_shell_async: pid={pid} timed out after {:.2}s (timeout={}) stdout_so_far={} stderr_so_far={} ps={:.200}",
            timeout_elapsed,
            timeout_seconds.unwrap(),
            stdout_buf.len(),
            stderr_buf.len(),
            ps_snapshot.lines().collect::<Vec<_>>().join(" | "),
        );
        return Err(ProcError::TimeoutExpired(
            timeout_seconds.unwrap(),
            stdout_buf,
            stderr_buf,
        ));
    }
    let rc = exit_code(&status.unwrap());
    log::info!(
        "run_shell_async: pid={pid} done in {:.2}s rc={rc} stdout={} stderr={}",
        t0.elapsed().as_secs_f64(),
        stdout_buf.len(),
        stderr_buf.len()
    );
    Ok(ProcResult {
        returncode: rc,
        stdout: stdout_buf,
        stderr: stderr_buf,
    })
}

async fn sleep_until_optional(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(d).await,
        None => std::future::pending().await,
    }
}

struct CommandStream<'a> {
    writer: Option<&'a mut (dyn StreamWriter + 'a)>,
    error: Option<StateError>,
}

impl<'a> CommandStream<'a> {
    fn is_usable(&self) -> bool {
        self.writer.is_some() && self.error.is_none()
    }

    fn new(writer: Option<&'a mut (dyn StreamWriter + 'a)>) -> Self {
        Self {
            writer,
            error: None,
        }
    }
}

async fn write_stream(stream: &mut CommandStream<'_>, bytes: &[u8]) {
    if stream.error.is_some() {
        return;
    }
    if let Some(writer) = stream.writer.as_mut() {
        let result = match writer.write(bytes).await {
            Ok(()) => writer.flush().await,
            Err(error) => Err(error),
        };
        stream.error = result.err();
    }
}

fn command_log_result(
    error: Option<StateError>,
    result: Result<ProcResult, ProcError>,
) -> Result<ProcResult, ProcError> {
    let Some(source) = error else { return result };
    Err(ProcError::CommandLog {
        source,
        outcome: result.map_err(Box::new),
    })
}

fn emit_shell_tail(
    line: &mut Vec<u8>,
    is_stderr: bool,
    tx: &Option<mpsc::UnboundedSender<LineEvent>>,
) {
    if !line.is_empty() {
        if let Some(tx) = tx {
            let _ = tx.send(LineEvent {
                text: String::from_utf8_lossy(line).into_owned(),
                is_stderr,
            });
        }
        line.clear();
    }
}

#[allow(clippy::too_many_arguments)]
fn capture_shell_chunk(
    result: io::Result<usize>,
    chunk: &[u8],
    captured: &mut Vec<u8>,
    line: &mut Vec<u8>,
    is_stderr: bool,
    tx: &Option<mpsc::UnboundedSender<LineEvent>>,
    batch: &mut Option<Vec<u8>>,
) -> bool {
    let Ok(n) = result else {
        return false;
    };
    if n == 0 {
        emit_shell_tail(line, is_stderr, tx);
        return false;
    }
    captured.extend_from_slice(&chunk[..n]);
    if let Some(batch) = batch {
        batch.extend_from_slice(&chunk[..n]);
    }
    if let Some(tx) = tx {
        for &byte in &chunk[..n] {
            if byte == b'\n' {
                let _ = tx.send(LineEvent {
                    text: String::from_utf8_lossy(line).into_owned(),
                    is_stderr,
                });
                line.clear();
            } else {
                line.push(byte);
            }
        }
    }
    true
}

// ---------------------------------------------------------------------------
// Central command execution: header + instrumented script + footer
// ---------------------------------------------------------------------------

/// Return type for `run_logged_commands`.
#[derive(Debug)]
pub struct ShellResult {
    /// The combined, trimmed stdout+stderr stream (instrumented output).
    /// Useful for display, but not the first choice for failure reasons.
    pub output: String,
    /// Raw stderr text, trimmed: the stream where real failure reasons land,
    /// kept separate so callers can prefer it over the instrumented
    /// stdout noise in `output`.
    pub stderr: String,
    pub rc: i32,
}

/// Run a set of shell commands as a single instrumented script, streaming
/// stdout/stderr to the supplied stream writer with a header and footer.
///
/// Empty `cmds` is a no-op returning `ShellResult { output: "", rc: 0 }`.
/// Log failures are returned after the command finishes, without interrupting output.
#[allow(clippy::too_many_arguments)]
pub async fn run_logged_commands(
    log_name: &str,
    cmds: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    substitution_env: &HashMap<String, String>,
    timeout: Option<f64>,
    mut log_writer: Option<Box<dyn StreamWriter>>,
    line_tx: Option<mpsc::UnboundedSender<LineEvent>>,
) -> Result<ShellResult, ProcError> {
    if cmds.is_empty() {
        close_command_stream(log_writer.take())
            .await
            .map_err(|source| ProcError::CommandLog {
                source,
                outcome: Ok(ProcResult {
                    returncode: 0,
                    stdout: Vec::new(),
                    stderr: Vec::new(),
                }),
            })?;
        return Ok(ShellResult {
            output: String::new(),
            stderr: String::new(),
            rc: 0,
        });
    }

    let shell_timeout = match timeout.map(ShellTimeout::from_seconds).transpose() {
        Ok(timeout) => timeout,
        Err(error) => {
            return Err(match close_command_stream(log_writer.take()).await {
                Ok(()) => error,
                Err(source) => ProcError::CommandLog {
                    source,
                    outcome: Err(Box::new(error)),
                },
            });
        }
    };

    let t0 = Instant::now();

    let mut stream = CommandStream::new(
        log_writer
            .as_mut()
            .map(|writer| writer.as_mut() as &mut dyn StreamWriter),
    );
    if stream.writer.is_some() {
        write_log_header(
            &mut stream,
            log_name,
            cmds,
            cwd,
            env,
            substitution_env,
            timeout,
        )
        .await;
    }

    // Build instrumented script.
    let script = build_instrumented_script(cmds, substitution_env);

    // Run the script — streaming output goes through the same handle.
    let result = run_shell_with_timeout(
        &script,
        Some(cwd),
        Some(env),
        shell_timeout,
        Some(&mut stream),
        line_tx,
    )
    .await;

    let elapsed = t0.elapsed().as_secs_f64();
    let rc = result.as_ref().map(|r| r.returncode).unwrap_or(-1);
    write_log_footer(&mut stream, rc, elapsed).await;
    let error = stream.error;
    let close_error = close_command_stream(log_writer).await.err();

    match command_log_result(error.or(close_error), result) {
        Ok(r) => {
            let combined_output = format!(
                "{}{}",
                String::from_utf8_lossy(&r.stdout),
                String::from_utf8_lossy(&r.stderr),
            );
            let stderr = String::from_utf8_lossy(&r.stderr).trim().to_string();
            Ok(ShellResult {
                output: combined_output.trim().to_string(),
                stderr,
                rc: r.returncode,
            })
        }
        Err(e) => Err(e),
    }
}

async fn close_command_stream(writer: Option<Box<dyn StreamWriter>>) -> Result<(), StateError> {
    match writer {
        Some(writer) => writer.close().await,
        None => Ok(()),
    }
}

/// Write the log header: metadata, env vars, and command listing.
#[allow(clippy::too_many_arguments)]
async fn write_log_header(
    stream: &mut CommandStream<'_>,
    log_name: &str,
    cmds: &[String],
    cwd: &Path,
    env: &HashMap<String, String>,
    substitution_env: &HashMap<String, String>,
    timeout: Option<f64>,
) {
    let mut writer = Vec::new();
    let _ = writeln!(writer, "=== {log_name} ===");
    let _ = writeln!(writer, "cwd: {}", cwd.display());
    if let Some(t) = timeout {
        let _ = writeln!(writer, "timeout: {t}s");
    }
    let _ = writeln!(writer, "cmds: {}", cmds.len());

    // Environment (compact one-per-line).
    if !env.is_empty() {
        let _ = writeln!(writer, "env:");
        let mut keys: Vec<&String> = env.keys().collect();
        keys.sort();
        for k in keys {
            let val = if is_sensitive_env_key(k) {
                "[redacted]"
            } else {
                env[k].as_str()
            };
            let _ = writeln!(writer, "  {k}={}", val);
        }
    }

    // Substitution env.
    if !substitution_env.is_empty() {
        let _ = writeln!(writer, "substitution_env:");
        let mut keys: Vec<&String> = substitution_env.keys().collect();
        keys.sort();
        for k in keys {
            let val = if is_sensitive_env_key(k) {
                "[redacted]"
            } else {
                substitution_env[k].as_str()
            };
            let _ = writeln!(writer, "  {k}={}", val);
        }
    }

    // Commands: original + resolved.
    let _ = writeln!(writer, "commands:");
    for cmd in cmds {
        let _ = writeln!(writer, "  original: {cmd}");
        let resolved = resolve_cmd_for_log(cmd, substitution_env);
        let _ = writeln!(writer, "  resolved: {resolved}");
    }

    write_stream(stream, &writer).await;
}

/// Write the log footer with exit code and duration.
async fn write_log_footer(writer: &mut CommandStream<'_>, rc: i32, elapsed: f64) {
    let footer = format!("--- exit: {rc} (duration: {elapsed:.1}s) ---\n");
    write_stream(writer, footer.as_bytes()).await;
}

/// Returns true for environment variable names that commonly carry secrets.
fn is_sensitive_env_key(key: &str) -> bool {
    let upper = key.to_uppercase();
    upper.contains("TOKEN")
        || upper.contains("KEY")
        || upper.contains("SECRET")
        || upper.contains("PASSWORD")
        || upper.contains("PASSWD")
        || upper.contains("CREDENTIAL")
        || upper.contains("AUTH")
}

/// Resolve `${VAR}` references for display, redacting sensitive env values.
/// Non-sensitive values are shown verbatim; unknown variables are left as-is.
fn resolve_cmd_for_log(s: &str, env: &HashMap<String, String>) -> String {
    let mut result = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(dollar) = rest.find("${") {
        result.push_str(&rest[..dollar]);
        rest = &rest[dollar + 2..];
        let close = rest.find('}');
        match close {
            Some(end) => {
                let var = &rest[..end];
                if let Some(val) = env.get(var) {
                    result.push_str(if is_sensitive_env_key(var) {
                        "[redacted]"
                    } else {
                        val
                    });
                } else {
                    result.push_str("${");
                    result.push_str(&rest[..end + 1]);
                }
                rest = &rest[end + 1..];
            }
            None => {
                result.push_str("${");
                break;
            }
        }
    }
    result.push_str(rest);
    result
}

/// Build a single bash script that executes every command in `cmds` within one
/// shell session, preserving shell state (variables, `cd`, functions, `umask`,
/// etc.) across command boundaries. Each command is wrapped with `printf`
/// header/footer markers so the stream log shows which command produced which
/// output and which command failed or timed out.
///
/// Uses the resolved, redacted form only in `printf` markers for logging;
/// executes the original `cmd` so `${GREMLINS_*}` vars are expanded by Bash
/// from the environment rather than interpolated inline.
///
/// The script stops on the first non-zero exit (mirroring `&&` semantics).
fn build_instrumented_script(
    cmds: &[String],
    substitution_env: &HashMap<String, String>,
) -> String {
    let total = cmds.len();
    let mut script = String::with_capacity(cmds.iter().map(|c| c.len() + 80).sum());
    script.push_str("set +e\n");
    for (i, cmd) in cmds.iter().enumerate() {
        let resolved = resolve_cmd_for_log(cmd, substitution_env);
        let escaped = resolved.replace('\'', "'\\''");
        script.push_str(&format!(
            "printf -- '\\n--- cmd {i1}/{total}: %s ---\\n' '{escaped}'\n",
            i1 = i + 1,
        ));
        script.push_str(cmd);
        script.push('\n');
        script.push_str(&format!(
            "_rc=$?\nprintf -- '--- cmd {i1}/{total} exit: %d ---\\n' \"$_rc\"\n",
            i1 = i + 1,
        ));
        script.push_str("if [ \"$_rc\" -ne 0 ]; then exit \"$_rc\"; fi\n");
    }
    script
}

/// Capture a human-readable snapshot of the process tree rooted at `pid`
/// (process group leader). Runs `ps` to show pid, ppid, state, %cpu, rss,
/// elapsed time, and command for every process in the group.
///
/// Uses `pgrep -g` to enumerate process-group members because `ps -g`
/// selects by session on Linux/procps, not by process group (BSD `ps -g`
/// semantics differ).
#[cfg(unix)]
fn capture_process_tree(pid: u32) -> String {
    use std::process::Command;
    let pgid = pid as i32;

    // Enumerate PIDs in the process group.
    let pids = match Command::new("pgrep")
        .args(["-g", &pgid.to_string()])
        .output()
    {
        Ok(out) if !out.stdout.is_empty() => {
            String::from_utf8_lossy(&out.stdout).replace('\n', ",")
        }
        _ => return format!("(pgrep -g {pgid}: no processes or pgrep unavailable)"),
    };
    let pids = pids.trim_end_matches(',');

    match Command::new("ps")
        .args(["-o", "pid,ppid,state,pcpu,rss,etime,command", "-p", pids])
        .output()
    {
        Ok(out) => {
            let stdout = String::from_utf8_lossy(&out.stdout).to_string();
            if out.status.success() {
                stdout
            } else {
                format!(
                    "ps failed (exit {}): {}",
                    out.status.code().unwrap_or(-1),
                    String::from_utf8_lossy(&out.stderr).trim(),
                )
            }
        }
        Err(e) => format!("ps failed: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_run_with_env_replaces_environment() {
        // `env` prints exactly the environment it was handed, so it shows us
        // what the child really saw. Only `FOO` is passed, and the (typically
        // much larger) parent environment must not leak in alongside it —
        // unlike a shell, `env` invents no variables of its own to confuse the
        // comparison.
        let r = run_with_env(
            &["env".to_string()],
            None,
            &HashMap::from([("FOO".to_string(), "bar".to_string())]),
        )
        .unwrap();
        assert_eq!(r.returncode, 0);
        assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), "FOO=bar");
    }

    #[test]
    fn test_run_with_env_missing_command() {
        let err = run_with_env(
            &["_nonexistent_command_xyzzy_".to_string()],
            None,
            &HashMap::new(),
        )
        .unwrap_err();
        match err {
            ProcError::Io(e) => assert_eq!(e.kind(), io::ErrorKind::NotFound),
            _ => panic!("expected Io error, got {err}"),
        }
    }

    #[test]
    fn test_run_with_env_empty_cmd() {
        let err = run_with_env(&[], None, &HashMap::new()).unwrap_err();
        match err {
            ProcError::EmptyCommand => {}
            _ => panic!("expected EmptyCommand, got {err}"),
        }
    }

    // -- run_shell_async tests --

    #[tokio::test]
    async fn test_run_shell_async_success() {
        let r = run_shell_async("true", None, None, None, None, None)
            .await
            .unwrap();
        assert_eq!(r.returncode, 0);
    }

    #[tokio::test]
    async fn test_run_shell_async_captures_stdout() {
        let r = run_shell_async("echo hello", None, None, None, None, None)
            .await
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), "hello");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_run_shell_async_timeout_kills_grandchildren() {
        let dir = tempfile::tempdir().unwrap();
        let err = run_shell_async(
            "bash -c 'echo $$ > grandchild.pid; exec sleep 60' & wait",
            Some(dir.path()),
            None,
            Some(1.0),
            None,
            None,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ProcError::TimeoutExpired(..)));
        let pid: i32 = std::fs::read_to_string(dir.path().join("grandchild.pid"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if unsafe { libc::kill(pid, 0) } == -1 {
                assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::ESRCH));
                break;
            }
            if Instant::now() >= deadline {
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                }
                panic!("grandchild {pid} survived the timeout");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn test_logged_commands_redact_displayed_secrets() {
        use crate::executor::tool_streams::ProcessStreamFixture;
        let dir = tempfile::tempdir().unwrap();
        let store = ProcessStreamFixture::new(&dir);
        let env = HashMap::from([
            ("GREMLINS_API_TOKEN".into(), "private-token-value".into()),
            ("GREMLINS_NAME".into(), "visible-name".into()),
        ]);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let result = run_logged_commands(
            "redaction",
            &["echo ${GREMLINS_API_TOKEN} ${GREMLINS_NAME}".into()],
            dir.path(),
            &env,
            &env,
            None,
            Some(store.append().await.unwrap()),
            Some(tx),
        )
        .await
        .unwrap();
        assert_eq!(result.rc, 0);
        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event.text);
        }
        let log = store.text().await;
        assert!(log.contains("resolved: echo [redacted] visible-name"));
        for text in [log, result.output, events.join("\n")] {
            assert!(text.contains("--- cmd 1/1: echo [redacted] visible-name ---"));
            assert!(text.contains("private-token-value visible-name\n"));
            assert_eq!(text.matches("private-token-value").count(), 1);
        }
    }

    #[tokio::test]
    async fn test_run_shell_async_with_env() {
        let r = run_shell_async(
            "echo $FOO",
            None,
            Some(&HashMap::from([("FOO".to_string(), "bar".to_string())])),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), "bar");
    }

    #[tokio::test]
    async fn test_run_shell_async_empty_cmd() {
        let err = run_shell_async("", None, None, None, None, None)
            .await
            .unwrap_err();
        match err {
            ProcError::EmptyCommand => {}
            _ => panic!("expected EmptyCommand, got {err}"),
        }
    }

    #[tokio::test]
    async fn test_run_shell_async_stream_to_file() {
        use crate::executor::tool_streams::ProcessStreamFixture;
        let dir = tempfile::tempdir().unwrap();
        let store = ProcessStreamFixture::new(&dir);
        let mut writer = store.append().await.unwrap();
        let handle = tokio::spawn(async move {
            let result = run_shell_async(
                "echo marker1 && sleep 2 && echo marker2",
                None,
                None,
                None,
                Some(writer.as_mut()),
                None,
            )
            .await
            .unwrap();
            writer.close().await.unwrap();
            result
        });

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let contents = store.text().await;
                if contents.contains("marker1") {
                    assert!(!contents.contains("marker2"));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("marker1 was not published during execution");
        assert_eq!(handle.await.unwrap().returncode, 0);
        let written = store.text().await;
        assert!(written.contains("marker1"));
        assert!(written.contains("marker2"));
    }

    #[tokio::test]
    async fn test_dropped_logged_command_drain_and_reopen() {
        use crate::executor::tool_streams::ProcessStreamFixture;
        let dir = tempfile::tempdir().unwrap();
        let store = ProcessStreamFixture::new(&dir);
        let writer = store.append().await.unwrap();
        let cwd = dir.path().to_path_buf();
        let handle = tokio::spawn(async move {
            run_logged_commands(
                "cancel",
                &["printf 'published\\n'; sleep 1; echo late".into()],
                &cwd,
                &HashMap::new(),
                &HashMap::new(),
                None,
                Some(writer),
                None,
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if store.text().await.ends_with("published\n") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("command output was not flushed");
        handle.abort();
        assert!(handle.await.unwrap_err().is_cancelled());
        store.drain_writers().await;
        let before = store.text().await;
        assert!(!before.contains("--- exit:"));
        let mut reopened = store.append().await.unwrap();
        reopened.write(b"sentinel\n").await.unwrap();
        reopened.close().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        store.drain_writers().await;
        assert_eq!(store.text().await, format!("{before}sentinel\n"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_child_holding_stdout_drain_partial_and_reopen() {
        use crate::executor::tool_streams::ProcessStreamFixture;
        let dir = tempfile::tempdir().unwrap();
        let store = ProcessStreamFixture::new(&dir);
        let writer = store.append().await.unwrap();
        // The background child inherits both pipes after its parent exits.
        // Record its late attempt independently of the now-closed stdout pipe.
        let (tx, mut rx) = mpsc::unbounded_channel();
        // Exit before the instrumented script prints its newline-terminated footer.
        let cmd = "printf 'partial-out'; printf 'partial-err' >&2; (sleep 6; touch late-attempt; echo late-output; echo late-error >&2) & exit 0";
        let started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(9),
            run_logged_commands(
                "drain",
                &[cmd.into()],
                dir.path(),
                &HashMap::new(),
                &HashMap::new(),
                None,
                Some(writer),
                Some(tx),
            ),
        )
        .await
        .expect("pipe drain did not finish")
        .unwrap();
        assert_eq!(result.rc, 0);
        assert!(result.output.ends_with("partial-outpartial-err"));
        let mut tails = Vec::new();
        while let Ok(event) = rx.try_recv() {
            if event.text.starts_with("partial-") {
                tails.push((event.is_stderr, event.text));
            }
        }
        tails.sort();
        assert_eq!(
            tails,
            [
                (false, "partial-out".to_string()),
                (true, "partial-err".to_string())
            ]
        );
        assert_eq!(result.stderr, "partial-err");
        assert!(started.elapsed() >= Duration::from_secs(5));
        assert!(!dir.path().join("late-attempt").exists());
        store.drain_writers().await;
        let before = store.text().await;
        let output = before.replace(cmd, "");
        assert!(output.contains("partial-out"));
        assert!(output.contains("partial-err"));
        assert!(before.ends_with("s) ---\n"));
        assert!(before.contains("--- exit: 0 (duration:"));
        let mut reopened = store.append().await.unwrap();
        reopened.write(b"sentinel\n").await.unwrap();
        reopened.close().await.unwrap();
        tokio::time::timeout(Duration::from_secs(4), async {
            while !dir.path().join("late-attempt").exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("background child did not attempt late output");
        tokio::time::sleep(Duration::from_millis(100)).await;
        store.drain_writers().await;
        assert_eq!(store.text().await, format!("{before}sentinel\n"));
    }

    struct FailingStreamWriter {
        failed: bool,
    }

    #[async_trait::async_trait]
    impl StreamWriter for FailingStreamWriter {
        async fn write(&mut self, _: &[u8]) -> Result<(), StateError> {
            assert!(!self.failed, "failed writes must not be retried");
            self.failed = true;
            Err(StateError::Other("command log unavailable".into()))
        }

        async fn flush(&mut self) -> Result<(), StateError> {
            Ok(())
        }

        async fn sync(&mut self) -> Result<(), StateError> {
            Ok(())
        }

        async fn close(self: Box<Self>) -> Result<(), StateError> {
            Err(StateError::Other("later close error".into()))
        }
    }

    #[tokio::test]
    async fn test_logged_commands_preserve_output_after_log_failure() {
        let dir = tempfile::tempdir().unwrap();
        let error = run_logged_commands(
            "failed-log",
            &["echo still-running; echo still-error >&2".into()],
            dir.path(),
            &HashMap::new(),
            &HashMap::new(),
            None,
            Some(Box::new(FailingStreamWriter { failed: false })),
            None,
        )
        .await
        .unwrap_err();
        let ProcError::CommandLog {
            source,
            outcome:
                Ok(ProcResult {
                    returncode,
                    stdout,
                    stderr,
                }),
        } = error
        else {
            panic!("expected command log failure");
        };
        assert_eq!(source.to_string(), "command log unavailable");
        assert_eq!(returncode, 0);
        assert!(String::from_utf8_lossy(&stdout).contains("still-running\n"));
        assert_eq!(stderr, b"still-error\n");
    }

    struct GatedStreamWriter {
        pending: Vec<u8>,
        batches: Vec<Vec<u8>>,
        gate: Option<tokio::sync::oneshot::Sender<()>>,
        emitted: tokio::sync::oneshot::Receiver<()>,
    }

    #[async_trait::async_trait]
    impl StreamWriter for GatedStreamWriter {
        async fn write(
            &mut self,
            bytes: &[u8],
        ) -> Result<(), crate::executor::state::contracts::StateError> {
            self.pending.extend_from_slice(bytes);
            Ok(())
        }

        async fn flush(&mut self) -> Result<(), crate::executor::state::contracts::StateError> {
            self.batches.push(std::mem::take(&mut self.pending));
            if let Some(gate) = self.gate.take() {
                gate.send(()).unwrap();
                (&mut self.emitted).await.unwrap();
            }
            Ok(())
        }

        async fn sync(&mut self) -> Result<(), crate::executor::state::contracts::StateError> {
            self.flush().await
        }

        async fn close(
            self: Box<Self>,
        ) -> Result<(), crate::executor::state::contracts::StateError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_output_during_flush_is_published_in_next_batch() {
        let dir = tempfile::tempdir().unwrap();
        let gate_path = dir.path().join("allow-second");
        let (line_tx, mut line_rx) = mpsc::unbounded_channel::<LineEvent>();
        let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
        let (emitted_tx, emitted_rx) = tokio::sync::oneshot::channel();
        let mut writer = GatedStreamWriter {
            pending: Vec::new(),
            batches: Vec::new(),
            gate: Some(gate_tx),
            emitted: emitted_rx,
        };
        let script = "echo first; while [ ! -f allow-second ]; do sleep 0.01; done; echo second";
        let coordinator = async {
            gate_rx.await.unwrap();
            tokio::fs::write(gate_path, b"").await.unwrap();
            let first = line_rx.recv().await.unwrap();
            assert!(!first.is_stderr);
            assert_eq!(first.text, "first");
            let second = line_rx.recv().await.unwrap();
            assert!(!second.is_stderr);
            assert_eq!(second.text, "second");
            emitted_tx.send(()).unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                run_shell_async(
                    script,
                    Some(dir.path()),
                    None,
                    None,
                    Some(&mut writer),
                    Some(line_tx)
                ),
                coordinator,
            )
        })
        .await
        .expect("flush handshake deadlocked");
        let result = result.unwrap();
        assert_eq!(result.returncode, 0);
        assert_eq!(result.stdout, b"first\nsecond\n");
        assert_eq!(
            writer.batches,
            vec![b"first\n".to_vec(), b"second\n".to_vec()]
        );
    }
}
