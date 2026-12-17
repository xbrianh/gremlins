// Process execution: synchronous and async runners, and the child-process
// plumbing the parallel stage is built on.
//
// Nothing here decides *where* a child's relayed output goes. The pumps write
// through `Sink`, and the caller supplies the sink — the extension binds it to
// Python's `sys.stdout`, so redirection and capture still work.

use std::collections::HashMap;
use std::io;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use tokio::io::AsyncReadExt;

use crate::executor::state::contracts::StreamWriter;

#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;

/// Return type for `run`.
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

/// Error type for `run`.
#[derive(Debug)]
pub enum ProcError {
    CalledProcessError(i32, Vec<u8>, Vec<u8>),
    TimeoutExpired(f64, Vec<u8>, Vec<u8>),
    Io(io::Error),
    EmptyCommand,
    InvalidTimeout(f64),
}

impl std::fmt::Display for ProcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProcError::CalledProcessError(rc, _, _) => {
                write!(f, "Command returned non-zero exit status {rc}")
            }
            ProcError::TimeoutExpired(timeout, _, _) => {
                write!(f, "Command timed out after {timeout}s")
            }
            ProcError::Io(e) => e.fmt(f),
            ProcError::EmptyCommand => write!(f, "empty command"),
            ProcError::InvalidTimeout(t) => {
                write!(f, "timeout must be a finite non-negative number, got {t}")
            }
        }
    }
}

impl std::error::Error for ProcError {}

/// The Python-style returncode for a finished process: its exit code, or the
/// negated signal number when a signal killed it. Mirrors
/// `asyncio.subprocess.Process.returncode`, which the parallel supervisor
/// relies on to name a signal-terminated child.
pub fn exit_code(status: &std::process::ExitStatus) -> i32 {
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

pub fn run_or_raise(cmd: &[String], cwd: Option<&Path>) -> Result<String, ProcError> {
    let r = run(cmd, cwd, true, None)?;
    Ok(String::from_utf8_lossy(&r.stdout).trim().to_string())
}

pub fn run_quiet(cmd: &[String], cwd: Option<&Path>) -> Result<ProcResult, ProcError> {
    if cmd.is_empty() {
        return Err(ProcError::EmptyCommand);
    }
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]);
    c.stdout(std::process::Stdio::null());
    c.stderr(std::process::Stdio::null());
    if let Some(dir) = cwd {
        c.current_dir(dir);
    }
    let status = c.status().map_err(ProcError::Io)?;
    Ok(ProcResult {
        returncode: exit_code(&status),
        stdout: Vec::new(),
        stderr: Vec::new(),
    })
}

pub fn run_ok(cmd: &[String], cwd: Option<&Path>) -> Result<bool, io::Error> {
    if cmd.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty command"));
    }
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]);
    c.stdout(std::process::Stdio::null());
    c.stderr(std::process::Stdio::null());
    if let Some(dir) = cwd {
        c.current_dir(dir);
    }
    let status = c.status()?;
    Ok(status.success())
}

pub fn run(
    cmd: &[String],
    cwd: Option<&Path>,
    check: bool,
    timeout: Option<f64>,
) -> Result<ProcResult, ProcError> {
    if cmd.is_empty() {
        return Err(ProcError::EmptyCommand);
    }
    if let Some(t) = timeout {
        if !t.is_finite() || t < 0.0 {
            return Err(ProcError::InvalidTimeout(t));
        }
    }
    let mut child = command_for(cmd, cwd, None).spawn().map_err(ProcError::Io)?;

    let output = match timeout {
        Some(t) => run_with_timeout(&mut child, t)?,
        None => {
            let output = child.wait_with_output().map_err(ProcError::Io)?;
            ProcResult {
                returncode: exit_code(&output.status),
                stdout: output.stdout,
                stderr: output.stderr,
            }
        }
    };

    if check && output.returncode != 0 {
        return Err(ProcError::CalledProcessError(
            output.returncode,
            output.stdout,
            output.stderr,
        ));
    }
    Ok(output)
}

/// Run `cmd` to completion with exactly the environment `env`, returning its
/// output whether or not it succeeded.
///
/// The environment is replaced wholesale rather than extended, mirroring
/// Python's `subprocess.run(..., env=...)`: the child sees `env` and nothing
/// else. `check` semantics do not apply here — the caller reads
/// [`ProcResult::returncode`] itself, which is how the bootstrap-env loader
/// distinguishes "bash is missing" from "the script failed".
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
    let child = command_for(cmd, cwd, Some(env))
        .spawn()
        .map_err(ProcError::Io)?;
    let output = child.wait_with_output().map_err(ProcError::Io)?;
    Ok(ProcResult {
        returncode: exit_code(&output.status),
        stdout: output.stdout,
        stderr: output.stderr,
    })
}

/// Assemble the command the synchronous runners spawn: pipes captured, in its
/// own process group, optionally with a replaced environment.
///
/// `env: None` inherits this process's environment — the behavior [`run`]
/// relies on — while `env: Some(..)` gives the child that environment alone.
fn command_for(
    cmd: &[String],
    cwd: Option<&Path>,
    env: Option<&HashMap<String, String>>,
) -> Command {
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]);
    c.stdout(std::process::Stdio::piped());
    c.stderr(std::process::Stdio::piped());
    if let Some(dir) = cwd {
        c.current_dir(dir);
    }
    if let Some(env) = env {
        c.env_clear();
        c.envs(env);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        c.process_group(0);
    }
    c
}

fn run_with_timeout(
    child: &mut std::process::Child,
    timeout_s: f64,
) -> Result<ProcResult, ProcError> {
    let deadline = Instant::now() + Duration::from_secs_f64(timeout_s);

    // Take pipes and read them in concurrent threads so the child won't
    // deadlock by filling the pipe buffer while we wait.
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    let stdout_handle = stdout.map(|mut out| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = out.read_to_end(&mut buf);
            buf
        })
    });

    let stderr_handle = stderr.map(|mut err| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = err.read_to_end(&mut buf);
            buf
        })
    });

    let status = loop {
        match child.try_wait().map_err(ProcError::Io)? {
            Some(status) => break Some(status),
            None => {
                if Instant::now() >= deadline {
                    break None;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    };

    match status {
        Some(status) => {
            // Child exited normally; collect buffered output.
            let stdout_buf = stdout_handle
                .map(|h| h.join().unwrap_or_default())
                .unwrap_or_default();
            let stderr_buf = stderr_handle
                .map(|h| h.join().unwrap_or_default())
                .unwrap_or_default();
            Ok(ProcResult {
                returncode: exit_code(&status),
                stdout: stdout_buf,
                stderr: stderr_buf,
            })
        }
        None => {
            // Kill the whole process group so descendants can't keep pipes open.
            #[cfg(unix)]
            unsafe {
                libc::killpg(child.id() as i32, libc::SIGKILL);
            }
            let _ = child.kill();
            let _ = child.wait();

            let stdout_buf = stdout_handle
                .map(|h| h.join().unwrap_or_default())
                .unwrap_or_default();
            let stderr_buf = stderr_handle
                .map(|h| h.join().unwrap_or_default())
                .unwrap_or_default();
            Err(ProcError::TimeoutExpired(timeout_s, stdout_buf, stderr_buf))
        }
    }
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

pub async fn run_ok_async(cmd: &[String], cwd: Option<&Path>) -> Result<bool, io::Error> {
    if cmd.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty command"));
    }
    let mut c = tokio::process::Command::new(&cmd[0]);
    c.args(&cmd[1..]);
    c.stdout(std::process::Stdio::null());
    c.stderr(std::process::Stdio::null());
    c.kill_on_drop(true);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        c.as_std_mut().process_group(0);
    }
    if let Some(dir) = cwd {
        c.current_dir(dir);
    }
    let status = c.status().await?;
    Ok(status.success())
}

pub async fn run_async(
    cmd: &[String],
    cwd: Option<&Path>,
    check: bool,
    timeout: Option<f64>,
    _text: bool,
    env: Option<&HashMap<String, String>>,
) -> Result<ProcResult, ProcError> {
    if cmd.is_empty() {
        return Err(ProcError::EmptyCommand);
    }
    if let Some(t) = timeout {
        if !t.is_finite() || t < 0.0 || t > Duration::MAX.as_secs_f64() {
            return Err(ProcError::InvalidTimeout(t));
        }
    }

    let mut command = tokio::process::Command::new(&cmd[0]);
    command.args(&cmd[1..]);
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

    let mut child = command.spawn().map_err(ProcError::Io)?;
    let pid = child
        .id()
        .ok_or_else(|| ProcError::Io(io::Error::other("child process has no pid")))?;
    let mut cancel = CancelToken::new(pid);

    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();

    let stdout_handle = tokio::spawn(async move {
        let mut buf = Vec::new();
        let _ = stdout.read_to_end(&mut buf).await;
        buf
    });

    let stderr_handle = tokio::spawn(async move {
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf).await;
        buf
    });

    let wait_result = match timeout {
        Some(t) => match tokio::time::timeout(Duration::from_secs_f64(t), child.wait()).await {
            Ok(result) => result.map_err(ProcError::Io),
            Err(_elapsed) => {
                #[cfg(unix)]
                unsafe {
                    libc::killpg(pid as i32, libc::SIGKILL);
                }
                let _ = child.kill().await;
                let _ = child.wait().await;

                let drain = async {
                    let stdout_buf = stdout_handle.await.unwrap_or_default();
                    let stderr_buf = stderr_handle.await.unwrap_or_default();
                    (stdout_buf, stderr_buf)
                };
                let (stdout_buf, stderr_buf): (Vec<u8>, Vec<u8>) =
                    tokio::time::timeout(Duration::from_secs(5), drain)
                        .await
                        .unwrap_or_default();
                cancel.disarm();
                return Err(ProcError::TimeoutExpired(t, stdout_buf, stderr_buf));
            }
        },
        None => child.wait().await.map_err(ProcError::Io),
    };

    let status = wait_result?;
    cancel.disarm();

    let drain = async {
        let stdout_buf = stdout_handle.await.unwrap_or_default();
        let stderr_buf = stderr_handle.await.unwrap_or_default();
        (stdout_buf, stderr_buf)
    };
    let (stdout_buf, stderr_buf): (Vec<u8>, Vec<u8>) =
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .unwrap_or_default();

    let rc = exit_code(&status);
    let result = ProcResult {
        returncode: rc,
        stdout: stdout_buf,
        stderr: stderr_buf,
    };

    if check && rc != 0 {
        Err(ProcError::CalledProcessError(
            rc,
            result.stdout,
            result.stderr,
        ))
    } else {
        Ok(result)
    }
}

type ShellPublication<'a, 'writer> = std::pin::Pin<
    Box<dyn std::future::Future<Output = &'a mut (dyn StreamWriter + 'writer)> + Send + 'a>,
>;

pub async fn run_shell_async(
    shell_cmd: &str,
    cwd: Option<&Path>,
    env: Option<&HashMap<String, String>>,
    timeout: Option<f64>,
    mut stream_writer: Option<&mut (dyn StreamWriter + '_)>,
    line_tx: Option<mpsc::UnboundedSender<LineEvent>>,
) -> Result<ProcResult, ProcError> {
    if shell_cmd.is_empty() {
        return Err(ProcError::EmptyCommand);
    }
    let now = tokio::time::Instant::now();
    let (deadline, warning) = match timeout {
        Some(t) => {
            let invalid = || ProcError::InvalidTimeout(t);
            let duration = Duration::try_from_secs_f64(t).map_err(|_| invalid())?;
            let warning = Duration::try_from_secs_f64(t * 0.8).map_err(|_| invalid())?;
            (
                Some(now.checked_add(duration).ok_or_else(invalid)?),
                Some(now.checked_add(warning).ok_or_else(invalid)?),
            )
        }
        None => (None, None),
    };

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

    let t0 = Instant::now();
    log::info!(
        "run_shell_async: starting pid=soon cwd={cwd:?} timeout={timeout:?}s cmd={:.200}",
        shell_cmd
    );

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
    let mut batch = stream_writer.as_ref().map(|_| Vec::new());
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
                stream_writer = Some(writer);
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
                log::warn!("run_shell_async: pid={pid} approaching timeout ({:.1}s elapsed of {:.1}s)", t0.elapsed().as_secs_f64(), timeout.unwrap());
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
        stream_writer = Some(publishing.await);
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
            timeout.unwrap(),
            stdout_buf.len(),
            stderr_buf.len(),
            ps_snapshot.lines().collect::<Vec<_>>().join(" | "),
        );
        return Err(ProcError::TimeoutExpired(
            timeout.unwrap(),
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

async fn write_stream(writer: &mut dyn StreamWriter, bytes: &[u8]) {
    let _ = writer.write(bytes).await;
    let _ = writer.flush().await;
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
/// Header and footer writes are best-effort: a failed write logs a warning
/// and the command still runs.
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
        close_command_stream(log_writer.take()).await;
        return Ok(ShellResult {
            output: String::new(),
            stderr: String::new(),
            rc: 0,
        });
    }

    if let Some(t) = timeout {
        if !t.is_finite() || t < 0.0 || t > Duration::MAX.as_secs_f64() {
            close_command_stream(log_writer.take()).await;
            return Err(ProcError::InvalidTimeout(t));
        }
    }

    let t0 = Instant::now();

    if let Some(writer) = log_writer.as_mut() {
        write_log_header(
            writer.as_mut(),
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
    let result = run_shell_async(
        &script,
        Some(cwd),
        Some(env),
        timeout,
        log_writer
            .as_mut()
            .map(|writer| writer.as_mut() as &mut dyn StreamWriter),
        line_tx,
    )
    .await;

    let elapsed = t0.elapsed().as_secs_f64();
    if let Some(mut writer) = log_writer {
        let rc = result.as_ref().map(|r| r.returncode).unwrap_or(-1);
        write_log_footer(writer.as_mut(), rc, elapsed).await;
        let _ = writer.close().await;
    }

    match result {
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

async fn close_command_stream(writer: Option<Box<dyn StreamWriter>>) {
    if let Some(writer) = writer {
        let _ = writer.close().await;
    }
}

/// Write the log header: metadata, env vars, and command listing.
#[allow(clippy::too_many_arguments)]
async fn write_log_header(
    stream: &mut dyn StreamWriter,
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
async fn write_log_footer(writer: &mut dyn StreamWriter, rc: i32, elapsed: f64) {
    let footer = format!("--- exit: {rc} (duration: {elapsed:.1}s) ---\n");
    write_stream(writer, footer.as_bytes()).await;
}

/// Sanitize a name for use as a log filename component.
///
/// Replaces path separators, `..`, and other dangerous characters with `_`.
/// The result is safe to embed in a file path without escaping the parent
/// directory.
pub(crate) fn sanitize_log_filename(name: &str) -> String {
    name.chars()
        .map(|c| match c {
            '/' | '\\' | '\0' => '_',
            _ if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' => c,
            _ => '_',
        })
        .collect::<String>()
        .replace("..", "__")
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

/// Resolve `${VAR}` references in `s` using the substitution env.
/// `${GREMLINS_FOO}` → the value of `GREMLINS_FOO` in the env map;
/// unknown variables are left as-is.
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
                    result.push_str(val);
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
/// Uses the resolved (substituted) form only in `printf` markers for logging;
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

/// How often the teardown helpers poll a process for its exit.
#[cfg(unix)]
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Poll whether a process with the given PID is still alive, without reaping it.
/// Uses `kill(pid, 0)` which returns 0 if the process exists.
/// Returns `true` if the process is still alive after `timeout`, `false` if it has exited.
#[cfg(unix)]
async fn poll_process_alive(pid: i32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        // SAFETY: kill(pid, 0) is safe; only checks existence, sends no signal.
        let alive = unsafe { libc::kill(pid, 0) == 0 };
        if !alive {
            return false;
        }
        if Instant::now() >= deadline {
            return true; // still alive after timeout
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// Grace a terminated child gets to exit on SIGTERM before the SIGKILL.
pub const TERMINATE_GRACE: Duration = Duration::from_secs(10);

/// Grace a SIGKILLed child gets to be reaped before the caller gives up.
pub const TERMINATE_KILL_GRACE: Duration = Duration::from_millis(500);

/// Send SIGTERM → wait grace_s → SIGKILL. Cancellation-safe: the kill sequence
/// runs in a detached tokio task so it completes even if the caller drops the future.
#[cfg(unix)]
pub async fn terminate_with_grace(pid: u32, grace_s: f64) {
    if pid > i32::MAX as u32 || !grace_s.is_finite() || grace_s < 0.0 {
        return;
    }
    let pid_i32 = pid as i32;
    let grace = Duration::from_secs_f64(grace_s);

    let handle = tokio::spawn(async move {
        // Send SIGTERM to the specific PID only (not the process group).
        let ret = unsafe { libc::kill(pid_i32, libc::SIGTERM) };
        if ret != 0 {
            // ESRCH (process already dead) or EPERM — nothing to do.
            return;
        }

        // Wait for the grace period without reaping the child — the caller
        // (e.g. a `Child` handle) will reap it via `waitpid`.
        if poll_process_alive(pid_i32, grace).await {
            // Grace period expired; escalate to SIGKILL.
            unsafe {
                libc::kill(pid_i32, libc::SIGKILL);
            }
            // Give the kernel a moment to deliver the signal (again, no reap).
            let _ = poll_process_alive(pid_i32, Duration::from_millis(500)).await;
        }
    });

    // Await the spawned task — if the caller is cancelled, the spawned task
    // continues running independently.
    let _ = handle.await;
}

/// No-op stub for non-Unix platforms.
#[cfg(not(unix))]
pub async fn terminate_with_grace(_pid: u32, _grace_s: f64) {}

/// Blocking variant of [`terminate_with_grace`] for synchronous contexts (such
/// as a `Drop` impl) where no async runtime is available.
///
/// It sends SIGTERM to the specific PID, waits `grace_s` for the process to
/// exit, then escalates to SIGKILL. It never touches an event loop, so it is
/// safe to call from a thread that does not own the process's asyncio loop.
#[cfg(unix)]
pub fn terminate_with_grace_blocking(pid: u32, grace_s: f64) {
    if pid > i32::MAX as u32 || !grace_s.is_finite() || grace_s < 0.0 {
        return;
    }
    let pid_i32 = pid as i32;
    // SAFETY: kill(pid, SIGTERM) is safe; it targets a single PID.
    if unsafe { libc::kill(pid_i32, libc::SIGTERM) } != 0 {
        // ESRCH (already dead) or EPERM — nothing to do.
        return;
    }
    let deadline = Instant::now() + Duration::from_secs_f64(grace_s);
    loop {
        // SAFETY: kill(pid, 0) only probes for existence.
        if unsafe { libc::kill(pid_i32, 0) } != 0 {
            return;
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(POLL_INTERVAL);
    }
    // Grace period expired; escalate to SIGKILL.
    unsafe {
        libc::kill(pid_i32, libc::SIGKILL);
    }
    // Give the kernel a moment to deliver the signal.
    let deadline = Instant::now() + Duration::from_millis(500);
    while Instant::now() < deadline {
        if unsafe { libc::kill(pid_i32, 0) } != 0 {
            break;
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

/// No-op stub for non-Unix platforms.
#[cfg(not(unix))]
pub fn terminate_with_grace_blocking(_pid: u32, _grace_s: f64) {}

/// Tear down a child whose handle can no longer be awaited, and reap it.
///
/// This is the escape hatch for a `Drop` impl on a runtime worker: it blocks
/// while the child exits, so it must be called from a thread of its own. The
/// handle is owned, so the final reap — not tokio's kill-on-drop — ends the
/// child, and no stray SIGKILL preempts the SIGTERM grace period.
#[cfg(unix)]
pub fn terminate_child_blocking(mut child: tokio::process::Child, grace: Duration) {
    if signal_child(&child, libc::SIGTERM).is_err() {
        // ESRCH (already gone) or EPERM — collect what we can and stop.
        let _ = child.try_wait();
        return;
    }
    if !wait_until_exited(&mut child, grace) {
        let _ = signal_child(&child, libc::SIGKILL);
    }
    wait_until_exited(&mut child, TERMINATE_KILL_GRACE);
}

/// No-op stub for non-Unix platforms.
#[cfg(not(unix))]
pub fn terminate_child_blocking(mut child: tokio::process::Child, _grace: Duration) {
    let _ = child.start_kill();
    let _ = child.try_wait();
}

/// Send `signal` to `child`, unless the handle has already collected it.
///
/// `Ok(())` covers a reaped child too: there is nothing left to signal, and
/// that is not a failure. `Err` is the raw `kill(2)` error — `ESRCH` for a
/// child that has vanished, `EPERM` for one this process may not signal.
///
/// Gating on [`tokio::process::Child::id`] is what makes signalling safe: Unix
/// cannot recycle a pid until it has been reaped, so a child that still answers
/// to `id` is still the child those signals reach.
#[cfg(unix)]
fn signal_child(child: &tokio::process::Child, signal: libc::c_int) -> io::Result<()> {
    let Some(pid) = child.id().filter(|pid| *pid <= i32::MAX as u32) else {
        return Ok(());
    };
    // SAFETY: `kill` sends a signal to a single pid and touches no memory.
    if unsafe { libc::kill(pid as i32, signal) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Poll `child` until it is reaped or `budget` runs out.
///
/// `true` means the child is gone — exited, or beyond reaping. A successful
/// `try_wait` also reaps, leaving the handle safe to drop.
#[cfg(unix)]
fn wait_until_exited(child: &mut tokio::process::Child, budget: Duration) -> bool {
    let deadline = Instant::now() + budget;
    loop {
        match child.try_wait() {
            Ok(Some(_)) | Err(_) => return true,
            Ok(None) => {}
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

/// Reap `child` once it exits, giving up after `budget`; `true` if collected.
///
/// [`tokio::process::Child::wait`] is cancel safe, so an abandoned attempt
/// leaves the handle exactly as it was.
async fn reap_within(child: &mut tokio::process::Child, budget: Duration) -> bool {
    matches!(tokio::time::timeout(budget, child.wait()).await, Ok(Ok(_)))
}

/// Where a [`pump_prefixed`] sends each record it relays.
///
/// The stdout and stderr pumps share one sink and may write at any moment, so
/// the seam here is a single `&self` call and exclusion is left to the
/// implementor — the only party that knows what state it keeps.
///
/// This crate is pure Rust and has no Python to fall back on, so the sink is
/// injected rather than chosen: the extension binds it to Python's `sys.stdout`,
/// which keeps `contextlib.redirect_stdout` and test capture working exactly as
/// they did when the Python `proc` module owned the pump.
pub trait Sink: Send + Sync {
    /// Write one whole record — `[prefix] ` and the child's line — and flush it,
    /// so a reader sees each line as it arrives.
    ///
    /// A record is never split across calls, so an implementor needs no framing
    /// logic of its own.
    fn write(&self, record: &str) -> io::Result<()>;
}

/// The default [`Sink`]: this process's stdout.
///
/// The handle is taken fresh on every write, since [`io::Stdout`] is a handle to
/// the process-wide buffer rather than a value worth holding.
pub struct StdoutSink;

impl Sink for StdoutSink {
    fn write(&self, record: &str) -> io::Result<()> {
        let mut stdout = io::stdout();
        stdout.write_all(record.as_bytes())?;
        stdout.flush()
    }
}

/// Size of each pipe read in [`pump_prefixed`].
const PUMP_CHUNK: usize = 4096;

/// How much unterminated text [`pump_prefixed`] buffers before flushing it
/// anyway, so a child that reports progress without newlines stays live rather
/// than growing our buffer (and, at the extreme, stalling on a full pipe).
pub const MAX_PENDING_BYTES: usize = 64 * 1024;

/// Spawn `{python_exe} -m gremlins.spawn.child {spec_path}` and relay its output
/// through two prefixing pump tasks.
///
/// A child is identified by the `attempt` label each relayed record carries, and
/// the call chain is:
///
/// ```text
/// Pumps::new(..).log(..).sink(..).spawn().await
/// ```
///
/// — see [`Pumps`].
pub struct Pumps<'a> {
    python_exe: &'a str,
    spec_path: &'a Path,
    attempt: &'a str,
    log_path: Option<&'a Path>,
    sink: Option<Arc<dyn Sink>>,
}

impl<'a> Pumps<'a> {
    /// Spawn `python_exe -m gremlins.spawn.child spec_path`, prefixing each
    /// relayed record with `attempt`.
    pub fn new(python_exe: &'a str, spec_path: &'a Path, attempt: &'a str) -> Self {
        Pumps {
            python_exe,
            spec_path,
            attempt,
            log_path: None,
            sink: None,
        }
    }

    /// Also append the raw, unprefixed records to the log at `path`.
    pub fn log(mut self, path: Option<&'a Path>) -> Self {
        self.log_path = path;
        self
    }

    /// Relay records through `sink` instead of straight to this process's
    /// stdout.
    pub fn sink(mut self, sink: Arc<dyn Sink>) -> Self {
        self.sink = Some(sink);
        self
    }

    /// Start the child and return it with its two pump handles.
    ///
    /// The child starts in its own process group so [`terminate_with_grace`] can
    /// target it precisely, and with `kill_on_drop` so a dropped handle can
    /// never leave it running. Each log is opened freshly per pump, so the two
    /// streams never share a writer. The returned handles resolve once their
    /// pipe reaches EOF, so the caller can [`drain_pumps`] them to be sure no
    /// output is lost.
    pub async fn spawn(
        self,
    ) -> io::Result<(tokio::process::Child, Vec<tokio::task::JoinHandle<()>>)> {
        let Pumps {
            python_exe,
            spec_path,
            attempt,
            log_path,
            sink,
        } = self;
        let (child, stdout, stderr) = spawn_child_pipes(python_exe, spec_path)?;
        let attempt = attempt.to_string();
        let sink = sink.unwrap_or_else(|| Arc::new(StdoutSink));
        let pumps = vec![
            pump_pipe(stdout, attempt.clone(), sink.clone(), log_path),
            pump_pipe(stderr, attempt, sink, log_path),
        ];
        Ok((child, pumps))
    }
}

/// Relay one child pipe on a task of its own.
fn pump_pipe(
    stream: impl tokio::io::AsyncRead + Unpin + Send + 'static,
    attempt: String,
    sink: Arc<dyn Sink>,
    log_path: Option<&Path>,
) -> tokio::task::JoinHandle<()> {
    let log = open_log(log_path);
    tokio::spawn(async move {
        let mut log = log;
        pump_prefixed(stream, &attempt, sink.as_ref(), log.as_mut()).await;
    })
}

/// Spawn the child and take its piped streams, without starting any pumps.
///
/// Split out from [`spawn_with_pumps`] so the pipes can be driven directly.
fn spawn_child_pipes(
    python_exe: &str,
    spec_path: &Path,
) -> io::Result<(
    tokio::process::Child,
    tokio::process::ChildStdout,
    tokio::process::ChildStderr,
)> {
    let mut command = tokio::process::Command::new(python_exe);
    command
        .arg("-m")
        .arg("gremlins.spawn.child")
        .arg(spec_path)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.as_std_mut().process_group(0);
    }

    let mut child = command.spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("child stdout was not piped"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| io::Error::other("child stderr was not piped"))?;
    Ok((child, stdout, stderr))
}

/// Await every pump to completion, so the child's output is fully relayed
/// before the caller moves on. Handles that were aborted resolve immediately.
///
/// The handles are borrowed rather than consumed: a caller dropped mid-drain
/// still holds them, so it can abort the pumps on the way out instead of
/// detaching tasks that keep the child's pipes open.
pub async fn drain_pumps(pumps: &mut [tokio::task::JoinHandle<()>]) {
    for pump in pumps.iter_mut() {
        let _ = pump.await;
    }
}

/// Open an append-mode log sink, or `None` when there is no path or it cannot
/// be opened: a missing log must never fail the child run.
fn open_log(path: Option<&Path>) -> Option<std::fs::File> {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path?)
        .ok()
}

/// Wait for `child`, tearing it down with [`terminate_and_reap`] if `timeout_s`
/// elapses first.
///
/// `None` and non-finite timeouts wait without a deadline. Zero and negative
/// timeouts expire at once, so the child is torn down rather than waited on.
/// Either way the child is reaped before the error is returned, so a timeout
/// never leaves a zombie behind.
///
/// `child_key` is carried only so the error can name the child.
pub async fn wait_child_proc(
    child: &mut tokio::process::Child,
    timeout_s: Option<f64>,
    child_key: &str,
) -> Result<std::process::ExitStatus, WaitChildError> {
    let io_error = |err: io::Error| WaitChildError {
        kind: WaitChildErrorKind::Io(err),
        child_key: child_key.to_string(),
        timeout_s,
    };

    let timeout_error = || WaitChildError {
        kind: WaitChildErrorKind::Timeout,
        child_key: child_key.to_string(),
        timeout_s,
    };

    let budget = match timeout_s {
        // No deadline: the child may take as long as it needs. Timers cannot
        // represent `Duration::MAX`, so the unbounded cases skip them entirely.
        None => return child.wait().await.map_err(io_error),
        Some(seconds) if !seconds.is_finite() => return child.wait().await.map_err(io_error),
        // A non-positive timeout expires at once: terminate, never wait.
        Some(seconds) if seconds <= 0.0 => Duration::ZERO,
        Some(seconds) => Duration::try_from_secs_f64(seconds).unwrap_or(Duration::MAX),
    };

    match tokio::time::timeout(budget, child.wait()).await {
        Ok(Ok(status)) => Ok(status),
        Ok(Err(err)) => {
            // The wait failed, so nothing has collected the child. Leaving it
            // unreaped would strand a running process — `kill_on_drop` only
            // *requests* the kill and does not wait — so tear it down the same
            // way a timeout does before reporting the failure.
            terminate_and_reap(child).await;
            Err(io_error(err))
        }
        Err(_elapsed) => {
            terminate_and_reap(child).await;
            Err(timeout_error())
        }
    }
}

/// Give up on a child that outran its timeout: SIGTERM, then SIGKILL if it
/// still will not leave, reaping it either way.
///
/// The timed-out wait left the child unreaped, so without this it would linger
/// as a zombie for the rest of the parent's life. Reaping doubles as the
/// liveness probe — a child too stubborn even for SIGKILL must not hang the
/// caller — and it is the only probe used, so every signal goes to a child this
/// process still owns rather than to whatever might inherit its pid next.
async fn terminate_and_reap(child: &mut tokio::process::Child) {
    if child.id().is_none() {
        return; // reaped already: there is nothing left to signal
    }
    #[cfg(unix)]
    {
        let _ = signal_child(child, libc::SIGTERM);
        if !reap_within(child, TERMINATE_GRACE).await {
            let _ = signal_child(child, libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = child.start_kill();
    }
    // A no-op when the grace period already reaped the child.
    let _ = reap_within(child, TERMINATE_KILL_GRACE).await;
}

/// How [`wait_child_proc`] failed.
#[derive(Debug)]
pub enum WaitChildErrorKind {
    /// The wait itself failed — the child could not be reaped.
    Io(io::Error),
    /// The child outlived its timeout and was torn down.
    Timeout,
}

/// A failed [`wait_child_proc`], carrying the context a useful message needs.
#[derive(Debug)]
pub struct WaitChildError {
    pub kind: WaitChildErrorKind,
    pub child_key: String,
    pub timeout_s: Option<f64>,
}

impl std::fmt::Display for WaitChildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.kind {
            WaitChildErrorKind::Io(err) => {
                write!(f, "failed waiting for child {:?}: {err}", self.child_key)
            }
            WaitChildErrorKind::Timeout => write!(
                f,
                "parallel child {:?} timed out after {}s",
                self.child_key,
                self.timeout_s.unwrap_or_default()
            ),
        }
    }
}

impl std::error::Error for WaitChildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.kind {
            WaitChildErrorKind::Io(err) => Some(err),
            WaitChildErrorKind::Timeout => None,
        }
    }
}

/// Relay one child pipe to `stdout` and `log_file`, prefixing each record with
/// `[prefix] `.
///
/// Reads in [`PUMP_CHUNK`] chunks and carries only the trailing partial record
/// across reads, so the prefix is never inserted mid-line. The remainder is
/// relayed at EOF, or once it outgrows [`MAX_PENDING_BYTES`]. A trailing bare
/// `\r` is held back too: it may be the first half of a `\r\n` split across a
/// read boundary.
pub(crate) async fn pump_prefixed(
    mut stream: impl tokio::io::AsyncRead + Unpin,
    prefix: &str,
    stdout: &dyn Sink,
    mut log_file: Option<&mut std::fs::File>,
) {
    let mut decoder = Utf8Decoder::default();
    let mut pending = String::new();
    let mut buf = [0u8; PUMP_CHUNK];

    loop {
        let read = match stream.read(&mut buf).await {
            Ok(0) => {
                pending.push_str(&decoder.decode(&[], true));
                emit_tail(prefix, pending, stdout, log_file.as_deref_mut());
                return;
            }
            Ok(n) => n,
            // A read error is terminal for this pipe; the child's exit status —
            // not its log — decides the outcome.
            Err(_) => return,
        };
        pending.push_str(&decoder.decode(&buf[..read], false));

        for record in drain_records(&mut pending) {
            emit_prefixed(prefix, &record, stdout, log_file.as_deref_mut());
        }
        if pending.len() > MAX_PENDING_BYTES {
            let record = format!("{}\n", std::mem::take(&mut pending));
            emit_prefixed(prefix, &record, stdout, log_file.as_deref_mut());
        }
    }
}

/// Emit the unterminated remainder: verbatim when it already ends in a carriage
/// return, otherwise with a newline appended.
fn emit_tail(
    prefix: &str,
    pending: String,
    stdout: &dyn Sink,
    log_file: Option<&mut std::fs::File>,
) {
    if pending.is_empty() {
        return;
    }
    if pending.ends_with('\r') {
        emit_prefixed(prefix, &pending, stdout, log_file);
    } else {
        emit_prefixed(prefix, &format!("{pending}\n"), stdout, log_file);
    }
}

/// Re-emit one whole record: prefixed to the sink, raw to the log.
///
/// Failures on either receiver are swallowed: a broken pipe or log must not kill
/// the pump and strand the child.
///
/// The record is handed over whole rather than assembled in place, in one call
/// per receiver. [`Sink`] is the funnel for the prefixed copy — several pumps
/// share one sink — and the log is one `write_all` so a record that straddles the
/// `[prefix] ` label cannot be split by a short write, nor stranded if a later
/// write fails.
fn emit_prefixed(
    prefix: &str,
    record: &str,
    stdout: &dyn Sink,
    log_file: Option<&mut std::fs::File>,
) {
    let _ = stdout.write(&format!("[{prefix}] {record}"));
    if let Some(file) = log_file {
        let _ = append(file, record.as_bytes());
    }
}

/// Append `bytes` to `file` and flush, so a reader tailing the log sees the
/// record as soon as it is relayed.
fn append(file: &mut std::fs::File, bytes: &[u8]) -> io::Result<()> {
    file.write_all(bytes)?;
    file.flush()
}

/// Move every complete record out of `pending`, leaving only the unterminated
/// remainder. Each record includes its `\r\n`, `\r`, or `\n` terminator.
fn drain_records(pending: &mut String) -> Vec<String> {
    let mut records = Vec::new();
    let mut start = 0;
    while let Some(end) = next_terminated_record(&pending[start..]) {
        records.push(pending[start..start + end].to_string());
        start += end;
    }
    if start > 0 {
        pending.drain(..start);
    }
    records
}

/// Length of the first terminated record in `s`, terminator included.
///
/// `None` means `s` holds only an unterminated remainder — or ends in a lone
/// `\r`, which may yet prove to be the first half of a `\r\n` split across a
/// read boundary, so it too must be held back.
fn next_terminated_record(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\n' => return Some(i + 1),
            b'\r' if i + 1 < bytes.len() => {
                return Some(if bytes[i + 1] == b'\n' { i + 2 } else { i + 1 });
            }
            b'\r' => return None,
            _ => i += 1,
        }
    }
    None
}

/// A minimal incremental UTF-8 decoder: multibyte sequences split across reads
/// are carried forward, and malformed bytes become U+FFFD — matching Python's
/// `codecs.getincrementaldecoder("utf-8")("replace")`.
#[derive(Default)]
struct Utf8Decoder {
    /// Bytes seen but not yet decodable on their own.
    carry: Vec<u8>,
}

impl Utf8Decoder {
    /// Decode `chunk` on top of [`Self::carry`], replacing malformed bytes with
    /// U+FFFD. Decoding continues past every malformed sequence in the buffer; a
    /// truncated trailing sequence is held back for the next chunk — or, at
    /// `eof`, replaced too.
    fn decode(&mut self, chunk: &[u8], eof: bool) -> String {
        self.carry.extend_from_slice(chunk);
        let mut text = String::new();
        loop {
            match std::str::from_utf8(&self.carry) {
                Ok(valid) => {
                    text.push_str(valid);
                    self.carry.clear();
                    return text;
                }
                Err(err) => {
                    let valid = err.valid_up_to();
                    text.push_str(
                        std::str::from_utf8(&self.carry[..valid])
                            .expect("valid_up_to marks a valid UTF-8 prefix"),
                    );
                    match err.error_len() {
                        // Malformed: replace it and keep decoding what follows.
                        Some(len) => {
                            text.push('\u{FFFD}');
                            self.carry.drain(..valid + len);
                        }
                        // Truncated: the tail may be completed by the next chunk.
                        None => {
                            if eof {
                                text.push('\u{FFFD}');
                                self.carry.clear();
                            } else {
                                self.carry.drain(..valid);
                            }
                            return text;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn test_run_ok_success() {
        assert!(run_ok(&["true".to_string()], None).unwrap());
    }

    #[test]
    fn test_run_ok_failure() {
        assert!(!run_ok(&["false".to_string()], None).unwrap());
    }

    #[test]
    fn test_run_ok_missing_command() {
        let err = run_ok(&["_nonexistent_command_xyzzy_".to_string()], None).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn test_run_ok_empty_cmd() {
        let err = run_ok(&[], None).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn test_run_success() {
        let r = run(&["true".to_string()], None, false, None).unwrap();
        assert_eq!(r.returncode, 0);
    }

    #[test]
    fn test_run_failure_no_check() {
        let r = run(&["false".to_string()], None, false, None).unwrap();
        assert_ne!(r.returncode, 0);
    }

    #[test]
    fn test_run_check_raises() {
        let err = run(&["false".to_string()], None, true, None).unwrap_err();
        match err {
            ProcError::CalledProcessError(..) => {}
            _ => panic!("expected CalledProcessError, got {err}"),
        }
    }

    #[test]
    fn test_run_captures_stdout() {
        let r = run(
            &["echo".to_string(), "hello".to_string()],
            None,
            false,
            None,
        )
        .unwrap();
        assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), "hello");
    }

    #[test]
    fn test_run_captures_stderr() {
        let r = run(
            &[
                "sh".to_string(),
                "-c".to_string(),
                "echo err >&2".to_string(),
            ],
            None,
            false,
            None,
        )
        .unwrap();
        assert!(String::from_utf8_lossy(&r.stderr).contains("err"));
    }

    #[test]
    fn test_run_timeout_accumulates_partial_output() {
        let err = run(
            &[
                "sh".to_string(),
                "-c".to_string(),
                "echo start; sleep 10".to_string(),
            ],
            None,
            false,
            Some(0.1),
        )
        .unwrap_err();
        match err {
            ProcError::TimeoutExpired(_, stdout, _) => {
                assert!(
                    stdout.windows(5).any(|w| w == b"start"),
                    "partial stdout should contain 'start', got: {:?}",
                    String::from_utf8_lossy(&stdout)
                );
            }
            _ => panic!("expected TimeoutExpired, got {err}"),
        }
    }

    #[test]
    fn test_run_timeout_large_output() {
        // Generate output larger than the OS pipe buffer (~64KB) under a
        // generous timeout to verify pipes are drained concurrently.
        let err = run(
            &[
                "sh".to_string(),
                "-c".to_string(),
                "dd if=/dev/zero bs=131072 count=1 2>/dev/null; sleep 10".to_string(),
            ],
            None,
            false,
            Some(0.2),
        )
        .unwrap_err();
        match err {
            ProcError::TimeoutExpired(_, stdout, _) => {
                assert!(!stdout.is_empty(), "large output should not block");
            }
            _ => panic!("expected TimeoutExpired, got {err}"),
        }
    }

    #[test]
    fn test_run_invalid_timeout_negative() {
        let err = run(&["true".to_string()], None, false, Some(-1.0)).unwrap_err();
        match err {
            ProcError::InvalidTimeout(_) => {}
            _ => panic!("expected InvalidTimeout, got {err}"),
        }
    }

    #[test]
    fn test_run_empty_cmd() {
        let err = run(&[], None, false, None).unwrap_err();
        match err {
            ProcError::EmptyCommand => {}
            _ => panic!("expected EmptyCommand, got {err}"),
        }
    }

    #[test]
    fn test_run_with_cwd() {
        let r = run(&["pwd".to_string()], Some(Path::new("/")), false, None).unwrap();
        assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), "/");
    }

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
    fn test_run_with_env_reports_nonzero_exit() {
        let r = run_with_env(&["false".to_string()], None, &HashMap::new()).unwrap();
        assert_ne!(r.returncode, 0);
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

    #[test]
    fn test_run_quiet_failure() {
        let r = run_quiet(&["false".to_string()], None).unwrap();
        assert_ne!(r.returncode, 0);
    }

    #[test]
    fn test_run_quiet_missing_command() {
        let err = run_quiet(&["_nonexistent_command_xyzzy_".to_string()], None).unwrap_err();
        match err {
            ProcError::Io(e) => {
                #[cfg(unix)]
                assert_eq!(e.kind(), io::ErrorKind::NotFound);
            }
            _ => panic!("expected Io error, got {err}"),
        }
    }

    #[test]
    fn test_run_quiet_empty_cmd() {
        let err = run_quiet(&[], None).unwrap_err();
        match err {
            ProcError::EmptyCommand => {}
            _ => panic!("expected EmptyCommand, got {err}"),
        }
    }

    #[test]
    fn test_run_quiet_with_cwd() {
        let r = run_quiet(
            &[
                "sh".to_string(),
                "-c".to_string(),
                r#"test "$(pwd)" = /"#.to_string(),
            ],
            Some(Path::new("/")),
        )
        .unwrap();
        assert_eq!(r.returncode, 0);
    }

    #[test]
    fn test_run_quiet_stdout_not_captured() {
        let r = run_quiet(&["echo".to_string(), "hello".to_string()], None).unwrap();
        assert_eq!(r.returncode, 0);
        assert!(r.stdout.is_empty());
    }

    #[test]
    fn test_run_missing_command() {
        let err = run(
            &["_nonexistent_command_xyzzy_".to_string()],
            None,
            false,
            None,
        )
        .unwrap_err();
        match err {
            ProcError::Io(e) => {
                #[cfg(unix)]
                assert_eq!(e.kind(), io::ErrorKind::NotFound);
            }
            _ => panic!("expected Io error, got {err}"),
        }
    }

    #[test]
    fn test_run_or_raise_success() {
        let out = run_or_raise(&["echo".to_string(), "hello".to_string()], None).unwrap();
        assert_eq!(out, "hello");
    }

    #[test]
    fn test_run_or_raise_nonzero_exit() {
        let err = run_or_raise(&["false".to_string()], None).unwrap_err();
        match err {
            ProcError::CalledProcessError(..) => {}
            _ => panic!("expected CalledProcessError, got {err}"),
        }
    }

    #[test]
    fn test_run_or_raise_missing_command() {
        let err = run_or_raise(&["_nonexistent_command_xyzzy_".to_string()], None).unwrap_err();
        match err {
            ProcError::Io(e) => {
                #[cfg(unix)]
                assert_eq!(e.kind(), io::ErrorKind::NotFound);
            }
            _ => panic!("expected Io error, got {err}"),
        }
    }

    #[test]
    fn test_run_or_raise_empty_cmd() {
        let err = run_or_raise(&[], None).unwrap_err();
        match err {
            ProcError::EmptyCommand => {}
            _ => panic!("expected EmptyCommand, got {err}"),
        }
    }

    #[test]
    fn test_run_or_raise_with_cwd() {
        let out = run_or_raise(&["pwd".to_string()], Some(Path::new("/"))).unwrap();
        assert_eq!(out, "/");
    }

    // -- run_ok_async tests --

    #[tokio::test]
    async fn test_run_ok_async_failure() {
        assert!(!run_ok_async(&["false".to_string()], None).await.unwrap());
    }

    #[tokio::test]
    async fn test_run_ok_async_missing_command() {
        let err = run_ok_async(&["_nonexistent_command_xyzzy_".to_string()], None)
            .await
            .unwrap_err();
        #[cfg(unix)]
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn test_run_ok_async_empty_cmd() {
        let err = run_ok_async(&[], None).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn test_run_ok_async_with_cwd() {
        assert!(run_ok_async(
            &[
                "sh".to_string(),
                "-c".to_string(),
                r#"test "$(pwd)" = /"#.to_string(),
            ],
            Some(Path::new("/")),
        )
        .await
        .unwrap());
    }

    // -- run_async tests --

    #[tokio::test]
    async fn test_run_async_success() {
        let r = run_async(&["true".to_string()], None, false, None, true, None)
            .await
            .unwrap();
        assert_eq!(r.returncode, 0);
    }

    #[tokio::test]
    async fn test_run_async_nonzero_exit() {
        let r = run_async(&["false".to_string()], None, false, None, true, None)
            .await
            .unwrap();
        assert_ne!(r.returncode, 0);
    }

    #[tokio::test]
    async fn test_run_async_captures_stderr() {
        let r = run_async(
            &[
                "sh".to_string(),
                "-c".to_string(),
                "echo err >&2".to_string(),
            ],
            None,
            false,
            None,
            true,
            None,
        )
        .await
        .unwrap();
        assert!(String::from_utf8_lossy(&r.stderr).contains("err"));
    }

    #[tokio::test]
    async fn test_run_async_empty_cmd() {
        let err = run_async(&[], None, false, None, true, None)
            .await
            .unwrap_err();
        match err {
            ProcError::EmptyCommand => {}
            _ => panic!("expected EmptyCommand, got {err}"),
        }
    }

    #[tokio::test]
    async fn test_run_async_invalid_timeout() {
        let err = run_async(&["true".to_string()], None, false, Some(-1.0), true, None)
            .await
            .unwrap_err();
        match err {
            ProcError::InvalidTimeout(_) => {}
            _ => panic!("expected InvalidTimeout, got {err}"),
        }
    }

    #[tokio::test]
    async fn test_run_async_timeout_accumulates_partial_output() {
        let err = run_async(
            &[
                "sh".to_string(),
                "-c".to_string(),
                "echo start; sleep 10".to_string(),
            ],
            None,
            false,
            Some(0.1),
            true,
            None,
        )
        .await
        .unwrap_err();
        match err {
            ProcError::TimeoutExpired(_, stdout, _) => {
                assert!(
                    stdout.windows(5).any(|w| w == b"start"),
                    "partial stdout should contain 'start', got: {:?}",
                    String::from_utf8_lossy(&stdout)
                );
            }
            _ => panic!("expected TimeoutExpired, got {err}"),
        }
    }

    #[tokio::test]
    async fn test_run_async_timeout_large_output() {
        let err = run_async(
            &[
                "sh".to_string(),
                "-c".to_string(),
                "dd if=/dev/zero bs=131072 count=1 2>/dev/null; sleep 10".to_string(),
            ],
            None,
            false,
            Some(0.2),
            true,
            None,
        )
        .await
        .unwrap_err();
        match err {
            ProcError::TimeoutExpired(_, stdout, _) => {
                assert!(!stdout.is_empty(), "large output should not block");
            }
            _ => panic!("expected TimeoutExpired, got {err}"),
        }
    }

    #[tokio::test]
    async fn test_run_async_with_cwd() {
        let r = run_async(
            &["pwd".to_string()],
            Some(Path::new("/")),
            false,
            None,
            true,
            None,
        )
        .await
        .unwrap();
        assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), "/");
    }

    #[tokio::test]
    async fn test_run_async_missing_command() {
        let err = run_async(
            &["_nonexistent_command_xyzzy_".to_string()],
            None,
            false,
            None,
            true,
            None,
        )
        .await
        .unwrap_err();
        match err {
            ProcError::Io(e) => {
                #[cfg(unix)]
                assert_eq!(e.kind(), io::ErrorKind::NotFound);
            }
            _ => panic!("expected Io error, got {err}"),
        }
    }

    #[tokio::test]
    async fn test_run_async_cancel_kills_process_group() {
        let handle = tokio::spawn(async {
            run_async(
                &[
                    "sh".to_string(),
                    "-c".to_string(),
                    "sleep 10 & sleep 10".to_string(),
                ],
                None,
                false,
                None,
                true,
                None,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        handle.abort();
        let result = handle.await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_run_async_text_false_returns_bytes() {
        let r = run_async(
            &["echo".to_string(), "hello".to_string()],
            None,
            false,
            None,
            false,
            None,
        )
        .await
        .unwrap();
        assert_eq!(&r.stdout, b"hello\n");
    }

    #[tokio::test]
    async fn test_run_async_text_true_returns_strings_in_error() {
        let err = run_async(
            &[
                "sh".to_string(),
                "-c".to_string(),
                "echo hi; exit 1".to_string(),
            ],
            None,
            true,
            None,
            true,
            None,
        )
        .await
        .unwrap_err();
        match err {
            ProcError::CalledProcessError(_, stdout, _) => {
                assert!(stdout.windows(2).any(|w| w == b"hi"));
            }
            _ => panic!("expected CalledProcessError, got {err}"),
        }
    }

    // -- terminate_with_grace tests --

    #[cfg(unix)]
    #[tokio::test]
    async fn test_terminate_with_grace_sigterm_kills() {
        let mut child = tokio::process::Command::new("sh")
            .arg("-c")
            .arg("sleep 10")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        // The process should die from SIGTERM within the grace window.
        terminate_with_grace(pid, 0.5).await;
        let status = child.wait().await.unwrap();
        assert!(!status.success());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_terminate_with_grace_grace_expires_sigkill() {
        let mut child = tokio::process::Command::new("sh")
            .arg("-c")
            .arg("trap '' TERM; sleep 10")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        // Very short grace forces SIGKILL path.
        terminate_with_grace(pid, 0.05).await;
        let status = child.wait().await.unwrap();
        // SIGKILL produces a signal exit, not a normal exit.
        assert!(!status.success());
    }

    #[cfg(unix)]
    #[test]
    fn test_terminate_with_grace_blocking_sigterm_kills() {
        // The blocking variant must work without any async runtime context.
        let mut child = std::process::Command::new("sleep")
            .arg("10")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id();
        terminate_with_grace_blocking(pid, 0.5);
        let status = child.wait().unwrap();
        assert!(!status.success());
    }

    #[cfg(unix)]
    #[test]
    fn test_terminate_with_grace_blocking_escalates_to_sigkill() {
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg("trap '' TERM; sleep 10")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id();
        terminate_with_grace_blocking(pid, 0.05);
        let status = child.wait().unwrap();
        assert!(!status.success());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_terminate_with_grace_cancellation_safety() {
        let mut child = tokio::process::Command::new("sh")
            .arg("-c")
            .arg("trap '' TERM; sleep 10")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        // Spawn terminate_with_grace and cancel the outer task.
        let handle = tokio::spawn(async move {
            terminate_with_grace(pid, 0.5).await;
        });
        // Wait long enough for the inner kill-task to start and send SIGTERM.
        tokio::time::sleep(Duration::from_millis(200)).await;
        handle.abort();
        let _ = handle.await;
        // The child should still be killed even though we cancelled.
        let status = tokio::time::timeout(Duration::from_secs(3), child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(!status.success());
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

    #[tokio::test]
    async fn test_run_shell_async_timeout_kills_grandchildren() {
        let err = run_shell_async("sleep 60 & sleep 60", None, None, Some(0.1), None, None)
            .await
            .unwrap_err();
        match err {
            ProcError::TimeoutExpired(..) => {}
            _ => panic!("expected TimeoutExpired, got {err}"),
        }
    }

    #[tokio::test]
    async fn test_run_shell_async_large_output() {
        let err = run_shell_async(
            "dd if=/dev/zero bs=131072 count=1 2>/dev/null; sleep 10",
            None,
            None,
            Some(0.2),
            None,
            None,
        )
        .await
        .unwrap_err();
        match err {
            ProcError::TimeoutExpired(_, stdout, _) => {
                assert!(!stdout.is_empty(), "large output should not block");
            }
            _ => panic!("expected TimeoutExpired, got {err}"),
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

    fn stream_test_store(dir: &tempfile::TempDir) -> crate::executor::state::FileSystemStateStore {
        std::fs::write(dir.path().join("state.json"), "{}").unwrap();
        crate::executor::state::FileSystemStateStore::from_path(dir.path().to_path_buf())
    }

    fn stream_text(store: &dyn crate::executor::state::contracts::StateStore) -> String {
        String::from_utf8(store.read_stream("stream.log", 0..u64::MAX).unwrap().bytes).unwrap()
    }

    #[tokio::test]
    async fn test_run_shell_async_stream_to_file() {
        use crate::executor::state::contracts::StateStore;
        let dir = tempfile::tempdir().unwrap();
        let store = stream_test_store(&dir);
        let mut writer = store.append_stream("stream.log").await.unwrap();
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
                let contents = stream_text(&store);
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
        let written = stream_text(&store);
        assert!(written.contains("marker1"));
        assert!(written.contains("marker2"));
    }

    #[tokio::test]
    async fn test_dropped_logged_command_drain_and_reopen() {
        use crate::executor::state::contracts::StateStore;
        let dir = tempfile::tempdir().unwrap();
        let store = stream_test_store(&dir);
        let writer = store.append_stream("stream.log").await.unwrap();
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
                if stream_text(&store).ends_with("published\n") {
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
        let before = stream_text(&store);
        assert!(!before.contains("--- exit:"));
        let mut reopened = store.append_stream("stream.log").await.unwrap();
        reopened.write(b"sentinel\n").await.unwrap();
        reopened.close().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        store.drain_writers().await;
        assert_eq!(stream_text(&store), format!("{before}sentinel\n"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_child_holding_stdout_drain_partial_and_reopen() {
        use crate::executor::state::contracts::StateStore;
        let dir = tempfile::tempdir().unwrap();
        let store = stream_test_store(&dir);
        let writer = store.append_stream("stream.log").await.unwrap();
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
        let before = stream_text(&store);
        let output = before.replace(cmd, "");
        assert!(output.contains("partial-out"));
        assert!(output.contains("partial-err"));
        assert!(before.ends_with("s) ---\n"));
        assert!(before.contains("--- exit: 0 (duration:"));
        let mut reopened = store.append_stream("stream.log").await.unwrap();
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
        assert_eq!(stream_text(&store), format!("{before}sentinel\n"));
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

    // -- pump_prefixed tests --

    /// Feed `chunks` through a duplex pipe, then run the pump and return the
    /// prefixed records it produced and the raw records it wrote to its log.
    async fn pump(chunks: &[&[u8]], prefix: &str) -> (Vec<String>, Vec<u8>) {
        use std::io::{Seek, SeekFrom};
        use tokio::io::AsyncWriteExt;
        let (mut writer, reader) = tokio::io::duplex(MAX_PENDING_BYTES * 2);
        for chunk in chunks {
            writer.write_all(chunk).await.unwrap();
        }
        drop(writer);
        let inner = RecordingSink::new();
        let mut log = tempfile::tempfile().unwrap();
        pump_prefixed(reader, prefix, inner.as_ref(), Some(&mut log)).await;
        let mut raw = Vec::new();
        log.seek(SeekFrom::Start(0)).unwrap();
        log.read_to_end(&mut raw).unwrap();
        (inner.writes(), raw)
    }

    #[tokio::test]
    async fn test_pump_prefixed_basic() {
        let (stdout, log) = pump(&[b"one\ntwo\n"], "p").await;
        assert_eq!(stdout, ["[p] one\n", "[p] two\n"]);
        assert_eq!(log, b"one\ntwo\n");
    }

    #[tokio::test]
    async fn test_pump_prefixed_partial_line_flushed_at_eof() {
        let (stdout, log) = pump(&[b"no newline"], "p").await;
        assert_eq!(stdout, ["[p] no newline\n"]);
        assert_eq!(log, b"no newline\n");
    }

    #[tokio::test]
    async fn test_pump_prefixed_crlf_is_one_record() {
        let (stdout, log) = pump(&[b"one\rtwo\r\n"], "p").await;
        assert_eq!(stdout, ["[p] one\r", "[p] two\r\n"]);
        assert_eq!(log, b"one\rtwo\r\n");
    }

    #[tokio::test]
    async fn test_pump_prefixed_holds_terminal_cr_across_reads() {
        // The `\r` must not be emitted on its own: it is the first half of a
        // CRLF split across the read boundary.
        let (stdout, log) = pump(&[b"one\r", b"\ntwo\n"], "p").await;
        assert_eq!(stdout, ["[p] one\r\n", "[p] two\n"]);
        assert_eq!(log, b"one\r\ntwo\n");
    }

    #[tokio::test]
    async fn test_pump_prefixed_flushes_bare_cr_at_eof() {
        let (stdout, log) = pump(&[b"one\r"], "p").await;
        assert_eq!(stdout, ["[p] one\r"]);
        assert_eq!(log, b"one\r");
    }

    #[tokio::test]
    async fn test_pump_prefixed_joins_multibyte_across_reads() {
        let (stdout, log) = pump(&[b"caf\xc3", b"\xa9\n"], "p").await;
        assert_eq!(stdout, ["[p] caf\u{e9}\n"]);
        assert_eq!(log, "caf\u{e9}\n".as_bytes());
    }

    #[tokio::test]
    async fn test_pump_prefixed_flushes_oversized_pending() {
        let blob = vec![b'x'; MAX_PENDING_BYTES + 10];
        let (stdout, log) = pump(&[&blob], "p").await;
        assert_eq!(log.len(), blob.len() + 1);
        assert_eq!(&log[..blob.len()], blob.as_slice());
        assert_eq!(log[blob.len()], b'\n');
        assert_eq!(stdout, [format!("[p] {}\n", "x".repeat(blob.len()))]);
    }

    #[test]
    fn test_next_terminated_record() {
        assert_eq!(next_terminated_record("ab\ncd"), Some(3));
        assert_eq!(next_terminated_record("ab\r\ncd"), Some(4));
        assert_eq!(next_terminated_record("ab\rcd"), Some(3));
        assert_eq!(next_terminated_record("ab\r"), None);
        assert_eq!(next_terminated_record("abc"), None);
    }

    #[test]
    fn test_drain_records_holds_partial() {
        let mut pending = String::from("one\ntwo\r\nthree");
        assert_eq!(drain_records(&mut pending), vec!["one\n", "two\r\n"]);
        assert_eq!(pending, "three");
    }

    #[test]
    fn test_utf8_decoder_replaces_every_invalid_byte() {
        let mut decoder = Utf8Decoder::default();
        assert_eq!(decoder.decode(b"\xff\xfe", false), "\u{FFFD}\u{FFFD}");
        assert!(decoder.carry.is_empty());
    }

    #[test]
    fn test_utf8_decoder_keeps_text_after_invalid_byte() {
        let mut decoder = Utf8Decoder::default();
        assert_eq!(decoder.decode(b"\xffok", false), "\u{FFFD}ok");
    }

    #[test]
    fn test_utf8_decoder_carries_truncated_tail() {
        let mut decoder = Utf8Decoder::default();
        assert_eq!(decoder.decode(b"ok\xE2\x82", false), "ok");
        assert_eq!(decoder.decode(b"\xAC", false), "\u{20AC}");
    }

    #[test]
    fn test_utf8_decoder_replaces_unfinished_tail_at_eof() {
        let mut decoder = Utf8Decoder::default();
        assert_eq!(decoder.decode(b"ok\xE2", false), "ok");
        assert_eq!(decoder.decode(&[], true), "\u{FFFD}");
        assert!(decoder.carry.is_empty());
    }

    // -- spawn_with_pumps / wait_child_proc tests --

    /// A [`Sink`] that keeps every record it is handed.
    ///
    /// The records stay separate, so a test can assert exactly how the pump
    /// framed its output — and, together with the log, that the two receivers
    /// saw the same records in the same order.
    #[derive(Default)]
    struct RecordingSink {
        writes: Mutex<Vec<String>>,
    }

    impl RecordingSink {
        fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }

        fn writes(&self) -> Vec<String> {
            self.writes.lock().unwrap().clone()
        }
    }

    impl Sink for RecordingSink {
        fn write(&self, record: &str) -> io::Result<()> {
            self.writes.lock().unwrap().push(record.to_string());
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_pumps_relays_prefixed_records_to_the_sink() {
        // `echo` stands in for the interpreter: it prints its argv and exits.
        let sink = RecordingSink::new();
        let (mut child, mut pumps) = Pumps::new("echo", Path::new("/tmp/spec.json"), "attempt")
            .sink(sink.clone())
            .spawn()
            .await
            .unwrap();
        drain_pumps(&mut pumps).await;
        assert!(child.wait().await.unwrap().success());
        assert_eq!(
            sink.writes(),
            vec!["[attempt] -m gremlins.spawn.child /tmp/spec.json\n"]
        );
    }

    /// A child that will not exit on its own, for exercising the timeout paths.
    fn sleep_child() -> tokio::process::Child {
        tokio::process::Command::new("sleep")
            .arg("10")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }

    #[tokio::test]
    async fn test_wait_child_proc_no_timeout() {
        let mut child = tokio::process::Command::new("true")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let status = wait_child_proc(&mut child, None, "k").await.unwrap();
        assert!(status.success());
    }

    #[tokio::test]
    async fn test_wait_child_proc_timeout_terminates() {
        let mut child = sleep_child();
        let err = wait_child_proc(&mut child, Some(0.1), "k")
            .await
            .unwrap_err();
        assert!(matches!(err.kind, WaitChildErrorKind::Timeout));
        assert!(err.to_string().contains("timed out"));
        // The child was terminated and reaped, so it is already collectable.
        assert!(child.try_wait().unwrap().is_some());
    }

    /// A zero timeout must expire at once — never wait, never leak a zombie.
    #[tokio::test]
    async fn test_wait_child_proc_zero_timeout_terminates_and_reaps() {
        let mut child = sleep_child();
        let started = Instant::now();
        let err = wait_child_proc(&mut child, Some(0.0), "k")
            .await
            .unwrap_err();
        assert!(matches!(err.kind, WaitChildErrorKind::Timeout));
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(child.try_wait().unwrap().is_some(), "child was not reaped");
    }

    #[tokio::test]
    async fn test_wait_child_proc_nan_timeout_waits_without_deadline() {
        let mut child = tokio::process::Command::new("true")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let status = wait_child_proc(&mut child, Some(f64::NAN), "k")
            .await
            .unwrap();
        assert!(status.success());
    }
}
