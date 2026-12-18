use std::collections::HashMap;
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use std::io::Read;
use std::os::fd::{AsRawFd, OwnedFd};
use tokio::process::Command;

use crate::clients::tools::command_streams::CommandStreams;
use crate::clients::tools::util::truncate_to_bytes as truncate_bytes;
use tokio::io::unix::AsyncFd;

use crate::clients::format::format_tool_call_parts;
use crate::clients::tools::registry::{push_u64_arg, str_detail, ToolHandler};
use crate::clients::tools::runtime::{AgentLoopRuntime, ToolOutcome};
use crate::clients::tools::sandbox::bash_check;
use crate::clients::tools::util::{parse_args, req_str, truncate_with_marker};
use crate::core::paths::project_root;

const BASH_TIMEOUT_SECS: u64 = 120;

pub(crate) struct BashTool;

#[async_trait]
impl ToolHandler for BashTool {
    fn title_detail(&self, args: &serde_json::Value) -> Option<String> {
        str_detail(args, "command")
    }

    fn secondary_args(&self, args: &serde_json::Value) -> Vec<String> {
        let mut out = Vec::new();
        push_u64_arg(&mut out, args, "timeout");
        out
    }

    fn sandbox_check(&self, ctx: &AgentLoopRuntime, args: &serde_json::Value) -> Option<String> {
        let roots = ctx.sandbox.roots()?;
        bash_check(
            roots,
            args.get("command").and_then(|v| v.as_str()).unwrap_or(""),
            ctx.cwd.as_deref(),
        )
    }

    fn output_cap(&self) -> bool {
        false
    }

    async fn invoke(
        &self,
        id: &str,
        ctx: &AgentLoopRuntime,
        _conv: &dyn crate::clients::conversation::Conversation,
        args_json: &str,
    ) -> ToolOutcome {
        let (text, exit_code) = bash_invoke(ctx, args_json, id).await;
        let mut outcome = ToolOutcome::text(text);
        if let Some(code) = exit_code {
            outcome = outcome.with_exit_code(code);
        }
        outcome
    }
}

/// Kills the command's process group when the tool future is dropped or the
/// timeout elapses. `tokio::process::Child::kill_on_drop` only reaches the
/// direct `bash` process; a process group guard is what stops descendants
/// spawned by the shell (`sleep 3600 & wait`).
#[cfg(unix)]
pub(super) struct ProcessGroupGuard {
    pgid: Option<u32>,
}

#[cfg(unix)]
impl ProcessGroupGuard {
    pub(super) fn new(pgid: Option<u32>) -> Self {
        Self { pgid }
    }

    pub(super) fn disarm(&mut self) {
        self.pgid = None;
    }

    pub(super) fn kill(&self) {
        if let Some(pgid) = self.pgid {
            unsafe {
                libc::killpg(pgid as i32, libc::SIGKILL);
            }
        }
    }
}

#[cfg(unix)]
impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        if let Some(pgid) = self.pgid {
            unsafe {
                libc::killpg(pgid as i32, libc::SIGKILL);
            }
        }
    }
}

/// Cursor state for [`emit_live_lines`]: `scan` marks the start of the line
/// currently being assembled and `searched` how far into the buffer the
/// previous call already looked for newlines.
pub(super) struct LineScanner {
    scan: usize,
    searched: usize,
}

impl LineScanner {
    pub(super) fn new() -> Self {
        Self {
            scan: 0,
            searched: 0,
        }
    }
}

pub(super) async fn emit_live_lines(
    id: &str,
    name: &str,
    call: &str,
    ctx: &AgentLoopRuntime,
    bytes: &[u8],
    scanner: &mut LineScanner,
    flush: bool,
) {
    // `scanner.scan` marks the start of the line currently being assembled;
    // `scanner.searched` is how far into `bytes` the previous call already
    // looked for newlines. Each call only searches the region appended since
    // the last call, so a long newline-free run costs O(new bytes) instead of
    // re-scanning the whole accumulated buffer on every 8 KiB read (the old
    // `bytes[scan..]` scan was O(n²) on newline-free output).
    //
    // Completed lines are coalesced into a single chunk so a busy command
    // that emits hundreds of lines per read costs one channel event rather
    // than one event per line — per-line chunks would crowd the terminal
    // `ToolResult`/`TurnComplete`/`Done` control events out of the bounded
    // chat channel. Downstream line-buffered widgets split on `\n` anyway.
    let mut merged = String::new();
    let mut cursor = scanner.searched;
    while cursor < bytes.len() {
        let pos = match bytes[cursor..].iter().position(|&b| b == b'\n') {
            Some(pos) => pos,
            None => break,
        };
        let end = cursor + pos;
        merged.push_str(&String::from_utf8_lossy(&bytes[scanner.scan..end]));
        merged.push('\n');
        cursor = end + 1;
        scanner.scan = cursor;
    }
    scanner.searched = bytes.len();
    if flush && scanner.scan < bytes.len() {
        merged.push_str(&String::from_utf8_lossy(&bytes[scanner.scan..]));
        merged.push('\n');
        scanner.scan = bytes.len();
    }
    if !merged.is_empty() {
        ctx.emit_output(id, name, call, &merged).await;
    }
}

/// One blocking write end shared by stdout/stderr preserves kernel pipe order.
fn output_pipe() -> std::io::Result<(AsyncFd<std::fs::File>, OwnedFd)> {
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "openbsd",
        target_os = "dragonfly",
        target_os = "illumos",
        target_os = "solaris"
    ))]
    let (reader, writer) = {
        use std::os::fd::FromRawFd;

        let mut fds = [-1; 2];
        // Set close-on-exec atomically: a concurrent spawn must never inherit
        // either descriptor, even before we configure the reader.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) }
    };
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "openbsd",
        target_os = "dragonfly",
        target_os = "illumos",
        target_os = "solaris"
    )))]
    let (reader, writer) = {
        // Stream sockets report peer closure reliably through kqueue, unlike
        // unlinked FIFOs. Keep the writer blocking for the child process.
        let (reader, writer) = std::os::unix::net::UnixStream::pair()?;
        (OwnedFd::from(reader), OwnedFd::from(writer))
    };
    let flags = unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok((AsyncFd::new(std::fs::File::from(reader))?, writer))
}

// The shared helper reserves the entire budget. Avoid huge reservations when
// configuration explicitly disables the cap (represented here by usize::MAX).
fn truncate_to_bytes(text: &str, cap: usize) -> String {
    truncate_bytes(text, cap.min(text.len()))
}

fn cap_plain(text: String) -> String {
    let cap = crate::config::max_tool_output_bytes();
    if cap == 0 || text.len() as u64 <= cap {
        text
    } else {
        let marker = format!("\n[...truncated at {cap} bytes...]");
        truncate_with_marker(&text, cap as usize, &marker)
    }
}

/// Only requested store ranges are materialized, never the entire raw output.
fn stored_result(streams: &CommandStreams, stream_id: &str, prefix: &str) -> String {
    let render = || -> Result<String, crate::executor::state::contracts::StateError> {
        let len = streams.read(stream_id, 0..0)?.len;
        let configured = crate::config::max_tool_output_bytes();
        let cap = if configured == 0 {
            usize::MAX
        } else {
            configured as usize
        };
        let mut text = prefix.to_owned();
        let available = cap.saturating_sub(text.len());
        // UTF-8 replacement can expand invalid input, so cap decoded text too.
        if len <= available as u64 {
            let chunk = streams.read(stream_id, 0..len)?;
            let body = String::from_utf8_lossy(&chunk.bytes);
            if body.len() <= available {
                text.push_str(&body);
                return Ok(text);
            }
        }
        let hint = format!("[output: {len} bytes; bash://{stream_id}]\n");
        text.push_str(&hint);
        let remaining = cap.saturating_sub(text.len());
        let marker = "\n[...truncated...]\n";
        if remaining < marker.len() {
            return Ok(text);
        }
        let budget = remaining - marker.len();
        let head_budget = budget / 2;
        let tail_budget = budget - head_budget;
        let head = streams.read(stream_id, 0..(head_budget as u64).min(len))?;
        let tail = streams.read(stream_id, len.saturating_sub(tail_budget as u64)..len)?;
        text.push_str(&truncate_to_bytes(
            &String::from_utf8_lossy(&head.bytes),
            head_budget,
        ));
        text.push_str(marker);
        // Keep the actual end even when decoding a split UTF-8 sequence expands it.
        let tail = String::from_utf8_lossy(&tail.bytes);
        let mut start = tail.len().saturating_sub(tail_budget);
        while !tail.is_char_boundary(start) {
            start += 1;
        }
        text.push_str(&tail[start..]);
        Ok(text)
    };
    match render() {
        Ok(text) => text,
        Err(e) => cap_plain(format!(
            "{prefix}[output incomplete: {e}; bash://{stream_id}]"
        )),
    }
}

/// Apply `ctx.base_env` / `ctx.extra_env` to `cmd`, clearing the inherited
/// environment when either is configured.
pub(super) fn apply_env_to_command(cmd: &mut Command, ctx: &AgentLoopRuntime) {
    if let Some(base) = &ctx.base_env {
        let mut env = base.clone();
        if let Some(extra) = &ctx.extra_env {
            env.extend(extra.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
        cmd.env_clear().envs(env);
    } else if let Some(extra) = &ctx.extra_env {
        let mut env: HashMap<String, String> = std::env::vars().collect();
        env.extend(extra.iter().map(|(k, v)| (k.clone(), v.clone())));
        cmd.env_clear().envs(env);
    }
}

pub(crate) async fn bash_invoke(
    ctx: &AgentLoopRuntime,
    args_json: &str,
    id: &str,
) -> (String, Option<i32>) {
    run_bash(ctx, args_json, id).await
}

async fn run_bash(ctx: &AgentLoopRuntime, args_json: &str, id: &str) -> (String, Option<i32>) {
    let args = match parse_args(args_json) {
        Ok(v) => v,
        Err(e) => return (cap_plain(e), None),
    };
    let command = match req_str(&args, "command") {
        Ok(s) => s,
        Err(e) => return (cap_plain(e), None),
    };
    let call = format_tool_call_parts("Bash", &args);
    let timeout_secs = args
        .get("timeout")
        .and_then(|v| v.as_u64())
        .unwrap_or(BASH_TIMEOUT_SECS)
        .clamp(1, 3600);
    // Allocate storage before spawning: an unavailable store must not run commands.
    let Some(streams) = ctx.command_streams.as_ref() else {
        return (cap_plain("Error: Bash needs a run store".into()), None);
    };
    let (stream_id, mut writer) = match streams.open().await {
        Ok(opened) => opened,
        Err(e) => {
            return (
                cap_plain(format!("Error: opening command output: {e}")),
                None,
            )
        }
    };
    let (reader, write_fd) = match output_pipe() {
        Ok(pipe) => pipe,
        Err(e) => {
            let _ = writer.close().await;
            return (cap_plain(format!("Error: {e}")), None);
        }
    };
    let stderr_fd = match write_fd.try_clone() {
        Ok(fd) => fd,
        Err(e) => {
            let _ = writer.close().await;
            return (cap_plain(format!("Error: {e}")), None);
        }
    };
    let mut cmd = Command::new("bash");
    cmd.arg("-c").arg(command);
    cmd.stdout(Stdio::from(write_fd));
    cmd.stderr(Stdio::from(stderr_fd));
    cmd.kill_on_drop(true);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Start `bash` in its own process group. `kill_on_drop` only kills
        // the direct `bash` child; making it a group leader lets the timeout
        // path (and the dropped-tool-future path, via `kill_on_drop` plus
        // the timeout killpg below) stop every descendant too.
        cmd.as_std_mut().process_group(0);
    }
    if let Some(cwd) = &ctx.cwd {
        cmd.current_dir(cwd);
    } else {
        cmd.current_dir(project_root());
    }
    apply_env_to_command(&mut cmd, ctx);
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            let _ = writer.close().await;
            return (cap_plain(format!("Error: {e}")), None);
        }
    };
    // Command retains its configured descriptors after spawn; close our copies.
    drop(cmd);
    // Own the process group for the tool call. When the surrounding
    // `join_all` future is dropped on Esc, this guard is dropped too and
    // kills the whole group — not just the direct `bash` child.
    #[cfg(unix)]
    let mut process_group_guard = ProcessGroupGuard::new(child.id());

    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    let mut timed_out = false;
    let mut wait_failed = false;
    let mut eof = false;
    let mut status = None;
    let mut incomplete = None;
    let mut storage_ok = true;
    let mut pending = Vec::with_capacity(16384);
    let mut scanner = LineScanner::new();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    {
        // Keep this exact future alive across the deadline. A store write or
        // live sink may be pending: killing the process group must not depend
        // on that I/O completing, nor may cancellation lose its pending bytes.
        let pump = async {
            let mut stopping = false;
            let mut draining = false;
            let mut timeout_bytes = 0usize;
            let mut buf = [0u8; 8192];
            loop {
                if !stopping && stop_rx.try_recv().is_ok() {
                    stopping = true;
                }
                if stopping && !draining {
                    if status.is_none() {
                        match child.wait().await {
                            Ok(s) => status = Some(s),
                            Err(e) => {
                                process_group_guard.kill();
                                wait_failed = true;
                                incomplete = Some(e.to_string());
                            }
                        }
                    }
                    // Drain only this bounded snapshot. Escaped descendants
                    // may retain the writer forever, or continue writing.
                    let mut queued: libc::c_int = 0;
                    if unsafe {
                        libc::ioctl(reader.get_ref().as_raw_fd(), libc::FIONREAD, &mut queued)
                    } == 0
                    {
                        timeout_bytes = queued.max(0) as usize;
                    }
                    draining = true;
                }
                if draining && (timeout_bytes == 0 || eof) {
                    break;
                }
                if !eof {
                    let read_limit = if draining {
                        timeout_bytes.min(buf.len())
                    } else {
                        buf.len()
                    };
                    match reader.try_io(tokio::io::Interest::READABLE, |mut file| {
                        file.read(&mut buf[..read_limit])
                    }) {
                        Ok(0) => {
                            eof = true;
                            // EOF need not be preceded by WouldBlock. Publish
                            // the last chunk even while the shell stays alive.
                            if let Err(e) = writer.flush().await {
                                storage_ok = false;
                                incomplete = Some(e.to_string());
                            }
                        }
                        Ok(n) => {
                            if draining {
                                timeout_bytes -= n;
                            }
                            if storage_ok {
                                if let Err(e) = writer.write(&buf[..n]).await {
                                    storage_ok = false;
                                    incomplete = Some(e.to_string());
                                }
                            }
                            pending.extend_from_slice(&buf[..n]);
                            emit_live_lines(id, "Bash", &call, ctx, &pending, &mut scanner, false)
                                .await;
                            let consumed = scanner.scan;
                            pending.drain(..consumed);
                            scanner.scan = 0;
                            scanner.searched = scanner.searched.saturating_sub(consumed);
                            // Immediately ready reads/writes must not starve
                            // the caller's deadline (or other async workers).
                            tokio::task::yield_now().await;
                            continue;
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            if let Err(e) = writer.flush().await {
                                storage_ok = false;
                                incomplete = Some(e.to_string());
                            }
                            if draining {
                                break;
                            }
                        }
                        Err(e) => {
                            incomplete = Some(e.to_string());
                            eof = true;
                        }
                    }
                }
                if eof && status.is_some() {
                    break;
                }
                tokio::select! {
                    biased;
                    _ = &mut stop_rx, if !stopping => stopping = true,
                    result = child.wait(), if status.is_none() => {
                        match result {
                            Ok(s) => status = Some(s),
                            Err(e) => {
                                process_group_guard.kill();
                                wait_failed = true;
                                incomplete = Some(e.to_string());
                                break;
                            }
                        }
                    }
                    ready = reader.readable(), if !eof => {
                        match ready {
                            Ok(_) => {},
                            Err(e) => {
                                incomplete = Some(e.to_string());
                                eof = true;
                            }
                        }
                    }
                }
            }
        };
        tokio::pin!(pump);
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => {
                // No await before the kill, even if the pump is blocked in a
                // writer or a live sink. Then finish that same operation.
                process_group_guard.kill();
                timed_out = true;
                let _ = stop_tx.send(());
                pump.await;
            }
            _ = &mut pump => {}
        }
    }
    timed_out |= wait_failed;
    emit_live_lines(id, "Bash", &call, ctx, &pending, &mut scanner, true).await;
    if let Err(e) = writer.flush().await {
        incomplete = Some(e.to_string());
    }
    if let Err(e) = writer.close().await {
        incomplete = Some(e.to_string());
    }
    if !timed_out && status.is_some() && eof {
        process_group_guard.disarm();
    }
    let code = if timed_out {
        None
    } else {
        status.map(|s| {
            if s.success() {
                0
            } else {
                s.code().unwrap_or(1)
            }
        })
    };
    let mut prefix = if timed_out {
        "[timeout]\n".to_string()
    } else if let Some(code) = code.filter(|c| *c != 0) {
        format!("[exit {code}]\n")
    } else {
        String::new()
    };
    if let Some(error) = incomplete {
        prefix.push_str(&format!("[output incomplete: {error}]\n"));
    }
    let streams = streams.clone();
    let text = crate::clients::tools::util::blocking_string(move || {
        stored_result(&streams, &stream_id, &prefix)
    })
    .await;
    (text, code)
}
