//! Bounded, cancellable process execution for hooks and completion checks.

use std::future::Future;
use std::io;
use std::path::Path;
use std::process::{Output, Stdio};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(crate) const MAX_DIAGNOSTIC_BYTES: usize = 4096;
pub(crate) const CHECK_TIMEOUT: Duration = Duration::from_secs(300);

async fn read_bounded<R: tokio::io::AsyncRead + Unpin>(mut reader: R) -> Vec<u8> {
    let mut kept = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let room = MAX_DIAGNOSTIC_BYTES.saturating_sub(kept.len());
                kept.extend_from_slice(&chunk[..n.min(room)]);
            }
        }
    }
    kept
}

fn kill_group(pid: u32) {
    // SAFETY: plain signal delivery to the child's own process group.
    unsafe {
        libc::killpg(pid as i32, libc::SIGKILL);
    }
}

/// Kills descendants even when the execution future is dropped mid-flight.
pub(crate) struct GroupGuard(pub(crate) Option<u32>);

impl Drop for GroupGuard {
    fn drop(&mut self) {
        if let Some(pid) = self.0 {
            kill_group(pid);
        }
    }
}

/// Runs a configured command with bounded output and process-group cleanup.
/// Stdin is written concurrently with both output readers; an early close is OK.
pub(crate) async fn run_process(
    mut cmd: tokio::process::Command,
    cwd: &Path,
    cancelled: impl Future<Output = ()>,
    label: &str,
    timeout: Duration,
    stdin: &[u8],
) -> Result<Output, String> {
    cmd.current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true);
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("{label} failed to start: {e}"))?;
    let mut group = Some(GroupGuard(child.id()));
    let mut input = child.stdin.take().expect("piped");
    let write = async move {
        let result = match input.write_all(stdin).await {
            Err(e) if e.kind() != io::ErrorKind::BrokenPipe => Err(e),
            _ => Ok(()),
        };
        drop(input);
        result
    };
    let stdout = read_bounded(child.stdout.take().expect("piped"));
    let stderr = read_bounded(child.stderr.take().expect("piped"));
    let collect = async {
        let wait = async {
            let status = child.wait().await;
            // Close pipes held by stragglers in the original process group.
            drop(group.take());
            status
        };
        tokio::join!(wait, stdout, stderr, write)
    };
    // Escaped descendants may retain pipes after wait(); keep all IO cancellable.
    let result = tokio::select! {
        result = collect => Ok(result),
        _ = cancelled => Err(format!("{label} cancelled")),
        _ = tokio::time::sleep(timeout) => Err(format!("{label} timed out after {}s", timeout.as_secs())),
    };
    let (status, stdout, stderr, written) = match result {
        Ok(result) => result,
        Err(message) => {
            drop(group);
            let _ = child.kill().await;
            let _ = child.wait().await;
            return Err(message);
        }
    };
    let status = status.map_err(|e| format!("{label} wait failed: {e}"))?;
    written.map_err(|e| format!("{label} stdin write failed: {e}"))?;
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}
