use super::{command_streams::CommandStreams, runtime::AgentLoopRuntime};
use crate::core::paths::project_root;
use crate::executor::state::contracts::{StateError, StreamWriter};
use std::{
    collections::HashMap,
    future::{poll_fn, Future},
    io::Read,
    os::fd::{AsRawFd, OwnedFd},
    pin::Pin,
    process::Stdio,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::{
    io::unix::AsyncFd,
    process::Command,
    sync::{oneshot, Notify},
};
/// Kills the command's process group when the tool future is dropped or the
/// timeout elapses. `tokio::process::Child::kill_on_drop` only reaches the
/// direct `bash` process; a process group guard is what stops descendants
/// spawned by the shell (`sleep 3600 & wait`).
#[cfg(unix)]
pub(in crate::clients::tools) struct ProcessGroupGuard {
    pgid: Arc<Mutex<Option<u32>>>,
}

#[cfg(unix)]
impl ProcessGroupGuard {
    pub(in crate::clients::tools) fn new(pgid: Option<u32>) -> Self {
        Self {
            pgid: Arc::new(Mutex::new(pgid)),
        }
    }

    pub(in crate::clients::tools) fn disarm(&mut self) {
        *self.pgid.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub(in crate::clients::tools) fn kill(&self) {
        if let Some(pgid) = *self.pgid.lock().unwrap_or_else(|e| e.into_inner()) {
            unsafe {
                libc::killpg(pgid as i32, libc::SIGKILL);
            }
        }
    }
}

#[cfg(unix)]
impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        if let Some(pgid) = self.pgid.lock().unwrap_or_else(|e| e.into_inner()).take() {
            unsafe {
                libc::killpg(pgid as i32, libc::SIGKILL);
            }
        }
    }
}

/// Cursor state for [`emit_live_lines`]: `scan` marks the start of the line
/// currently being assembled and `searched` how far into the buffer the
/// previous call already looked for newlines.
pub(in crate::clients::tools) struct LineScanner {
    scan: usize,
    searched: usize,
}

impl LineScanner {
    pub(in crate::clients::tools) fn new() -> Self {
        Self {
            scan: 0,
            searched: 0,
        }
    }
}

pub(in crate::clients::tools) async fn emit_live_lines(
    id: &str,
    name: &str,
    call: &str,
    ctx: &AgentLoopRuntime,
    bytes: &[u8],
    scanner: &mut LineScanner,
    flush: bool,
) {
    // Search only newly appended bytes; coalesce lines into one event.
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
fn pipe_fds() -> std::io::Result<(OwnedFd, OwnedFd)> {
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
    Ok((reader, writer))
}

fn output_pipe() -> std::io::Result<(AsyncFd<std::fs::File>, OwnedFd)> {
    let (reader, writer) = pipe_fds()?;
    let flags = unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok((AsyncFd::new(std::fs::File::from(reader))?, writer))
}

/// Apply `ctx.base_env` / `ctx.extra_env` to `cmd`, clearing the inherited
/// environment when either is configured.
pub(in crate::clients::tools) fn apply_env_to_command(cmd: &mut Command, ctx: &AgentLoopRuntime) {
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
fn spawn_command(
    ctx: &AgentLoopRuntime,
    command: &str,
) -> std::io::Result<(tokio::process::Child, AsyncFd<std::fs::File>)> {
    let (reader, write_fd) = output_pipe()?;
    let stderr_fd = write_fd.try_clone()?;
    let mut cmd = Command::new("bash");
    cmd.arg("-c").arg(command);
    cmd.stdout(Stdio::from(write_fd));
    cmd.stderr(Stdio::from(stderr_fd));
    cmd.kill_on_drop(true);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Give descendants the same cancellation boundary.
        cmd.as_std_mut().process_group(0);
    }
    if let Some(cwd) = &ctx.cwd {
        cmd.current_dir(cwd);
    } else {
        cmd.current_dir(project_root());
    }
    apply_env_to_command(&mut cmd, ctx);
    let child = cmd.spawn()?;
    // Command retains its configured descriptors after spawn; close our copies.
    drop(cmd);
    Ok((child, reader))
}

#[derive(Default)]
pub(super) struct Snapshot {
    pub(super) len: u64,
    pub(super) incomplete: Option<String>,
}
pub(super) struct Completion {
    pub(super) status: Option<std::process::ExitStatus>,
    pub(super) timed_out: bool,
    pub(super) incomplete: Option<String>,
    pub(super) duration: Duration,
    pub(super) streams: CommandStreams,
    pub(super) stream_id: String,
}
pub(super) struct Control {
    pgid: Arc<Mutex<Option<u32>>>,
    stopping: AtomicBool,
    background: Arc<AtomicBool>,
    changed: Arc<Notify>,
    snapshot: Mutex<Option<oneshot::Sender<Snapshot>>>,
}
impl Control {
    pub(super) fn request_stop(&self) -> bool {
        let pgid = self.pgid.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pgid) = *pgid {
            unsafe {
                libc::killpg(pgid as i32, libc::SIGKILL);
            }
            self.stopping.store(true, Ordering::Release);
            self.changed.notify_one();
            true
        } else {
            false
        }
    }
    pub(super) fn detach(&self) {
        self.background.store(true, Ordering::Release);
        self.changed.notify_one();
    }
    pub(super) fn snapshot(&self) -> oneshot::Receiver<Snapshot> {
        let (tx, rx) = oneshot::channel();
        *self.snapshot.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
        self.detach();
        rx
    }
}
pub(super) struct RunningCommand {
    execution: Pin<Box<dyn Future<Output = Pump> + Send>>,
    control: Arc<Control>,
    stream_id: String,
    command: String,
    pub(super) streams: CommandStreams,
    started: Instant,
    pgid: Option<u32>,
}
impl RunningCommand {
    pub(super) fn execution(&mut self) -> Pin<&mut (dyn Future<Output = Pump> + Send)> {
        self.execution.as_mut()
    }
    pub(super) fn into_execution(self) -> Pin<Box<dyn Future<Output = Pump> + Send>> {
        self.execution
    }
    pub(super) fn control(&self) -> &Arc<Control> {
        &self.control
    }

    pub(super) fn stream_id(&self) -> &str {
        &self.stream_id
    }
    pub(super) fn command(&self) -> &str {
        &self.command
    }
    pub(super) fn started(&self) -> Instant {
        self.started
    }
    pub(super) fn pgid(&self) -> Option<u32> {
        self.pgid
    }
    pub(super) async fn new(
        ctx: &AgentLoopRuntime,
        command: &str,
        id: &str,
        call: String,
        explicit: bool,
    ) -> Result<Self, String> {
        let streams = ctx
            .command_streams
            .as_ref()
            .ok_or("Error: Bash needs a run store")?
            .clone();
        let (stream_id, writer) = streams
            .open()
            .await
            .map_err(|e| format!("Error: opening command output: {e}"))?;
        let started = Instant::now();
        let (child, reader) = match spawn_command(ctx, command) {
            Ok(value) => value,
            Err(e) => {
                let _ = writer.close().await;
                return Err(format!("Error: {e}"));
            }
        };
        let pgid = child.id();
        let guard = ProcessGroupGuard::new(pgid);
        let background = Arc::new(AtomicBool::new(explicit));
        let handoff = Arc::new(Notify::new());
        let control = Arc::new(Control {
            pgid: guard.pgid.clone(),
            stopping: AtomicBool::new(false),
            background: background.clone(),
            changed: handoff.clone(),
            snapshot: Mutex::new(None),
        });
        let mut ctx = ctx.clone();
        ctx.background_commands = None;
        let pump = Pump {
            child,
            reader,
            writer: BatchedWriter::new(writer),
            guard,
            ctx,
            id: id.to_owned(),
            call,
            streams: streams.clone(),
            stream_id: stream_id.clone(),
            background,
            handoff,
            control: control.clone(),
            started,
            pending: Vec::with_capacity(16384),
            scanner: LineScanner::new(),
            status: None,
            eof: false,
            storage_ok: true,
            incomplete: None,
            wait_failed: false,
            stopping: false,
            remaining: None,
        };
        let execution = Box::pin(async move {
            let mut pump = pump;
            pump.pump().await;
            pump.guard.disarm();
            pump
        });
        Ok(Self {
            execution,
            control,
            stream_id,
            command: command.to_owned(),
            streams,
            started,
            pgid,
        })
    }
}
async fn wait_and_disarm(
    child: &mut tokio::process::Child,
    pgid: &Mutex<Option<u32>>,
) -> std::io::Result<std::process::ExitStatus> {
    let wait = child.wait();
    tokio::pin!(wait);
    poll_fn(|cx| {
        // Reaping makes the ID reusable, so it must be disarmed before a stop
        // request can acquire the slot again.
        let mut pgid = pgid.lock().unwrap_or_else(|e| e.into_inner());
        let result = wait.as_mut().poll(cx);
        if matches!(result, std::task::Poll::Ready(Ok(_))) {
            *pgid = None;
        }
        result
    })
    .await
}

// A continuously readable pipe may never reach WouldBlock. Publish at least
// every eight reads (at most 64 KiB) even when the pipe never drains.
const READS_PER_FLUSH: usize = 8;

struct BatchedWriter {
    inner: Box<dyn StreamWriter>,
    reads: usize,
}

impl BatchedWriter {
    fn new(inner: Box<dyn StreamWriter>) -> Self {
        Self { inner, reads: 0 }
    }

    async fn write(&mut self, bytes: &[u8]) -> Result<(), StateError> {
        self.inner.write(bytes).await?;
        self.reads += 1;
        if self.reads == READS_PER_FLUSH {
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), StateError> {
        self.inner.flush().await?;
        self.reads = 0;
        Ok(())
    }
}

/// All mutable process, pipe, storage and live-output state has one task owner.
pub(super) struct Pump {
    guard: ProcessGroupGuard,
    child: tokio::process::Child,
    reader: AsyncFd<std::fs::File>,
    writer: BatchedWriter,
    ctx: AgentLoopRuntime,
    id: String,
    call: String,
    streams: CommandStreams,
    stream_id: String,
    background: Arc<AtomicBool>,
    handoff: Arc<Notify>,
    control: Arc<Control>,
    started: Instant,
    pending: Vec<u8>,
    scanner: LineScanner,
    status: Option<std::process::ExitStatus>,
    eof: bool,
    storage_ok: bool,
    incomplete: Option<String>,
    wait_failed: bool,
    stopping: bool,
    remaining: Option<usize>,
}

impl Pump {
    async fn pump(&mut self) {
        let mut buf = [0u8; 8192];
        loop {
            if self.eof && self.status.is_some() {
                break;
            }
            self.snapshot().await;
            if !self.stopping && self.control.stopping.load(Ordering::Acquire) {
                self.stopping = true;
            }
            if self.stopping && self.remaining.is_none() {
                self.begin_drain().await;
            }
            if self.remaining == Some(0) || (self.eof && self.status.is_some()) {
                break;
            }
            if !self.eof && self.read_chunk(&mut buf).await {
                continue;
            }
            if self.remaining == Some(0) || (self.remaining.is_some() && self.eof) {
                break;
            }
            if self.eof && self.status.is_some() {
                break;
            }
            if !self.wait_ready().await {
                break;
            }
        }
    }

    async fn read_chunk(&mut self, buf: &mut [u8]) -> bool {
        let limit = self.remaining.unwrap_or(buf.len()).min(buf.len());
        let result = if self.remaining.is_some() {
            self.reader.get_ref().read(&mut buf[..limit])
        } else {
            self.reader
                .try_io(tokio::io::Interest::READABLE, |mut file| {
                    file.read(&mut buf[..limit])
                })
        };
        match result {
            Ok(0) => {
                self.eof = true;
                self.flush().await;
            }
            Ok(n) => {
                if let Some(left) = &mut self.remaining {
                    *left -= n;
                }
                self.accept(&buf[..n]).await;
                tokio::task::yield_now().await;
                return true;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => return true,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                self.flush().await;
                if self.remaining.is_some() {
                    self.remaining = Some(0);
                }
            }
            Err(e) => {
                self.incomplete = Some(e.to_string());
                self.eof = true;
            }
        }
        false
    }

    async fn begin_drain(&mut self) {
        if self.status.is_none() {
            let result = wait_and_disarm(&mut self.child, &self.control.pgid).await;
            self.record_status(result);
        }
        // Bounded kernel snapshot: escaped descendants cannot hold drain open.
        let mut queued: libc::c_int = 0;
        let result = unsafe {
            libc::ioctl(
                self.reader.get_ref().as_raw_fd(),
                libc::FIONREAD,
                &mut queued,
            )
        };
        self.remaining = Some(if result == 0 {
            queued.max(0) as usize
        } else {
            0
        });
    }

    fn record_status(&mut self, result: std::io::Result<std::process::ExitStatus>) -> bool {
        match result {
            Ok(status) => {
                self.status = Some(status);
                true
            }
            Err(e) => {
                self.guard.kill();
                self.wait_failed = true;
                self.incomplete = Some(e.to_string());
                false
            }
        }
    }

    async fn wait_ready(&mut self) -> bool {
        tokio::select! {
            biased;
            _ = self.control.changed.notified() => { true }
            result = wait_and_disarm(&mut self.child, &self.control.pgid),
                if self.eof && self.status.is_none() => self.record_status(result),
            ready = self.reader.readable(), if !self.eof => {
                if let Err(e) = ready {
                    self.incomplete = Some(e.to_string());
                    self.eof = true;
                }
                true
            }
        }
    }

    async fn flush(&mut self) {
        if let Err(e) = self.writer.flush().await {
            self.storage_ok = false;
            self.incomplete = Some(e.to_string());
        }
    }

    async fn accept(&mut self, bytes: &[u8]) {
        if self.storage_ok {
            if let Err(e) = self.writer.write(bytes).await {
                self.storage_ok = false;
                self.incomplete = Some(e.to_string());
            }
        }
        self.pending.extend_from_slice(bytes);
        self.emit(false).await;
        let consumed = self.scanner.scan;
        self.pending.drain(..consumed);
        self.scanner.scan = 0;
        self.scanner.searched = self.scanner.searched.saturating_sub(consumed);
    }

    async fn emit(&mut self, flush: bool) {
        if !self.background.load(Ordering::Acquire) {
            tokio::select! {
                biased;
                _ = self.handoff.notified() => {}
                _ = emit_live_lines(&self.id, "Bash", &self.call, &self.ctx,
                    &self.pending, &mut self.scanner, flush) => { return; }
            }
        }
        self.scanner.scan = self.pending.len();
        self.scanner.searched = self.pending.len();
    }

    async fn snapshot(&mut self) {
        let request = self
            .control
            .snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(request) = request {
            self.flush().await;
            let len = match self.streams.read(&self.stream_id, 0..0) {
                Ok(chunk) => chunk.len,
                Err(error) => {
                    self.incomplete = Some(error.to_string());
                    0
                }
            };
            let _ = request.send(Snapshot {
                len,
                incomplete: self.incomplete.clone(),
            });
        }
    }
    pub(super) async fn close(mut self) -> Completion {
        self.snapshot().await;
        self.emit(true).await;
        self.flush().await;
        if let Err(e) = self.writer.inner.close().await {
            self.incomplete = Some(e.to_string());
        }
        Completion {
            status: self.status,
            timed_out: self.stopping || self.wait_failed,
            incomplete: self.incomplete,
            duration: self.started.elapsed(),
            streams: self.streams,
            stream_id: self.stream_id,
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn continuous_reads_publish_each_batch_before_pipe_drains() {
    use crate::executor::state::memory_store::MemoryStore;

    let streams = CommandStreams::new(Arc::new(MemoryStore::default()));
    let (id, writer) = streams.open().await.unwrap();
    let mut writer = BatchedWriter::new(writer);
    let mut expected = Vec::new();
    for byte in *b"ab" {
        for _ in 0..READS_PER_FLUSH {
            writer.write(&[byte]).await.unwrap();
            expected.push(byte);
        }
        let visible = streams.read(&id, 0..expected.len() as u64).unwrap();
        assert_eq!(visible.bytes, expected);
    }
}
