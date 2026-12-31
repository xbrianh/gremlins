//! Test-only terminal publication hooks for one persisted attempt.

use crate::executor::state::probe::{self, CloseWait, ProbeGuard, StoreProbe};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use tokio::sync::Notify;

/// Observe terminal publication of attempt `key`.
pub(in crate::executor) fn observe_terminal(key: &str, marker: &str) -> TerminalObservation {
    register(key, marker, false)
}

/// Hold each command-log close of attempt `key` until the test releases it.
pub(in crate::executor) fn gate_command_close(key: &str, marker: &str) -> TerminalObservation {
    register(key, marker, true)
}

fn register(key: &str, marker: &str, gate: bool) -> TerminalObservation {
    let state = Arc::new(TerminalState {
        gate,
        marker: marker.to_owned(),
        marker_attempts: AtomicUsize::new(0),
        pid: AtomicUsize::new(0),
        closing: Notify::new(),
        release_close: Notify::new(),
        closed: AtomicUsize::new(0),
        drains: AtomicUsize::new(0),
    });
    let attempt = crate::executor::state::RawAttempt::new(crate::config::state_root(), key);
    let guard = probe::install(&attempt, state.clone());
    TerminalObservation {
        _guard: guard,
        state,
    }
}

struct TerminalState {
    gate: bool,
    marker: String,
    marker_attempts: AtomicUsize,
    pid: AtomicUsize,
    closing: Notify,
    release_close: Notify,
    closed: AtomicUsize,
    drains: AtomicUsize,
}

/// Owns only fixture registration, never a store or a writer.
pub(in crate::executor) struct TerminalObservation {
    _guard: ProbeGuard,
    state: Arc<TerminalState>,
}

impl Drop for TerminalObservation {
    fn drop(&mut self) {
        // Also unblock a retained close observation when a test unwinds.
        self.state.release_close.notify_one();
    }
}

impl TerminalObservation {
    pub(in crate::executor) fn marker_attempts(&self) -> usize {
        self.state.marker_attempts.load(Ordering::SeqCst)
    }

    pub(in crate::executor) fn record_command_pid(&self, pid: usize) {
        assert!(
            pid > 0 && libc::pid_t::try_from(pid).is_ok(),
            "invalid command PID"
        );
        self.state.pid.store(pid, Ordering::SeqCst);
    }

    pub(in crate::executor) async fn wait_for_command_close(&self) {
        self.state.closing.notified().await;
    }

    pub(in crate::executor) fn release_command_close(&self) {
        self.state.release_close.notify_one();
    }

    pub(in crate::executor) fn assert_command_reaped(&self) {
        self.state.assert_command_reaped();
    }

    pub(in crate::executor) fn successful_command_closes(&self) -> usize {
        self.state.closed.load(Ordering::SeqCst)
    }

    pub(in crate::executor) fn drains(&self) -> usize {
        self.state.drains.load(Ordering::SeqCst)
    }
}

impl TerminalState {
    fn assert_command_reaped(&self) {
        let pid = self.pid.load(Ordering::SeqCst);
        assert!(pid > 0, "command PID was not recorded");
        assert_eq!(
            unsafe { libc::kill(pid as libc::pid_t, 0) },
            -1,
            "command still alive"
        );
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
    }
}

impl TerminalState {
    fn gates_stream(&self, name: &str) -> bool {
        self.gate
            && name
                .strip_prefix("command_logs/")
                .is_some_and(|rest| !rest.is_empty())
    }
}

impl StoreProbe for TerminalState {
    fn publication_admitted(&self, name: &str) {
        if name == self.marker {
            self.marker_attempts.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn draining(&self) {
        if self.gate {
            self.assert_command_reaped();
            assert_eq!(
                self.closed.load(Ordering::SeqCst),
                1,
                "pump not joined before drain"
            );
            self.drains.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn stream_closing(self: Arc<Self>, name: &str) -> CloseWait {
        let gated = self.gates_stream(name);
        Box::pin(async move {
            if gated {
                self.closing.notify_one();
                self.release_close.notified().await;
            }
        })
    }

    fn stream_closed(&self, name: &str) {
        if self.gates_stream(name) {
            self.closed.fetch_add(1, Ordering::SeqCst);
        }
    }
}
