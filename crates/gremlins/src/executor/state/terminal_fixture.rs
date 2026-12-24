//! Test-only terminal publication hooks for one persisted attempt.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
};

use tokio::sync::Notify;

use super::contracts::{StateError, FINISHED_MARKER};

/// Observe terminal publication of attempt `key` of run `id`.
pub(in crate::executor) fn observe_terminal(id: &str, key: &str) -> TerminalObservation {
    register(id, key, TerminalFault::None, false)
}

/// Fail checkpoint replacements of attempt `key` whose bytes match `predicate`.
pub(in crate::executor) fn fail_terminal_patch(
    id: &str,
    key: &str,
    predicate: fn(&[u8]) -> Result<bool, serde_json::Error>,
) -> TerminalObservation {
    register(id, key, TerminalFault::Patch(predicate), false)
}

/// Fail finished-marker publication of attempt `key`.
pub(in crate::executor) fn fail_terminal_marker(id: &str, key: &str) -> TerminalObservation {
    register(id, key, TerminalFault::Marker, false)
}

/// Hold each command-log close of attempt `key` until the test releases it.
pub(in crate::executor) fn gate_command_close(id: &str, key: &str) -> TerminalObservation {
    register(id, key, TerminalFault::None, true)
}

fn register(id: &str, key: &str, fault: TerminalFault, gate: bool) -> TerminalObservation {
    let directory = super::attempt_fixture::location(id, key).into_path();
    let state = Arc::new(TerminalState {
        fault,
        gate,
        marker_attempts: AtomicUsize::new(0),
        pid: AtomicUsize::new(0),
        closing: Notify::new(),
        release_close: Notify::new(),
        closed: AtomicUsize::new(0),
        drains: AtomicUsize::new(0),
    });
    let inserted = {
        let mut table = observations().lock().unwrap();
        match table.entry(directory.clone()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(state.clone());
                true
            }
            std::collections::btree_map::Entry::Occupied(_) => false,
        }
    };
    // Panic outside the lock: a duplicate must not poison the registry.
    assert!(inserted, "attempt already has a terminal observation");
    TerminalObservation { directory, state }
}

#[derive(Clone, Copy)]
enum TerminalFault {
    None,
    Patch(fn(&[u8]) -> Result<bool, serde_json::Error>),
    Marker,
}

struct TerminalState {
    fault: TerminalFault,
    gate: bool,
    marker_attempts: AtomicUsize,
    pid: AtomicUsize,
    closing: Notify,
    release_close: Notify,
    closed: AtomicUsize,
    drains: AtomicUsize,
}

/// Owns only fixture registration, never a store or a writer.
pub(in crate::executor) struct TerminalObservation {
    directory: PathBuf,
    state: Arc<TerminalState>,
}

fn observations() -> &'static Mutex<BTreeMap<PathBuf, Arc<TerminalState>>> {
    static TABLE: OnceLock<Mutex<BTreeMap<PathBuf, Arc<TerminalState>>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn observation(root: &Path) -> Option<Arc<TerminalState>> {
    observations().lock().unwrap().get(root).cloned()
}

impl Drop for TerminalObservation {
    fn drop(&mut self) {
        {
            let mut table = observations().lock().unwrap();
            if table
                .get(&self.directory)
                .is_some_and(|state| Arc::ptr_eq(state, &self.state))
            {
                table.remove(&self.directory);
            }
        }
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

fn injected_terminal_error(operation: &str) -> StateError {
    StateError::Io(std::io::Error::other(format!(
        "injected terminal {operation} failure"
    )))
}

pub(super) fn observe_checkpoint(root: &Path, bytes: &[u8]) -> Result<(), StateError> {
    let Some(state) = observation(root) else {
        return Ok(());
    };
    let TerminalFault::Patch(predicate) = state.fault else {
        return Ok(());
    };
    if predicate(bytes)? {
        return Err(injected_terminal_error("patch"));
    }
    Ok(())
}

pub(super) fn observe_publication(root: &Path, name: &str) -> Result<(), StateError> {
    let Some(state) = observation(root) else {
        return Ok(());
    };
    if name == FINISHED_MARKER {
        state.marker_attempts.fetch_add(1, Ordering::SeqCst);
        if matches!(state.fault, TerminalFault::Marker) {
            return Err(injected_terminal_error("marker"));
        }
    }
    Ok(())
}

pub(super) fn observe_drain(root: &Path) {
    let Some(state) = observation(root) else {
        return;
    };
    if state.gate {
        state.assert_command_reaped();
        assert_eq!(
            state.closed.load(Ordering::SeqCst),
            1,
            "pump not joined before drain"
        );
        state.drains.fetch_add(1, Ordering::SeqCst);
    }
}

pub(super) struct CloseObservation {
    state: Arc<TerminalState>,
}

pub(super) fn command_close(root: &Path, path: &Path) -> Option<CloseObservation> {
    let state = observation(root)?;
    if !state.gate {
        return None;
    }
    let remainder = path
        .strip_prefix(root)
        .ok()?
        .strip_prefix("command_logs")
        .ok()?;
    if remainder.as_os_str().is_empty() {
        return None;
    }
    Some(CloseObservation { state })
}

impl CloseObservation {
    pub(super) async fn entering(&self) {
        self.state.closing.notify_one();
        self.state.release_close.notified().await;
    }

    /// Called only after successful real close and release of the real writer.
    pub(super) fn succeeded(&self) {
        self.state.closed.fetch_add(1, Ordering::SeqCst);
    }
}
