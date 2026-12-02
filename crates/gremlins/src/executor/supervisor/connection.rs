//! Connection-scoped RAII guards and a shared socket writer.

use std::sync::Arc;

use serde_json::Value;
use tokio::io::AsyncWriteExt;

// ---------------------------------------------------------------------------
// SharedWriter — Arc<Mutex<WriteHalf>> for concurrent socket writes
// ---------------------------------------------------------------------------

pub(super) struct SharedWriter {
    inner: Arc<tokio::sync::Mutex<tokio::net::unix::OwnedWriteHalf>>,
    close_tx: tokio::sync::watch::Sender<bool>,
}

impl SharedWriter {
    pub(super) fn new(inner: tokio::net::unix::OwnedWriteHalf) -> Self {
        Self {
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
            close_tx: tokio::sync::watch::channel(false).0,
        }
    }

    /// Latch connection closure for all current and future waiters.
    pub(super) fn mark_closed(&self) {
        self.close_tx.send_replace(true);
    }

    pub(super) async fn closed(&self) {
        let mut rx = self.close_tx.subscribe();
        // Borrowing self keeps close_tx alive throughout this wait, so the
        // channel cannot close before the reader latches its closure.
        rx.wait_for(|closed| *closed)
            .await
            .expect("SharedWriter keeps the closure sender alive");
    }

    /// Owned by the socket reader, never by a writer clone or delivery task.
    pub(super) fn read_lifetime_guard(&self) -> ReadLifetimeGuard {
        ReadLifetimeGuard(self.close_tx.clone())
    }

    pub(super) async fn write_json_line(&self, value: &Value) -> Result<(), String> {
        let mut guard = self.inner.lock().await;
        let mut bytes = serde_json::to_vec(value).map_err(|e| format!("JSON encode: {e}"))?;
        bytes.push(b'\n');
        let result = guard.write_all(&bytes).await;
        if result.is_err() {
            self.mark_closed();
        }
        result.map_err(|e| format!("write error: {e}"))
    }
}

impl Clone for SharedWriter {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            close_tx: self.close_tx.clone(),
        }
    }
}

/// Marks closure when the socket reader exits, including cancellation.
pub(super) struct ReadLifetimeGuard(tokio::sync::watch::Sender<bool>);

impl Drop for ReadLifetimeGuard {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

// ---------------------------------------------------------------------------
// Connection guard — RAII closure-based counter
// ---------------------------------------------------------------------------

/// RAII guard: calls an "up" closure on construction and a "down" closure on
/// drop.  No longer generic over an actor message type — callers pass
/// arbitrary hooks via closures.
pub(super) struct ConnectionGuard {
    down: Option<Box<dyn FnOnce() + Send>>,
}

impl ConnectionGuard {
    /// `up` is called immediately; `down` is called on drop.
    pub(super) fn new(
        up: impl FnOnce() + Send + 'static,
        down: impl FnOnce() + Send + 'static,
    ) -> Self {
        up();
        Self {
            down: Some(Box::new(down)),
        }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        if let Some(down) = self.down.take() {
            down();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ReadLifetimeGuard;

    #[test]
    fn reader_guard_latches_closure_for_current_and_future_receivers() {
        let (close_tx, current) = tokio::sync::watch::channel(false);
        let clone = close_tx.clone();
        let guard = ReadLifetimeGuard(close_tx);
        assert!(!*current.borrow());
        drop(guard);
        assert!(*current.borrow());
        assert!(*clone.subscribe().borrow());
    }
}
