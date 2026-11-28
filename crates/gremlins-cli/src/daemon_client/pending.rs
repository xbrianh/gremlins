//! Bounded, connection-owned reply matching. This owner never writes or resends.
//! Request IDs must be unique for the lifetime of the connection.
use std::collections::HashMap;

use serde_json::Value;
use tokio::sync::oneshot;

pub(crate) type Reply = Result<Value, String>;
pub(crate) type ReplyReceiver = oneshot::Receiver<Reply>;

#[derive(Clone, Copy)]
pub(crate) enum ReplyMode {
    Response,
    /// `queued` is provisional; only delivered/dropped/error completes input.
    Receipt,
}

struct Waiter {
    mode: ReplyMode,
    reply: oneshot::Sender<Reply>,
}

/// Keep this owner with the connection reader so aborting/dropping that reader
/// fails all outstanding waiters. Disconnect is permanent; use a new owner for
/// a replacement connection. A cancelled receiver does not release its slot
/// until its response arrives, avoiding unbounded in-flight writes.
pub(crate) struct PendingReplies {
    capacity: usize,
    waiters: HashMap<String, Waiter>,
    closed: Option<String>,
}

impl PendingReplies {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            waiters: HashMap::new(),
            closed: None,
        }
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.closed.is_some()
    }

    /// Register before writing. Rejection must prevent the corresponding write.
    pub(crate) fn register(
        &mut self,
        id: String,
        mode: ReplyMode,
    ) -> Result<ReplyReceiver, String> {
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }
        if self.waiters.contains_key(&id) {
            return Err("duplicate pending request ID".into());
        }
        if self.waiters.len() >= self.capacity {
            return Err("too many pending requests".into());
        }
        let (reply, receiver) = oneshot::channel();
        self.waiters.insert(id, Waiter { mode, reply });
        Ok(receiver)
    }

    /// Returns false for unsolicited/malformed frames without consuming a waiter.
    /// Receipt errors and drops fail input; response-mode frames stay raw.
    pub(crate) fn resolve(&mut self, frame: Value) -> bool {
        let Some(id) = frame["req_id"].as_str() else {
            return false;
        };
        let Some(waiter) = self.waiters.get(id) else {
            return false;
        };
        if matches!(waiter.mode, ReplyMode::Receipt) {
            match frame["type"].as_str() {
                Some("queued") => return true,
                Some("delivered" | "dropped" | "error") => {}
                _ => return false,
            }
        }
        let waiter = self.waiters.remove(id).expect("matched waiter");
        let reply = if matches!(waiter.mode, ReplyMode::Receipt)
            && matches!(frame["type"].as_str(), Some("dropped" | "error"))
        {
            Err(frame["message"]
                .as_str()
                .filter(|message| !message.trim().is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("input {}", frame["type"].as_str().unwrap())))
        } else {
            Ok(frame)
        };
        let _ = waiter.reply.send(reply);
        true
    }

    /// Write failure, EOF, shutdown, and explicit retirement all use this path.
    /// Nothing survives to be retried on another connection.
    pub(crate) fn disconnect(&mut self, error: impl Into<String>) {
        let error = self.closed.get_or_insert_with(|| error.into()).clone();
        for (_, waiter) in self.waiters.drain() {
            let _ = waiter.reply.send(Err(error.clone()));
        }
    }
}

impl Drop for PendingReplies {
    fn drop(&mut self) {
        self.disconnect("connection closed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn out_of_order_replies_are_matched_by_id_and_preserved() {
        let mut owner = PendingReplies::new(2);
        let a = owner.register("a".into(), ReplyMode::Response).unwrap();
        let b = owner.register("b".into(), ReplyMode::Response).unwrap();
        let second = json!({"type":"result", "req_id":"b", "extra":42});
        assert!(owner.resolve(second.clone()));
        assert_eq!(b.await.unwrap().unwrap(), second);
        let first = json!({"type":"error", "req_id":"a", "message":"native"});
        assert!(owner.resolve(first.clone()));
        assert_eq!(a.await.unwrap().unwrap(), first);
        assert!(!owner.resolve(first));
    }

    #[tokio::test]
    async fn queued_receipt_keeps_slot_and_does_not_block_other_replies() {
        let mut owner = PendingReplies::new(2);
        let mut a = owner.register("a".into(), ReplyMode::Receipt).unwrap();
        let b = owner.register("b".into(), ReplyMode::Response).unwrap();
        for _ in 0..2 {
            assert!(owner.resolve(json!({"type":"queued", "req_id":"a"})));
            assert!(matches!(
                a.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        assert!(owner.register("c".into(), ReplyMode::Response).is_err());
        assert!(owner.resolve(json!({"type":"result", "req_id":"b"})));
        assert!(b.await.unwrap().is_ok());
        let delivered = json!({"type":"delivered", "req_id":"a"});
        assert!(owner.resolve(delivered.clone()));
        assert_eq!(a.await.unwrap().unwrap(), delivered);
    }

    #[tokio::test]
    async fn receipt_failures_report_message_or_fallback_and_release_slot() {
        for kind in ["dropped", "error"] {
            for message in [
                Value::Null,
                json!(""),
                json!("  "),
                json!(42),
                json!("native rejection"),
            ] {
                let mut owner = PendingReplies::new(1);
                let rx = owner.register("a".into(), ReplyMode::Receipt).unwrap();
                let frame = json!({"type":kind, "req_id":"a", "message":message});
                assert!(owner.resolve(frame.clone()));
                let expected = if message == "native rejection" {
                    "native rejection".to_owned()
                } else {
                    format!("input {kind}")
                };
                assert_eq!(rx.await.unwrap().unwrap_err(), expected);
                assert!(!owner.resolve(frame));
                assert!(owner.register("b".into(), ReplyMode::Receipt).is_ok());
            }
        }
    }

    #[tokio::test]
    async fn bounded_duplicate_and_malformed_frames_do_not_steal_waiters() {
        let mut owner = PendingReplies::new(1);
        let mut a = owner.register("a".into(), ReplyMode::Receipt).unwrap();
        assert!(owner.register("a".into(), ReplyMode::Response).is_err());
        assert!(owner.register("b".into(), ReplyMode::Response).is_err());
        for frame in [
            json!({"type":"delivered"}),
            json!({"req_id":42}),
            json!({"type":"delivered", "req_id":"unknown"}),
            json!({"type":"event", "req_id":"a"}),
        ] {
            assert!(!owner.resolve(frame));
        }
        assert!(matches!(
            a.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        drop(a);
        // Caller cancellation cannot bypass the in-flight bound.
        assert!(owner.register("b".into(), ReplyMode::Response).is_err());
    }

    #[tokio::test]
    async fn disconnect_and_drop_fail_all_without_reopening_or_resend() {
        for explicit in [true, false] {
            let mut owner = PendingReplies::new(2);
            let a = owner.register("a".into(), ReplyMode::Receipt).unwrap();
            let b = owner.register("b".into(), ReplyMode::Response).unwrap();
            owner.resolve(json!({"type":"queued", "req_id":"a"}));
            if explicit {
                assert!(!owner.is_failed());
                owner.disconnect("offline");
                assert!(owner.is_failed());
                owner.disconnect("second error");
                assert!(owner.register("c".into(), ReplyMode::Response).is_err());
                assert!(!owner.resolve(json!({"type":"delivered", "req_id":"a"})));
            }
            drop(owner);
            let expected = if explicit {
                "offline"
            } else {
                "connection closed"
            };
            assert_eq!(a.await.unwrap().unwrap_err(), expected);
            assert_eq!(b.await.unwrap().unwrap_err(), expected);
        }
    }
}
