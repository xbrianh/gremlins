//! Supervisor reply correlation over the domain-neutral socket writer.

use std::borrow::Cow;

use gremlins_magic_bus::connection::{ReadLifetimeGuard, SharedWriter};
use serde_json::Value;

#[derive(Clone)]
pub(crate) struct ReplyWriter {
    transport: SharedWriter,
    reply_id: Option<Value>,
}

impl ReplyWriter {
    pub(crate) fn new(inner: tokio::net::unix::OwnedWriteHalf) -> Self {
        Self {
            transport: SharedWriter::new(inner),
            reply_id: None,
        }
    }

    /// Scope correlation to this clone, not the shared connection.
    pub(super) fn for_request(&self, request: &Value) -> Self {
        Self {
            transport: self.transport.clone(),
            reply_id: request.get("req_id").cloned(),
        }
    }

    pub(super) async fn write_json_line(&self, value: &Value) -> Result<(), String> {
        self.transport
            .write_json_line(&reply_envelope(value, self.reply_id.as_ref()))
            .await
    }

    pub(super) fn mark_closed(&self) {
        self.transport.mark_closed();
    }

    pub(super) async fn closed(&self) {
        self.transport.closed().await;
    }

    pub(super) fn read_lifetime_guard(&self) -> ReadLifetimeGuard {
        self.transport.read_lifetime_guard()
    }
}

fn reply_envelope<'a>(value: &'a Value, reply_id: Option<&Value>) -> Cow<'a, Value> {
    if matches!(
        value.get("type").and_then(Value::as_str),
        Some("ok" | "error")
    ) && value.get("req_id").is_none()
    {
        if let Some(id) = reply_id {
            let mut reply = value.clone();
            reply["req_id"] = id.clone();
            return Cow::Owned(reply);
        }
    }
    Cow::Borrowed(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn envelope_only_correlates_unidentified_rpc_replies() {
        for id in [
            json!(null),
            json!(42),
            json!("request"),
            json!({"opaque":true}),
        ] {
            for kind in ["ok", "error"] {
                let value = json!({"type":kind});
                assert_eq!(reply_envelope(&value, Some(&id))["req_id"], id);
                assert!(value.get("req_id").is_none());
            }
            for value in [
                json!({"type":"stream_chunk"}),
                json!({"type":"queued"}),
                json!({"type":"error", "req_id":null}),
                json!({"type":"ok", "req_id":"explicit"}),
                json!({}),
            ] {
                assert_eq!(reply_envelope(&value, Some(&id)).as_ref(), &value);
            }
        }
        let value = json!({"type":"ok"});
        assert_eq!(reply_envelope(&value, None).as_ref(), &value);
    }
}
