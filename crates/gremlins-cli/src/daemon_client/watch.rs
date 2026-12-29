//! Passive subscription policy. Raw sockets live in transport.
use super::{stream, transport};
use serde_json::Value;
use tokio::task::JoinHandle;

// Own the reader even while awaiting its acknowledgment: cancellation must not
// detach it. Transfer ownership only after successful validation.
struct ReaderGuard(Option<JoinHandle<()>>);
impl Drop for ReaderGuard {
    fn drop(&mut self) {
        if let Some(reader) = &self.0 {
            reader.abort();
        }
    }
}

pub(crate) async fn open(session: String, request: Value) -> stream::OpenResult {
    if request["op"] != "watch" {
        return Err("passive stream requires watch".into());
    }
    let (mut frames, reader) = transport::open_stream(session, request.clone()).await?;
    let mut guard = ReaderGuard(Some(reader));
    let result = match frames.recv().await {
        Some(Ok(ack)) => validate_ack(&request, &ack),
        Some(Err(error)) => Err(error.into()),
        None => Err("connection closed before subscription acknowledgment".into()),
    };
    match result {
        Ok(()) => Ok((frames, guard.0.take().unwrap())),
        Err(error) => {
            let reader = guard.0.take().unwrap();
            reader.abort();
            let _ = reader.await;
            Err(error)
        }
    }
}

fn validate_ack(request: &Value, ack: &Value) -> Result<(), stream::OpenError> {
    if ack["type"] == "error" {
        let message = ack["message"]
            .as_str()
            .unwrap_or("subscription rejected")
            .to_owned();
        return Err(if ack["reason"] == "not_running" {
            stream::OpenError::NotRunning(message)
        } else {
            stream::OpenError::Other(message)
        });
    }
    let valid = match request["op"].as_str() {
        Some("watch") => {
            ack["type"] == "watched"
                && request["corr"].as_str().is_some()
                && ack["corr"].as_str() == request["corr"].as_str()
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(format!("unexpected subscription acknowledgment: {ack}").into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn exact_watch_acknowledgments() {
        let request = json!({"op":"watch", "corr":"r:run:s:stage:x:invocation"});
        let ack = json!({"type":"watched", "corr":"r:run:s:stage:x:invocation"});
        assert!(validate_ack(&request, &ack).is_ok());
        for (key, value) in [
            ("type", json!("result")),
            ("corr", json!("r:other:s:stage:x:invocation")),
            ("corr", json!("r:run")),
            ("corr", Value::Null),
            ("corr", json!(42)),
        ] {
            let mut wrong = ack.clone();
            wrong[key] = value;
            assert!(validate_ack(&request, &wrong).is_err());
        }
        for missing in [
            json!({"type":"watched"}),
            json!({"type":"watched", "scope":"run", "id":"run", "stage":"stage", "stage_run_id":"invocation"}),
        ] {
            assert!(validate_ack(&request, &missing).is_err());
        }
        for invalid in [Value::Null, json!(42)] {
            let request = json!({"op":"watch", "corr":invalid});
            let ack = json!({"type":"watched", "corr":invalid});
            assert!(validate_ack(&request, &ack).is_err());
        }
        assert!(validate_ack(&json!({"op":"watch"}), &json!({"type":"watched"})).is_err());
    }
}
