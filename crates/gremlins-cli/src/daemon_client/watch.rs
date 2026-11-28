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

pub(crate) async fn open(session: String, request: Value) -> Result<stream::Opened, String> {
    if !matches!(request["op"].as_str(), Some("watch" | "log")) {
        return Err("passive stream requires watch or log".into());
    }
    // Logs have no acknowledgment: history/checkpoint is the first frame.
    if request["op"] == "log" {
        return transport::open_stream(session, request).await;
    }
    let (mut frames, reader) = transport::open_stream(session, request.clone()).await?;
    let mut guard = ReaderGuard(Some(reader));
    let result = match frames.recv().await {
        Some(ack) => validate_ack(&request, &ack),
        None => Err("connection closed before subscription acknowledgment".into()),
    };
    if let Err(error) = result {
        let reader = guard.0.take().unwrap();
        reader.abort();
        let _ = reader.await;
        return Err(error);
    }
    Ok((frames, guard.0.take().unwrap()))
}

fn validate_ack(request: &Value, ack: &Value) -> Result<(), String> {
    if ack["type"] == "error" {
        return Err(ack["message"]
            .as_str()
            .unwrap_or("subscription rejected")
            .into());
    }
    let valid = match request["op"].as_str() {
        Some("watch") => {
            ack["type"] == "watched"
                && ack["scope"] == request["scope"]
                && ack["id"] == request["id"]
                && ack["replay"] == request.get("replay").unwrap_or(&Value::Bool(false)).clone()
                && ["stage", "stage_run_id"]
                    .iter()
                    .all(|key| ack[*key] == request[*key])
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(format!("unexpected subscription acknowledgment: {ack}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn exact_watch_and_log_acknowledgments() {
        let request = json!({"op":"watch", "scope":"run", "id":"run", "stage_run_id":"invocation", "replay":true});
        let ack = json!({"type":"watched", "scope":"run", "id":"run", "stage":null, "stage_run_id":"invocation", "replay":true});
        assert!(validate_ack(&request, &ack).is_ok());
        for (key, value) in [
            ("type", json!("result")),
            ("scope", json!("stage")),
            ("id", json!("other")),
            ("stage_run_id", Value::Null),
            ("replay", json!(false)),
        ] {
            let mut wrong = ack.clone();
            wrong[key] = value;
            assert!(validate_ack(&request, &wrong).is_err());
        }
    }
}
