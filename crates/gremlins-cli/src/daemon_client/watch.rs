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
    if request["op"] != "watch" {
        return Err("passive stream requires watch".into());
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
    fn exact_watch_acknowledgments_without_replay() {
        let request = json!({"op":"watch", "scope":"run", "id":"run", "stage_run_id":"invocation"});
        let ack = json!({"type":"watched", "scope":"run", "id":"run", "stage":null, "stage_run_id":"invocation"});
        assert!(validate_ack(&request, &ack).is_ok());
        for (key, value) in [
            ("type", json!("result")),
            ("scope", json!("stage")),
            ("id", json!("other")),
            ("stage_run_id", Value::Null),
        ] {
            let mut wrong = ack.clone();
            wrong[key] = value;
            assert!(validate_ack(&request, &wrong).is_err());
        }
    }

    #[test]
    fn legacy_replay_fields_are_ignored() {
        let base_request = json!({"op":"watch", "scope":"run", "id":"run"});
        let base_ack = json!({"type":"watched", "scope":"run", "id":"run"});
        for request_replay in [None, Some(json!(true)), Some(json!(false))] {
            for ack_replay in [
                None,
                Some(json!(true)),
                Some(json!(false)),
                Some(json!("legacy")),
            ] {
                let mut request = base_request.clone();
                let mut ack = base_ack.clone();
                if let Some(value) = request_replay.clone() {
                    request["replay"] = value;
                }
                if let Some(value) = ack_replay {
                    ack["replay"] = value;
                }
                assert!(validate_ack(&request, &ack).is_ok());
            }
        }
    }
}
