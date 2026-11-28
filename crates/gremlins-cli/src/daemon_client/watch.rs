//! Raw passive watch handshake and frame forwarding.
use gremlins::executor::socket;
use serde_json::{json, Value};
use tokio::{io::BufReader, sync::mpsc};

pub(crate) async fn follow_watch(
    mut stream: tokio::net::UnixStream,
    session_id: &str,
    id: &str,
    stage: Option<&str>,
    stage_run_id: Option<&str>,
    replay: bool,
) -> Result<(mpsc::Receiver<Value>, tokio::task::JoinHandle<()>), String> {
    let mut request =
        json!({"op":"watch", "scope":"run", "id":id, "session_id":session_id, "replay":replay});
    for (key, value) in [("stage", stage), ("stage_run_id", stage_run_id)] {
        if let Some(value) = value {
            request[key] = json!(value);
        }
    }
    socket::write_json_line(&mut stream, &request).await?;
    let mut reader = BufReader::new(stream);
    let ack = socket::read_json_line(&mut reader)
        .await?
        .ok_or("executor closed connection before watch acknowledgment")?;
    if ack["type"] == "error" {
        return Err(ack["message"].as_str().unwrap_or("watch failed").to_owned());
    }
    if ack["type"] != "watched"
        || ack["scope"] != "run"
        || ack["id"] != id
        || ack["replay"] != replay
        || ack.get("stage") != Some(&json!(stage))
        || ack.get("stage_run_id") != Some(&json!(stage_run_id))
    {
        return Err(format!("unexpected watch acknowledgment: {ack}"));
    }
    let (tx, rx) = mpsc::channel(256);
    let handle = tokio::spawn(async move {
        while let Some(frame) = socket::read_json_line(&mut reader).await.ok().flatten() {
            if tx.send(frame).await.is_err() {
                break;
            }
        }
    });
    Ok((rx, handle))
}
