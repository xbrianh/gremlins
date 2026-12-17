//! A launch-scoped receipt, independent of display subscriptions and run ownership.
use super::{check, transport, LaunchOptions};
use std::io::Write;

pub(crate) async fn launch_wait(options: LaunchOptions) -> Result<i32, String> {
    let mut reader = transport::open_dedicated(options.request(true)).await?;
    let ack = reader
        .next_frame()
        .await?
        .ok_or("executor disconnected before launch acknowledgement")?;
    check(&ack)?;
    let id = ack["id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or("launch acknowledgement missing run ID")?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .map_err(|error| error.to_string())?;
    {
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{id}").map_err(|error| error.to_string())?;
        stdout.flush().map_err(|error| error.to_string())?;
    }
    tokio::select! {
        _ = interrupt.recv() => Ok(130),
        frame = reader.next_frame() => {
            let frame = frame?.ok_or("executor disconnected without a confirmed outcome")?;
            if frame["type"] != "launch_outcome" || frame["id"] != id {
                return Err("invalid launch outcome receipt".into());
            }
            match frame["outcome"].as_str() {
                Some("success") => Ok(0),
                Some("failure") => Ok(1),
                Some("bail") => Ok(3),
                Some("stopped") => Ok(4),
                _ => Err("unconfirmed launch outcome".into()),
            }
        }
    }
}
