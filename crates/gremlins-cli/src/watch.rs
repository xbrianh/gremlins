//! Passive JSONL observation through a daemon session. No input or detach commands.
use std::io::Write;
#[cfg(unix)]
use std::os::fd::AsRawFd;

use crate::daemon_client::{DaemonSession, SessionEvent};
use gremlins::executor::gremlin::validate_gremlin_id;
use serde_json::{json, Value};

#[cfg(unix)]
fn consumer_closed(stdout: &std::io::Stdout) -> bool {
    let mut fd = libc::pollfd {
        fd: stdout.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: fd points to one initialized pollfd for the duration of poll.
    (unsafe { libc::poll(&mut fd, 1, 0) > 0 })
        && fd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0
}

#[cfg(not(unix))]
fn consumer_closed(_stdout: &std::io::Stdout) -> bool {
    false
}

pub(crate) async fn run(
    id: &str,
    stage: Option<&str>,
    stage_run_id: Option<&str>,
    snapshot: bool,
) -> Result<(), String> {
    validate_gremlin_id(id).map_err(|_| format!("invalid gremlin id {id:?}"))?;
    for (key, value) in [("stage", stage), ("stage_run_id", stage_run_id)] {
        if value.is_some_and(|value| value.trim().is_empty()) {
            return Err(format!("'{key}' must be a nonempty string"));
        }
    }
    gremlins::config::init_global().map_err(|error| error.to_string())?;
    // SIGINT retains its default disposition, including under backpressure.
    let mut session = crate::spawn::connect().await?;
    let result = observe(&mut session, id, stage, stage_run_id, snapshot).await;
    session.close().await;
    result
}

fn write_frame(output: &mut impl Write, frame: &Value) -> Result<bool, String> {
    let line = format!("{frame}\n");
    match output
        .write_all(line.as_bytes())
        .and_then(|_| output.flush())
    {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => Ok(false),
        Err(error) => Err(format!("write watch stdout: {error}")),
    }
}

async fn observe(
    session: &mut DaemonSession,
    id: &str,
    stage: Option<&str>,
    stage_run_id: Option<&str>,
    snapshot: bool,
) -> Result<(), String> {
    let mut events = session.take_events();
    let stdout = std::io::stdout();
    let mut output = stdout.lock();
    let subscription = match session
        .open_watch(
            id.to_owned(),
            stage.map(str::to_owned),
            stage_run_id.map(str::to_owned),
        )
        .await
    {
        Ok(subscription) => subscription,
        Err(error) => {
            if !write_frame(&mut output, &json!({"type":"error", "message":error}))? {
                return Ok(());
            }
            return Err(error);
        }
    };
    // The session validates and consumes the acknowledgment before returning.
    if !write_frame(
        &mut output,
        &json!({
            "type":"watched", "scope":"run", "id":id, "replay":true,
            "stage":stage, "stage_run_id":stage_run_id
        }),
    )? {
        return Ok(());
    }
    let mut checkpoint_seen = false;
    let mut closure_check = tokio::time::interval(std::time::Duration::from_millis(100));
    loop {
        let event = tokio::select! {
            event = events.recv() => event,
            _ = closure_check.tick() => {
                // Observe stdout without injecting probe bytes, even while idle.
                if consumer_closed(&stdout) {
                    return Ok(());
                }
                continue;
            }
        };
        let frame = match event {
            Some(SessionEvent::Subscription { id, frame }) if id == subscription => frame,
            Some(SessionEvent::SubscriptionCompleted { id }) if id == subscription => {
                return if checkpoint_seen {
                    Ok(())
                } else {
                    Err("executor closed connection before replay checkpoint".into())
                };
            }
            Some(_) => continue,
            None => {
                return if checkpoint_seen {
                    Ok(())
                } else {
                    Err("executor closed connection before replay checkpoint".into())
                }
            }
        };
        let kind = frame
            .get("type")
            .and_then(Value::as_str)
            .ok_or("malformed watch frame: missing string type")?;
        let checkpoint = kind == "replay_checkpoint";
        if checkpoint {
            if frame["scope"] != "run"
                || frame["id"] != id
                || frame["stage"] != json!(stage)
                || frame["stage_run_id"] != json!(stage_run_id)
                || !frame["complete"].is_boolean()
                || !frame["through_sequence"].is_u64()
                || !frame["evicted_through_sequence"].is_u64()
            {
                return Err(format!("unexpected replay checkpoint: {frame}"));
            }
            checkpoint_seen = true;
        }
        // Preserve all JSON fields, including unknown fields, gaps, and checkpoints.
        if !write_frame(&mut output, &frame)? {
            return Ok(());
        }
        if kind == "error" {
            return Err(frame
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("malformed watch error: missing message")
                .to_owned());
        }
        if snapshot && checkpoint {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jsonl_preserves_unknown_fields_and_errors() {
        let mut output = Vec::new();
        let frames = [
            json!({"type":"replay_checkpoint", "complete":false, "extra":{"x":1}}),
            json!({"type":"error", "message":"watch failed", "extra":true}),
        ];
        for frame in &frames {
            assert!(write_frame(&mut output, frame).unwrap());
        }
        let text = String::from_utf8(output).unwrap();
        let decoded: Vec<Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(decoded, frames);
        assert!(text.ends_with('\n'));
    }

    #[test]
    fn broken_pipe_is_a_clean_exit() {
        struct Closed;
        impl Write for Closed {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        assert!(!write_frame(&mut Closed, &json!({"type":"event"})).unwrap());
    }
}
