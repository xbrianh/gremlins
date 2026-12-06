//! Passive JSONL observation through a daemon session. No input or detach commands.
use std::io::Write;
#[cfg(unix)]
use std::os::fd::AsRawFd;

use crate::daemon_client::{stream::watch_selector, DaemonSession, SessionEvent};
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
    let result = observe(&mut session, id, stage, stage_run_id).await;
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
) -> Result<(), String> {
    let events = session.take_events();
    let stdout = std::io::stdout();
    let mut output = stdout.lock();
    let corr = watch_selector(id, stage, stage_run_id);
    let subscription = match session.open_watch(corr.clone()).await {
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
            "type":"watched", "corr":corr.to_string()
        }),
    )? {
        return Ok(());
    }
    receive_events(events, subscription, &mut output, || {
        consumer_closed(&stdout)
    })
    .await
}

async fn receive_events(
    mut events: tokio::sync::mpsc::Receiver<SessionEvent>,
    subscription: u64,
    output: &mut impl Write,
    mut is_closed: impl FnMut() -> bool,
) -> Result<(), String> {
    let mut closure_check = tokio::time::interval(std::time::Duration::from_millis(100));
    loop {
        let event = tokio::select! {
            event = events.recv() => event,
            _ = closure_check.tick() => {
                // Observe stdout without injecting probe bytes, even while idle.
                if is_closed() {
                    return Ok(());
                }
                continue;
            }
        };
        let frames = match event {
            Some(SessionEvent::Subscription { id, frames }) if id == subscription => frames,
            Some(SessionEvent::SubscriptionCompleted { id }) if id == subscription => {
                return Ok(());
            }
            Some(_) => continue,
            None => return Ok(()),
        };
        for frame in frames {
            let kind = frame
                .get("type")
                .and_then(Value::as_str)
                .ok_or("malformed watch frame: missing string type")?;
            // Preserve all JSON fields, including unknown fields.
            if !write_frame(output, &frame)? {
                return Ok(());
            }
            if kind == "error" {
                return Err(frame
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("malformed watch error: missing message")
                    .to_owned());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stream_without_checkpoint_succeeds_on_completion_or_eof() {
        for completed in [false, true] {
            let (sender, events) = tokio::sync::mpsc::channel(4);
            let frames = vec![
                json!({"type":"event", "extra":{"x":1}}),
                json!({"type":"future_frame", "extra":{"x":2}}),
            ];
            sender
                .send(SessionEvent::Subscription {
                    id: 7,
                    frames: frames.clone(),
                })
                .await
                .unwrap();
            if completed {
                sender
                    .send(SessionEvent::SubscriptionCompleted { id: 7 })
                    .await
                    .unwrap();
            } else {
                drop(sender);
            }
            let mut output = Vec::new();
            assert_eq!(
                receive_events(events, 7, &mut output, || false).await,
                Ok(())
            );
            assert_eq!(
                String::from_utf8(output).unwrap(),
                format!("{}\n{}\n", frames[0], frames[1])
            );
        }
    }

    #[tokio::test]
    async fn error_stream_forwards_frame_and_fails() {
        let (sender, events) = tokio::sync::mpsc::channel(1);
        let frame = json!({"type":"error", "message":"watch failed", "extra":true});
        sender
            .send(SessionEvent::Subscription {
                id: 7,
                frames: vec![frame.clone()],
            })
            .await
            .unwrap();
        let mut output = Vec::new();
        assert_eq!(
            receive_events(events, 7, &mut output, || false).await,
            Err("watch failed".into())
        );
        assert_eq!(String::from_utf8(output).unwrap(), format!("{frame}\n"));
    }

    #[tokio::test]
    async fn error_in_middle_of_batch_stops_before_later_frames() {
        let (sender, events) = tokio::sync::mpsc::channel(1);
        let first = json!({"type":"event", "extra":{"x":1}});
        let error = json!({"type":"error", "message":"watch failed", "extra":true});
        sender
            .send(SessionEvent::Subscription {
                id: 7,
                frames: vec![
                    first.clone(),
                    error.clone(),
                    json!({"type":"event", "extra":{"x":2}}),
                ],
            })
            .await
            .unwrap();
        let mut output = Vec::new();
        assert_eq!(
            receive_events(events, 7, &mut output, || false).await,
            Err("watch failed".into())
        );
        assert_eq!(
            String::from_utf8(output).unwrap(),
            format!("{first}\n{error}\n")
        );
    }

    #[test]
    fn jsonl_preserves_unknown_fields_and_errors() {
        let mut output = Vec::new();
        let frames = [
            json!({"type":"future_frame", "extra":{"x":1}}),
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
