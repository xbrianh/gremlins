//! Read-only, correlation-filtered watch streams for one gremlin.
//!
//! Streams deliver only live events and are bounded and lag-tolerant.

use std::sync::Arc;

use serde_json::Value;
use tokio::io::BufReader;

use super::error_response;
use super::rpc::ReplyWriter as SharedWriter;
use super::run_registry::RunRegistry;
use crate::events::{CorrId, DispatchEvent, EventKind, ReceiverHalf, Recv, SubscriberRegistration};
use crate::executor::gremlin::validate_gremlin_id;
use crate::executor::socket;
use tokio::net::unix::OwnedReadHalf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchEffect {
    None,
    RunStarted,
    RunEnded,
    InvocationClosed,
}

/// Parent lifecycle is shared by mailbox admission and watch termination.
fn watch_parent_effect(dispatch: &DispatchEvent<EventKind>, filter: &CorrId) -> WatchEffect {
    let corr = dispatch.corr_id();
    match dispatch.kind() {
        EventKind::RunStarted { .. } if corr.run() == filter.run() => WatchEffect::RunStarted,
        EventKind::RunCompleted { .. } | EventKind::RunFailed { .. } | EventKind::RunStopped {}
            if corr.run() == filter.run() =>
        {
            WatchEffect::RunEnded
        }
        _ => WatchEffect::None,
    }
}

/// Lifecycle is independent of visibility: a parent can end an invisible selection.
fn watch_effect(dispatch: &DispatchEvent<EventKind>, filter: &CorrId) -> WatchEffect {
    let parent_effect = watch_parent_effect(dispatch, filter);
    if parent_effect != WatchEffect::None {
        return parent_effect;
    }
    let corr = dispatch.corr_id();
    match dispatch.kind() {
        EventKind::StageBoundary {
            stage,
            stage_run_id,
            active: false,
            ..
        } if corr.matches_prefix(filter)
            && filter.stage_run_id() == Some(stage_run_id.as_str())
            && corr.stage() == Some(stage.as_str())
            && corr.stage_run_id() == Some(stage_run_id.as_str()) =>
        {
            WatchEffect::InvocationClosed
        }
        _ => WatchEffect::None,
    }
}

/// Returns true after a terminal event or closure; delivery failures propagate.
async fn forward_watch(
    writer: &SharedWriter,
    filter: &CorrId,
    event: Recv<EventKind>,
) -> Result<bool, String> {
    match event {
        Recv::Event(dispatch) => {
            let frame = watch_frame(&dispatch, filter);
            let terminal = matches!(
                watch_effect(&dispatch, filter),
                WatchEffect::RunEnded | WatchEffect::InvocationClosed
            );
            if let Some(frame) = frame {
                writer.write_json_line(&frame).await?;
            }
            Ok(terminal)
        }
        Recv::Lagged(skipped) => {
            let frame = serde_json::json!({"type": "lagged", "skipped": skipped});
            writer.write_json_line(&frame).await?;
            Ok(false)
        }
        Recv::Closed => Ok(true),
    }
}

pub(super) fn retired_target_error(request: &Value) -> Option<Value> {
    // Watch retires only these aliases, not input's broader identity selectors.
    for key in ["stage_id", "execution_id"] {
        if request.get(key).is_some() {
            return Some(error_response(&format!(
                "retired '{key}' field; use 'stage_run_id'"
            )));
        }
        if request
            .get("target")
            .and_then(|target| target.get(key))
            .is_some()
        {
            return Some(error_response(&format!(
                "target.{key} is retired; use target.stage_run_id"
            )));
        }
    }
    None
}

// ── Read-only, correlation-filtered watch ─────────────────────────────

fn watch_filter(request: &Value) -> Result<CorrId, String> {
    let fields = request
        .as_object()
        .ok_or("watch request must be an object")?;
    for key in fields.keys() {
        if !matches!(key.as_str(), "op" | "corr" | "session_id" | "req_id") {
            return Err(format!("unsupported watch field '{key}'"));
        }
    }
    let corr = request
        .get("corr")
        .and_then(Value::as_str)
        .filter(|corr| !corr.is_empty())
        .ok_or("missing or invalid 'corr' field")?;
    let filter = CorrId::try_parse(corr).map_err(|error| format!("invalid watch corr: {error}"))?;
    let id = filter.run().ok_or("watch corr must include a run")?;
    validate_gremlin_id(id).map_err(|_| format!("invalid gremlin id {id:?}"))?;
    Ok(filter)
}

fn watch_frame(dispatch: &DispatchEvent<EventKind>, filter: &CorrId) -> Option<Value> {
    if !watch_selector_matches(dispatch, filter)
        || matches!(dispatch.kind(), EventKind::PromptRequest { .. })
    {
        return None;
    }
    serde_json::to_value(crate::log_record::LogRecordRef::from(dispatch)).ok()
}

fn watch_selector_matches(dispatch: &DispatchEvent<EventKind>, filter: &CorrId) -> bool {
    let corr = dispatch.corr_id();
    corr.matches_prefix(filter)
        && match dispatch.kind() {
            // Run lifecycle belongs only to the exact watched run.
            EventKind::RunStarted { .. }
            | EventKind::RunCompleted { .. }
            | EventKind::RunFailed { .. }
            | EventKind::RunStopped {}
            | EventKind::RunRemoved {} => corr.run() == filter.run(),
            _ => true,
        }
}

fn watch_accepts(dispatch: &DispatchEvent<EventKind>, filter: &CorrId) -> bool {
    watch_selector_matches(dispatch, filter)
        || matches!(
            watch_parent_effect(dispatch, filter),
            WatchEffect::RunStarted | WatchEffect::RunEnded
        )
}

/// Observe live events without acquiring an input lease.
/// Shared entry point for control and verified auxiliary socket dispatch.
pub(crate) async fn handle_watch(
    request: &Value,
    registry: &Arc<RunRegistry>,
    reader: BufReader<OwnedReadHalf>,
    writer: &SharedWriter,
) {
    if let Some(error) = retired_target_error(request) {
        let _ = writer.write_json_line(&error).await;
        return;
    }
    let filter = match watch_filter(request) {
        Ok(selection) => selection,
        Err(error) => {
            let _ = writer.write_json_line(&error_response(&error)).await;
            return;
        }
    };
    let id = filter.run().expect("validated watch id");
    if registry.get_run_store(id).await.is_none() {
        let _ = writer
            .write_json_line(&error_response(&format!("gremlin {id} is not running")))
            .await;
        return;
    }
    let bus = crate::events::init_bus();
    let registration = SubscriberRegistration::lag_tolerant(CorrId::new().with_run(id), 256);
    // Keep selector events and parent lifecycle in one ordered mailbox: the
    // latter can end an invisible selection, while sibling output must not
    // consume its lag-tolerant capacity.
    let selection = filter.clone();
    let accepts = move |event: &DispatchEvent<EventKind>| watch_accepts(event, &selection);
    let (_sub, rx) = bus
        .subscribe_filtered(registration, accepts)
        .expect("valid watch subscription");
    stream_watch(reader, writer, &filter, rx).await;
}

async fn stream_watch(
    mut reader: BufReader<OwnedReadHalf>,
    writer: &SharedWriter,
    filter: &CorrId,
    mut rx: ReceiverHalf<EventKind>,
) {
    if writer
        .write_json_line(&serde_json::json!({
            "type": "watched", "corr": filter.to_string(),
        }))
        .await
        .is_err()
    {
        return;
    }
    loop {
        tokio::select! {
            biased;
            command = socket::read_json_line(&mut reader) => {
                if let Ok(Some(command)) = command {
                    let error = retired_target_error(&command).unwrap_or_else(||
                        error_response("watch is read-only; commands are not accepted"));
                    let _ = writer.write_json_line(&error).await;
                }
                break;
            }
            event = rx.recv() => {
                if !matches!(
                    forward_watch(writer, filter, event).await,
                    Ok(false)
                ) {
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod corr_only_tests {
    use super::*;

    #[test]
    fn corr_only_preserves_all_selectors() {
        let filter = CorrId::new()
            .with_run("watch-test")
            .with_stage("worker")
            .with_task("task.child")
            .with_turn(2)
            .with_tool("tool")
            .with_attempt(3)
            .with_stage_run_id("invocation")
            .with_turn_token("token")
            .with_stage_type("agent");
        let request = serde_json::json!({
            "op": "watch", "corr": filter.to_string(),
            "session_id": "sess-test", "req_id": "request",
        });
        assert_eq!(watch_filter(&request).unwrap(), filter);
    }

    #[test]
    fn corr_only_rejects_invalid_and_runless_selectors() {
        for corr in [
            Value::Null,
            serde_json::json!(7),
            serde_json::json!({}),
            serde_json::json!(""),
            serde_json::json!("not-a-correlation"),
            serde_json::json!("s:worker"),
            serde_json::json!("r:../invalid"),
        ] {
            let request = serde_json::json!({"op": "watch", "corr": corr});
            assert!(watch_filter(&request).is_err(), "{request}");
        }
        assert!(watch_filter(&serde_json::json!({"op": "watch"})).is_err());
    }

    #[test]
    fn corr_only_rejects_legacy_and_unknown_fields() {
        for field in [
            "id",
            "scope",
            "stage",
            "stage_run_id",
            "stage_id",
            "execution_id",
            "target",
            "replay",
            "unknown",
        ] {
            for value in [
                Value::Null,
                serde_json::json!(false),
                serde_json::json!("old"),
            ] {
                let mut request = serde_json::json!({"op": "watch", "corr": "r:watch-test"});
                request[field] = value;
                assert!(watch_filter(&request).is_err(), "{request}");
            }
        }
    }

    #[tokio::test]
    async fn corr_only_acknowledges_exact_filter() {
        let filter = CorrId::new()
            .with_run("watch-test")
            .with_stage_type("agent");
        let bus = crate::events::Bus::<EventKind>::new();
        let (_sub, rx) = bus
            .subscribe(SubscriberRegistration::lag_tolerant(filter.clone(), 16))
            .unwrap();
        let (client, server) = tokio::net::UnixStream::pair().unwrap();
        let (read, write) = server.into_split();
        let expected = serde_json::json!({"type": "watched", "corr": filter.to_string()});
        let task = tokio::spawn(async move {
            stream_watch(BufReader::new(read), &SharedWriter::new(write), &filter, rx).await;
        });
        let mut reader = BufReader::new(client);
        let frame = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            socket::read_json_line(&mut reader),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(frame, expected);
        drop(reader);
        task.await.unwrap();
    }
}

#[cfg(test)]
#[path = "attachment_tests.rs"]
mod routing_tests;
