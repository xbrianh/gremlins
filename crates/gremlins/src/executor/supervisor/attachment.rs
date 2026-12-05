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
    super::input_wire::retired_target_message(request).map(|message| error_response(&message))
}

// ── Read-only, correlation-filtered watch ─────────────────────────────

fn watch_filter(request: &Value) -> Result<CorrId, String> {
    let fields = request
        .as_object()
        .ok_or("watch request must be an object")?;
    for key in fields.keys() {
        if !matches!(
            key.as_str(),
            "op" | "id" | "session_id" | "req_id" | "scope" | "stage" | "stage_run_id"
        ) {
            return Err(format!("unsupported watch field '{key}'"));
        }
    }
    let id = request
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or("missing or invalid 'id' field")?;
    validate_gremlin_id(id).map_err(|_| format!("invalid gremlin id {id:?}"))?;
    if let Some(scope) = request.get("scope") {
        if scope.as_str() != Some("run") {
            return Err("watch scope must be 'run'".into());
        }
    }
    let mut filter = CorrId::new().with_run(id);
    for key in ["stage", "stage_run_id"] {
        if let Some(value) = request.get(key) {
            let value = value
                .as_str()
                .filter(|value| !value.is_empty())
                .ok_or_else(|| format!("'{key}' must be a nonempty string"))?;
            filter = if key == "stage" {
                filter.with_stage(value)
            } else {
                filter.with_stage_run_id(value)
            };
        }
    }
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
    let id = filter.run().expect("validated watch id");
    if writer
        .write_json_line(&serde_json::json!({
            "type": "watched", "id": id, "scope": "run",
            "stage": filter.stage(), "stage_run_id": filter.stage_run_id(),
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
#[path = "attachment_tests.rs"]
mod routing_tests;
