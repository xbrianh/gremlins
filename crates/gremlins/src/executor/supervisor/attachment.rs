//! Read-only, correlation-filtered watch streams for one gremlin.
//!
//! Streams deliver only live events and are bounded and lag-tolerant.

use std::sync::Arc;

use serde_json::Value;
use tokio::io::BufReader;

use super::error_response;
use super::rpc::ReplyWriter as SharedWriter;
use super::run_registry::RunRegistry;
use crate::executor::gremlin::validate_gremlin_id;
use crate::executor::socket;
use gremlins_magic_bus::connection::BusSubGuard;
use gremlins_magic_bus::{DispatchEvent, EventKind, Recv};
use tokio::net::unix::OwnedReadHalf;

// ── Wire types ──────────────────────────────────────────────────────────

/// Lifecycle and lag frames for a watch subscriber.
#[derive(Debug, serde::Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum RunEvent {
    StageBoundary {
        id: String,
        stage_run_id: String,
        stage: String,
        stage_type: String,
        active: bool,
    },
    StageTransition {
        id: String,
        stage: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        sub_stage: Option<String>,
    },
    RunCompleted {
        id: String,
        exit_code: i32,
    },
    RunFailed {
        id: String,
        exit_code: i32,
        error: Option<String>,
    },
    RunStopped {
        id: String,
    },
    Lagged {
        skipped: u64,
    },
}

impl RunEvent {
    fn from_kind(kind: &EventKind) -> Option<Self> {
        match kind {
            EventKind::StageBoundary {
                id,
                stage_run_id,
                stage,
                stage_type,
                active,
            } => Some(Self::StageBoundary {
                id: id.clone(),
                stage_run_id: stage_run_id.clone(),
                stage: stage.clone(),
                stage_type: stage_type.clone(),
                active: *active,
            }),
            EventKind::StageTransition {
                id,
                stage,
                sub_stage,
            } => Some(Self::StageTransition {
                id: id.clone(),
                stage: stage.clone(),
                sub_stage: sub_stage.clone(),
            }),
            EventKind::RunCompleted { id, exit_code } => Some(Self::RunCompleted {
                id: id.clone(),
                exit_code: *exit_code,
            }),
            EventKind::RunFailed {
                id,
                exit_code,
                error,
            } => Some(Self::RunFailed {
                id: id.clone(),
                exit_code: *exit_code,
                error: error.clone(),
            }),
            EventKind::RunStopped { id } => Some(Self::RunStopped { id: id.clone() }),
            _ => None,
        }
    }
}

/// Watch display frames retain the bus wire schema; lifecycle frames remain RunEvent.
fn run_display_kind(kind: &EventKind) -> bool {
    kind.is_chat_event()
        || matches!(
            kind,
            EventKind::StreamReset
                | EventKind::SkillLoaded { .. }
                | EventKind::ExecOutput { .. }
                | EventKind::LogLine { .. }
        )
}

fn run_kind_frame(kind: &EventKind) -> Option<Value> {
    if run_display_kind(kind) {
        serde_json::to_value(kind).ok()
    } else {
        RunEvent::from_kind(kind).and_then(|event| serde_json::to_value(event).ok())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchEffect {
    None,
    RunStarted,
    RunEnded,
    InvocationClosed,
}

/// Parent lifecycle is shared by mailbox admission and watch termination.
fn watch_parent_effect(
    dispatch: &DispatchEvent<EventKind>,
    filter: &gremlins_magic_bus::CorrId,
) -> WatchEffect {
    let corr = dispatch.corr_id();
    match dispatch.kind() {
        EventKind::RunStarted { id, .. }
            if corr.run() == filter.run() && filter.run() == Some(id.as_str()) =>
        {
            WatchEffect::RunStarted
        }
        EventKind::RunCompleted { id, .. }
        | EventKind::RunFailed { id, .. }
        | EventKind::RunStopped { id }
            if corr.run() == filter.run() && filter.run() == Some(id.as_str()) =>
        {
            WatchEffect::RunEnded
        }
        _ => WatchEffect::None,
    }
}

/// Lifecycle is independent of visibility: a parent can end an invisible selection.
fn watch_effect(
    dispatch: &DispatchEvent<EventKind>,
    filter: &gremlins_magic_bus::CorrId,
) -> WatchEffect {
    let parent_effect = watch_parent_effect(dispatch, filter);
    if parent_effect != WatchEffect::None {
        return parent_effect;
    }
    let corr = dispatch.corr_id();
    match dispatch.kind() {
        EventKind::StageBoundary {
            id,
            stage,
            stage_run_id,
            active: false,
            ..
        } if corr.matches_prefix(filter)
            && filter.stage_run_id() == Some(stage_run_id.as_str())
            && corr.run() == Some(id.as_str())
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
    filter: &gremlins_magic_bus::CorrId,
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
            let frame = serde_json::to_value(RunEvent::Lagged { skipped })
                .map_err(|error| error.to_string())?;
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

fn watch_filter(request: &Value) -> Result<gremlins_magic_bus::CorrId, String> {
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
    let mut filter = gremlins_magic_bus::CorrId::new().with_run(id);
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

fn watch_frame(
    dispatch: &DispatchEvent<EventKind>,
    filter: &gremlins_magic_bus::CorrId,
) -> Option<Value> {
    let corr = dispatch.corr_id();
    if !corr.matches_prefix(filter) {
        return None;
    }
    // A matching watch selector always includes a run.
    debug_assert!(corr.run().is_some());
    let run = corr
        .run()
        .filter(|run| event_run_id_matches(dispatch.kind(), run))?;
    if matches!(dispatch.kind(), EventKind::PromptRequest { .. }) {
        return None;
    }
    let mut frame = if matches!(dispatch.kind(), EventKind::RunStarted { .. }) {
        serde_json::to_value(dispatch.kind()).ok()?
    } else {
        run_kind_frame(dispatch.kind())?
    };
    frame["run_id"] = serde_json::json!(run);
    if let Some(stage) = corr.stage() {
        // Display transitions can name an enclosing stage. Keep that payload
        // intact and expose the leaf invocation route separately when needed.
        if frame.get("stage").is_some_and(|value| value != stage) {
            frame["correlation_stage"] = serde_json::json!(stage);
        } else {
            frame["stage"] = serde_json::json!(stage);
        }
    }
    if let Some(stage_run_id) = corr.stage_run_id() {
        frame["stage_run_id"] = serde_json::json!(stage_run_id);
    }
    apply_watch_stage_type_fallback(&mut frame, corr);
    if let Some(turn) = corr.turn_token() {
        frame["correlation_turn"] = serde_json::json!(turn);
    }
    Some(frame)
}

fn apply_watch_stage_type_fallback(frame: &mut Value, corr: &gremlins_magic_bus::CorrId) {
    if frame.get("stage_type").is_none() {
        if let Some(stage_type) = corr.stage_type() {
            frame["stage_type"] = serde_json::json!(stage_type);
        }
    }
}

fn watch_accepts(dispatch: &DispatchEvent<EventKind>, filter: &gremlins_magic_bus::CorrId) -> bool {
    dispatch.corr_id().matches_prefix(filter)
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
    let bus = gremlins_magic_bus::init_bus();
    let registration = gremlins_magic_bus::SubscriberRegistration::lag_tolerant(
        gremlins_magic_bus::CorrId::new().with_run(id),
        256,
    );
    // Keep selector events and parent lifecycle in one ordered mailbox: the
    // latter can end an invisible selection, while sibling output must not
    // consume its lag-tolerant capacity.
    let selection = filter.clone();
    let accepts = move |event: &DispatchEvent<EventKind>| watch_accepts(event, &selection);
    let (sub, rx) = bus
        .subscribe_filtered(registration, accepts)
        .expect("valid watch subscription");
    let _guard = BusSubGuard::new(sub);
    stream_watch(reader, writer, &filter, rx).await;
}

async fn stream_watch(
    mut reader: BufReader<OwnedReadHalf>,
    writer: &SharedWriter,
    filter: &gremlins_magic_bus::CorrId,
    mut rx: gremlins_magic_bus::ReceiverHalf<EventKind>,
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

/// Returns `true` when `kind` carries an id matching `target`.
/// Every `EventKind` variant must appear in one arm — nothing falls through.
fn event_run_id_matches(kind: &EventKind, target: &str) -> bool {
    match kind {
        EventKind::RunStarted { id, .. }
        | EventKind::RunCompleted { id, .. }
        | EventKind::RunFailed { id, .. }
        | EventKind::RunStopped { id }
        | EventKind::RunRemoved { id }
        | EventKind::TokenUsage { id, .. }
        | EventKind::StageTransition { id, .. }
        | EventKind::Bail { id, .. }
        | EventKind::LogLine { id, .. }
        | EventKind::StageBoundary { id, .. }
        | EventKind::ExecOutput { id, .. }
        | EventKind::SkillLoaded { id, .. }
        | EventKind::OperatorMessage { id, .. }
        | EventKind::PromptRequest { id, .. } => id == target,
        // Variants that carry no per-run id: match everything.
        EventKind::ModelCallUsage { .. }
        | EventKind::TurnStarted { .. }
        | EventKind::StreamChunk { .. }
        | EventKind::ReasoningChunk { .. }
        | EventKind::TurnComplete { .. }
        | EventKind::ToolOutputChunk { .. }
        | EventKind::ToolResult { .. }
        | EventKind::StreamReset
        | EventKind::Done { .. }
        | EventKind::Ended { .. }
        | EventKind::Error { .. }
        | EventKind::SystemWarning { .. }
        | EventKind::TaskProgress { .. } => true,
    }
}

#[cfg(test)]
#[path = "attachment_tests.rs"]
mod routing_tests;
