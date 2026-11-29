//! Read-only, correlation-filtered watch streams for one gremlin.
//!
//! Native history and live display share ordering, metadata, and terminal rules.
//! Streams are bounded and lag-tolerant, with explicit gap reports.

use std::sync::Arc;

use serde_json::Value;
use tokio::io::BufReader;

use super::error_response;
use super::rpc::ReplyWriter as SharedWriter;
use super::run_registry::RunRegistry;
use crate::executor::gremlin::validate_gremlin_id;
use crate::executor::socket;
use gremlins_magic_bus::connection::BusSubGuard;
use gremlins_magic_bus::{DispatchEvent, EventKind, HistorySnapshot, Recv};
use tokio::net::unix::OwnedReadHalf;

// ── Watch display frames ────────────────────────────────────────────────

fn run_display_kind(kind: &EventKind) -> bool {
    kind.is_chat_event()
        || matches!(
            kind,
            EventKind::StreamReset
                | EventKind::SkillLoaded { .. }
                | EventKind::ExecOutput { .. }
                | EventKind::LogLine { .. }
                | EventKind::RunStarted { .. }
                | EventKind::StageBoundary { .. }
                | EventKind::StageTransition { .. }
                | EventKind::RunCompleted { .. }
                | EventKind::RunFailed { .. }
                | EventKind::RunStopped { .. }
        )
}

fn run_kind_frame(kind: &EventKind) -> Option<Value> {
    if !run_display_kind(kind) {
        return None;
    }
    let mut frame = serde_json::to_value(kind).ok()?;
    // Watch historically includes null here; the bus omits absent errors.
    if matches!(kind, EventKind::RunFailed { error: None, .. }) {
        frame["error"] = Value::Null;
    }
    Some(frame)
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

async fn write_history(
    writer: &SharedWriter,
    filter: &gremlins_magic_bus::CorrId,
    metadata: &WatchMetadata,
    history: HistorySnapshot<EventKind>,
    tails: Vec<Value>,
) -> Result<bool, String> {
    if !history.complete {
        writer
            .write_json_line(&serde_json::json!({
                "type": "history_gap",
                "id": filter.run(), "scope": "run",
                "stage": filter.stage(), "stage_run_id": filter.stage_run_id(),
                "reason": "history_incomplete",
                "through_sequence": history.through_sequence,
                "evicted_through_sequence": history.evicted_through_sequence,
            }))
            .await?;
        // Disk tails are unscoped snapshots, not a bridge across the bus gap.
        // They can overlap retained/live output and never establish coverage.
        for tail in tails {
            writer.write_json_line(&tail).await?;
        }
    }
    let mut run_terminal = false;
    let mut invocation_terminal = false;
    for dispatch in history.events {
        let frame = metadata.frame(&dispatch, filter);
        match watch_effect(&dispatch, filter) {
            WatchEffect::None => {}
            WatchEffect::RunStarted => run_terminal = false,
            WatchEffect::RunEnded => run_terminal = true,
            WatchEffect::InvocationClosed => invocation_terminal = true,
        }
        if let Some(value) = frame {
            writer.write_json_line(&value).await?;
        }
    }
    let mut checkpoint = serde_json::json!({
        "type": "replay_checkpoint", "id": filter.run(), "scope": "run",
        "stage": filter.stage(), "stage_run_id": filter.stage_run_id(),
    });
    checkpoint["complete"] = serde_json::json!(history.complete);
    checkpoint["through_sequence"] = serde_json::json!(history.through_sequence);
    checkpoint["evicted_through_sequence"] = serde_json::json!(history.evicted_through_sequence);
    writer.write_json_line(&checkpoint).await?;
    Ok(run_terminal || invocation_terminal)
}

/// Returns true after a terminal event or closure; delivery failures propagate.
async fn forward_watch(
    writer: &SharedWriter,
    filter: &gremlins_magic_bus::CorrId,
    metadata: &WatchMetadata,
    event: Recv<EventKind>,
) -> Result<bool, String> {
    match event {
        Recv::Event(dispatch) => {
            let frame = metadata.frame(&dispatch, filter);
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

fn watch_filter(request: &Value) -> Result<(gremlins_magic_bus::CorrId, bool), String> {
    let fields = request
        .as_object()
        .ok_or("watch request must be an object")?;
    for key in fields.keys() {
        if !matches!(
            key.as_str(),
            "op" | "id" | "session_id" | "req_id" | "scope" | "stage" | "stage_run_id" | "replay"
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
    let replay = match request.get("replay") {
        None => false,
        Some(value) => value.as_bool().ok_or("'replay' must be a boolean")?,
    };
    Ok((filter, replay))
}

#[derive(Default)]
struct WatchMetadata {
    stage_types: std::sync::Mutex<std::collections::HashMap<(String, String, String), String>>,
}

impl WatchMetadata {
    fn record_boundary(
        &self,
        dispatch: &DispatchEvent<EventKind>,
        filter: &gremlins_magic_bus::CorrId,
    ) {
        let EventKind::StageBoundary {
            id,
            stage,
            stage_run_id,
            stage_type,
            ..
        } = dispatch.kind()
        else {
            return;
        };
        let corr = dispatch.corr_id();
        if corr.matches_prefix(filter)
            && corr.run() == Some(id.as_str())
            && corr.stage() == Some(stage.as_str())
            && corr.stage_run_id() == Some(stage_run_id.as_str())
        {
            self.stage_types
                .lock()
                .expect("watch metadata poisoned")
                .insert(
                    (id.clone(), stage.clone(), stage_run_id.clone()),
                    stage_type.clone(),
                );
        }
    }

    fn frame(
        &self,
        dispatch: &DispatchEvent<EventKind>,
        filter: &gremlins_magic_bus::CorrId,
    ) -> Option<Value> {
        let mut frame = watch_frame(dispatch, filter)?;
        self.record_boundary(dispatch, filter);
        let corr = dispatch.corr_id();
        if let (Some(run), Some(stage), Some(invocation)) =
            (corr.run(), corr.stage(), corr.stage_run_id())
        {
            let key = (run.to_owned(), stage.to_owned(), invocation.to_owned());
            let mut types = self.stage_types.lock().expect("watch metadata poisoned");
            if let Some(stage_type) = dispatch
                .stage_type()
                .or_else(|| types.get(&key).map(String::as_str))
            {
                frame["stage_type"] = serde_json::json!(stage_type);
            }
            if matches!(
                dispatch.kind(),
                EventKind::StageBoundary { active: false, .. }
            ) {
                types.remove(&key);
            }
        }
        Some(frame)
    }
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
    let mut frame = run_kind_frame(dispatch.kind())?;
    frame["sequence"] = serde_json::json!(dispatch.sequence());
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
    if let Some(turn) = corr.turn_token() {
        frame["correlation_turn"] = serde_json::json!(turn);
    }
    Some(frame)
}

fn watch_accepts(dispatch: &DispatchEvent<EventKind>, filter: &gremlins_magic_bus::CorrId) -> bool {
    dispatch.corr_id().matches_prefix(filter)
        || matches!(
            watch_parent_effect(dispatch, filter),
            WatchEffect::RunStarted | WatchEffect::RunEnded
        )
}

async fn write_watch_history_with_tails(
    writer: &SharedWriter,
    filter: &gremlins_magic_bus::CorrId,
    history: HistorySnapshot<EventKind>,
    metadata: &WatchMetadata,
    tails: Vec<Value>,
) -> Result<bool, String> {
    // A retained closing boundary remains authoritative when entry was evicted.
    // Collect before writing so earlier retained chunks carry the same identity.
    for dispatch in &history.events {
        metadata.record_boundary(dispatch, filter);
    }
    write_history(writer, filter, metadata, history, tails).await
}

/// Observe native history/live events without acquiring an input lease.
/// Shared entry point for control and verified auxiliary socket dispatch.
pub(crate) async fn handle_watch(
    request: &Value,
    registry: &Arc<RunRegistry>,
    mut reader: BufReader<OwnedReadHalf>,
    writer: &SharedWriter,
) {
    if let Some(error) = retired_target_error(request) {
        let _ = writer.write_json_line(&error).await;
        return;
    }
    let (filter, replay) = match watch_filter(request) {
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
    let (sub, mut rx, history) = if replay {
        let (sub, rx, history) = bus
            .subscribe_with_history_filtered(registration, accepts)
            .expect("valid watch subscription");
        (sub, rx, Some(history))
    } else {
        let (sub, rx) = bus
            .subscribe_filtered(registration, accepts)
            .expect("valid watch subscription");
        (sub, rx, None)
    };
    let _guard = BusSubGuard::new(sub);
    if writer
        .write_json_line(&serde_json::json!({
            "type": "watched", "id": id, "scope": "run", "replay": replay,
            "stage": filter.stage(), "stage_run_id": filter.stage_run_id(),
        }))
        .await
        .is_err()
    {
        return;
    }
    let metadata = WatchMetadata::default();
    if let Some(history) = history {
        // Registration and the history cut precede all persistence I/O. Live
        // events remain queued with their original bus sequences during reads.
        let tails = if history.complete {
            Vec::new()
        } else {
            super::persisted::watch_tails(&filter, registry).await
        };
        match write_watch_history_with_tails(writer, &filter, history, &metadata, tails).await {
            Ok(false) => {}
            Ok(true) | Err(_) => return,
        }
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
                    forward_watch(writer, &filter, &metadata, event).await,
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
mod routing_tests {
    use super::*;

    #[test]
    fn lifecycle_frames_preserve_watch_wire_schema() {
        use serde_json::json;
        let cases = [
            (
                EventKind::StageBoundary {
                    id: "run".into(),
                    stage_run_id: "one".into(),
                    stage: "build".into(),
                    stage_type: "exec".into(),
                    active: true,
                },
                json!({"type":"stage_boundary","id":"run","stage_run_id":"one","stage":"build","stage_type":"exec","active":true}),
            ),
            (
                EventKind::StageTransition {
                    id: "run".into(),
                    stage: "build".into(),
                    sub_stage: None,
                },
                json!({"type":"stage_transition","id":"run","stage":"build"}),
            ),
            (
                EventKind::StageTransition {
                    id: "run".into(),
                    stage: "build".into(),
                    sub_stage: Some("leaf".into()),
                },
                json!({"type":"stage_transition","id":"run","stage":"build","sub_stage":"leaf"}),
            ),
            (
                EventKind::RunCompleted {
                    id: "run".into(),
                    exit_code: 0,
                },
                json!({"type":"run_completed","id":"run","exit_code":0}),
            ),
            (
                EventKind::RunFailed {
                    id: "run".into(),
                    exit_code: 1,
                    error: None,
                },
                json!({"type":"run_failed","id":"run","exit_code":1,"error":null}),
            ),
            (
                EventKind::RunFailed {
                    id: "run".into(),
                    exit_code: -1,
                    error: Some("bad\n\"é".into()),
                },
                json!({"type":"run_failed","id":"run","exit_code":-1,"error":"bad\n\"é"}),
            ),
            (
                EventKind::RunStopped { id: "run".into() },
                json!({"type":"run_stopped","id":"run"}),
            ),
            (
                EventKind::RunStarted {
                    id: "run".into(),
                    definition: "test".into(),
                    stage: "build".into(),
                },
                json!({"type":"run_started","id":"run","definition":"test","stage":"build"}),
            ),
        ];
        for (kind, expected) in cases {
            let actual = run_kind_frame(&kind).unwrap();
            assert_eq!(
                serde_json::to_vec(&actual).unwrap(),
                serde_json::to_vec(&expected).unwrap()
            );
        }
        for kind in [
            EventKind::RunRemoved { id: "run".into() },
            EventKind::Bail {
                id: "run".into(),
                reason: "stop".into(),
            },
            EventKind::PromptRequest {
                id: "run".into(),
                json: "secret".into(),
            },
        ] {
            assert!(run_kind_frame(&kind).is_none());
        }
    }

    #[tokio::test]
    async fn history_and_live_share_frames_and_preserve_lag_wire_bytes() {
        use gremlins_magic_bus::{Bus, CorrId, SubscriberRegistration};
        use tokio::io::AsyncBufReadExt;
        let filter = CorrId::new().with_run("wire-watch");
        let bus = Bus::with_history_limits(4, 4);
        bus.emit(DispatchEvent::new(
            filter.clone(),
            EventKind::RunFailed {
                id: "wire-watch".into(),
                exit_code: 1,
                error: None,
            },
        ));
        let (_, _, history) = bus
            .subscribe_with_history(SubscriberRegistration::lossless(filter.clone()))
            .unwrap();
        let event = history.events[0].clone();
        let (server, client) = tokio::net::UnixStream::pair().unwrap();
        let (_, write) = server.into_split();
        let writer = SharedWriter::new(write);
        let mut reader = BufReader::new(client).lines();
        assert!(write_watch_history_with_tails(
            &writer,
            &filter,
            history,
            &WatchMetadata::default(),
            vec![]
        )
        .await
        .unwrap());
        let replay = reader.next_line().await.unwrap().unwrap();
        let checkpoint: Value =
            serde_json::from_str(&reader.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(checkpoint["type"], "replay_checkpoint");
        assert_eq!(checkpoint["complete"], true);
        assert_eq!(checkpoint["through_sequence"], event.sequence());
        assert!(forward_watch(
            &writer,
            &filter,
            &WatchMetadata::default(),
            Recv::Event(event)
        )
        .await
        .unwrap());
        assert_eq!(reader.next_line().await.unwrap().unwrap(), replay);
        let frame: Value = serde_json::from_str(&replay).unwrap();
        assert_eq!(frame["run_id"], "wire-watch");
        assert_eq!(frame["error"], Value::Null);
        assert!(frame.get("scope").is_none());
        assert!(
            !forward_watch(&writer, &filter, &WatchMetadata::default(), Recv::Lagged(7))
                .await
                .unwrap()
        );
        assert_eq!(
            reader.next_line().await.unwrap().unwrap(),
            "{\"skipped\":7,\"type\":\"lagged\"}"
        );
    }

    #[test]
    fn watch_rejects_invalid_selectors_without_broadening() {
        for invalid in [
            serde_json::json!(null),
            serde_json::json!(""),
            serde_json::json!(7),
            serde_json::json!({}),
        ] {
            for key in ["id", "stage", "stage_run_id", "scope"] {
                let mut request = serde_json::json!({"id": "watch-test"});
                request[key] = invalid.clone();
                assert!(watch_filter(&request).is_err(), "{request}");
            }
        }
        assert!(
            watch_filter(&serde_json::json!({"id": "watch-test", "scope": "conversation"}))
                .is_err()
        );
        assert!(watch_filter(&serde_json::json!({"id": "watch-test", "target": {}})).is_err());
        assert!(
            retired_target_error(&serde_json::json!({"target": {"execution_id": "old"}})).is_some()
        );
    }

    #[tokio::test]
    async fn watch_running_invocation_type_survives_evicted_entry_and_turn_started() {
        use gremlins_magic_bus::{Bus, CorrId, SubscriberRegistration};
        for stage_type in [
            Some("agent"),
            Some("exec"),
            Some("sequence"),
            Some("parallel"),
            Some("unknown"),
            None,
        ] {
            let bus = Bus::with_history_limits(1, 1)
                .with_invocation_metadata(EventKind::invocation_metadata);
            let filter = CorrId::new().with_run("running-watch");
            let corr = filter
                .clone()
                .with_stage("worker")
                .with_stage_run_id("one")
                .with_turn_token("caller-turn");
            let boundary = |active| {
                DispatchEvent::new(
                    corr.clone(),
                    EventKind::StageBoundary {
                        id: "running-watch".into(),
                        stage: "worker".into(),
                        stage_run_id: "one".into(),
                        stage_type: stage_type.unwrap_or("unknown").into(),
                        active,
                    },
                )
            };
            if stage_type.is_some() {
                bus.emit(boundary(true));
            }
            bus.emit(DispatchEvent::new(
                corr.clone(),
                EventKind::TurnStarted {
                    stage_run_id: "one".into(),
                },
            ));
            bus.emit(DispatchEvent::new(
                corr.clone(),
                EventKind::StreamChunk {
                    text: "retained".into(),
                },
            ));
            let (_, mut rx, history) = bus
                .subscribe_with_history(SubscriberRegistration::lag_tolerant(filter.clone(), 256))
                .unwrap();
            assert!(!history.complete);
            assert_eq!(history.events.len(), 1);
            assert!(matches!(
                history.events[0].kind(),
                EventKind::StreamChunk { .. }
            ));
            let cut = history.through_sequence;
            let metadata = WatchMetadata::default();
            for dispatch in &history.events {
                metadata.record_boundary(dispatch, &filter);
            }
            let retained = metadata.frame(&history.events[0], &filter).unwrap();
            assert_eq!(retained["type"], "stream_chunk");
            assert_eq!(retained["sequence"], cut);
            assert_eq!(
                retained.get("stage_type").and_then(Value::as_str),
                stage_type
            );
            bus.emit_async(DispatchEvent::new(
                corr.clone(),
                EventKind::StreamChunk {
                    text: "live".into(),
                },
            ))
            .await;
            let Recv::Event(event) = rx.recv().await else {
                panic!("missing chunk")
            };
            let live = metadata.frame(&event, &filter).unwrap();
            assert_eq!(live["sequence"], cut + 1);
            assert_eq!(live.get("stage_type").and_then(Value::as_str), stage_type);
            assert_eq!(live["stage_run_id"], "one");
            assert_eq!(live["correlation_turn"], "caller-turn");
            // Other stages, invocations, and descendant runs cannot inherit this type.
            for unrelated in [
                corr.clone().with_stage("other"),
                corr.clone().with_stage_run_id("two"),
                corr.clone().with_run("running-watch:child"),
            ] {
                bus.emit(DispatchEvent::new(
                    unrelated,
                    EventKind::StreamChunk {
                        text: "unknown".into(),
                    },
                ));
                let gremlins_magic_bus::Recv::Event(event) = rx.recv().await else {
                    panic!("missing chunk")
                };
                assert!(metadata
                    .frame(&event, &filter)
                    .unwrap()
                    .get("stage_type")
                    .is_none());
            }
            if stage_type.is_some() {
                bus.emit(boundary(false));
                let _ = rx.recv().await;
                bus.emit(DispatchEvent::new(
                    corr.clone(),
                    EventKind::StreamChunk {
                        text: "after close".into(),
                    },
                ));
                let gremlins_magic_bus::Recv::Event(event) = rx.recv().await else {
                    panic!("missing chunk")
                };
                assert!(event.stage_type().is_none());
            }
        }
    }

    #[tokio::test]
    async fn watch_truncated_replay_uses_closing_boundary_without_guessing_agents() {
        use gremlins_magic_bus::{Bus, CorrId, SubscriberRegistration};
        for stage_type in ["agent", "exec", "sequence", "parallel", "unknown"] {
            let bus = Bus::with_history_limits(2, 2);
            let filter = CorrId::new().with_run("truncated-watch");
            let corr = filter
                .clone()
                .with_stage("worker")
                .with_stage_run_id("one")
                .with_turn_token("caller-turn");
            let boundary = |active| {
                DispatchEvent::new(
                    corr.clone(),
                    EventKind::StageBoundary {
                        id: "truncated-watch".into(),
                        stage: "worker".into(),
                        stage_run_id: "one".into(),
                        stage_type: stage_type.into(),
                        active,
                    },
                )
            };
            bus.emit(boundary(true));
            bus.emit(DispatchEvent::new(
                corr.clone(),
                EventKind::StreamChunk {
                    text: "retained".into(),
                },
            ));
            bus.emit(boundary(false));
            let (_, _, history) = bus
                .subscribe_with_history(SubscriberRegistration::lag_tolerant(filter.clone(), 256))
                .unwrap();
            assert!(!history.complete);
            assert_eq!(history.events.len(), 2);
            let metadata = WatchMetadata::default();
            for dispatch in &history.events {
                metadata.record_boundary(dispatch, &filter);
            }
            let chunk = metadata.frame(&history.events[0], &filter).unwrap();
            assert_eq!(chunk["type"], "stream_chunk");
            assert_eq!(chunk["sequence"], 2);
            assert_eq!(chunk["stage_type"], stage_type);
            assert_eq!(chunk["stage_run_id"], "one");
            assert_eq!(chunk["correlation_turn"], "caller-turn");
            assert_eq!(
                metadata.frame(&history.events[1], &filter).unwrap()["active"],
                false
            );
            // Retrospective closing evidence must not classify later live frames.
            let after_close = metadata
                .frame(
                    &DispatchEvent::new(
                        corr.clone(),
                        EventKind::StreamChunk {
                            text: "after close".into(),
                        },
                    ),
                    &filter,
                )
                .unwrap();
            assert!(after_close.get("stage_type").is_none());
            for unrelated in [
                filter.clone().with_stage("worker").with_stage_run_id("two"),
                CorrId::new()
                    .with_run("truncated-watch:child")
                    .with_stage("worker")
                    .with_stage_run_id("one"),
            ] {
                let frame = metadata
                    .frame(
                        &DispatchEvent::new(
                            unrelated,
                            EventKind::StreamChunk {
                                text: "unknown".into(),
                            },
                        ),
                        &filter,
                    )
                    .unwrap();
                assert!(frame.get("stage_type").is_none());
            }
        }
        {
            let corr = gremlins_magic_bus::CorrId::new()
                .with_run("unknown-watch")
                .with_stage("worker")
                .with_stage_run_id("one")
                .with_turn_token("turn");
            let chunk = DispatchEvent::new(
                corr.clone(),
                EventKind::StreamChunk {
                    text: "retained".into(),
                },
            );
            let frame = WatchMetadata::default().frame(&chunk, &corr).unwrap();
            assert_eq!(frame["type"], "stream_chunk");
            assert!(frame.get("stage_type").is_none());
            assert_eq!(frame["stage_run_id"], "one");
            assert_eq!(frame["correlation_turn"], "turn");

            let tool = DispatchEvent::new(
                corr.clone(),
                EventKind::ToolResult {
                    id: "tool-42".into(),
                    name: "Bash".into(),
                    call: "pwd".into(),
                    output: "/work".into(),
                },
            );
            let frame = watch_frame(&tool, &corr).unwrap();
            assert_eq!(frame["id"], "tool-42");
            assert_eq!(frame["run_id"], "unknown-watch");
        }
    }

    #[test]
    fn watch_stamped_closing_boundary_clears_fallback_metadata() {
        use gremlins_magic_bus::{Bus, CorrId, SubscriberRegistration};
        let filter = CorrId::new().with_run("closed-watch");
        let corr = filter.clone().with_stage("worker").with_stage_run_id("one");
        let bus =
            Bus::with_history_limits(4, 4).with_invocation_metadata(EventKind::invocation_metadata);
        for active in [true, false] {
            bus.emit(DispatchEvent::new(
                corr.clone(),
                EventKind::StageBoundary {
                    id: "closed-watch".into(),
                    stage: "worker".into(),
                    stage_run_id: "one".into(),
                    stage_type: "exec".into(),
                    active,
                },
            ));
        }
        let (_, _, history) = bus
            .subscribe_with_history(SubscriberRegistration::lossless(filter.clone()))
            .unwrap();
        let metadata = WatchMetadata::default();
        for dispatch in &history.events {
            // Exercise the replay prepass as well as envelope-stamped boundaries.
            metadata.record_boundary(dispatch, &filter);
        }
        for dispatch in &history.events {
            assert_eq!(dispatch.stage_type(), Some("exec"));
            assert_eq!(
                metadata.frame(dispatch, &filter).unwrap()["stage_type"],
                "exec"
            );
        }
        let frame = metadata
            .frame(
                &DispatchEvent::new(
                    corr,
                    EventKind::StreamChunk {
                        text: "late".into(),
                    },
                ),
                &filter,
            )
            .unwrap();
        assert!(frame.get("stage_type").is_none());
        assert!(metadata.stage_types.lock().unwrap().is_empty());
    }

    #[test]
    fn watch_boundary_metadata_requires_consistent_identity() {
        use gremlins_magic_bus::CorrId;
        let filter = CorrId::new().with_run("metadata-watch");
        let corr = filter.clone().with_stage("worker").with_stage_run_id("one");
        for (run, stage, invocation) in [
            ("other", "worker", "one"),
            ("metadata-watch", "container", "one"),
            ("metadata-watch", "worker", "other"),
        ] {
            let metadata = WatchMetadata::default();
            let bus = gremlins_magic_bus::Bus::with_history_limits(1, 1)
                .with_invocation_metadata(EventKind::invocation_metadata);
            let boundary = DispatchEvent::new(
                corr.clone(),
                EventKind::StageBoundary {
                    id: run.into(),
                    stage: stage.into(),
                    stage_run_id: invocation.into(),
                    stage_type: "agent".into(),
                    active: true,
                },
            );
            metadata.record_boundary(&boundary, &filter);
            bus.emit(boundary);
            bus.emit(DispatchEvent::new(
                corr.clone(),
                EventKind::StreamChunk {
                    text: "chunk".into(),
                },
            ));
            let (_, _, history) =
                bus.subscribe_with_history(
                    gremlins_magic_bus::SubscriberRegistration::lag_tolerant(filter.clone(), 16),
                )
                .unwrap();
            assert!(history.events[0].stage_type().is_none());
            let frame = metadata
                .frame(
                    &DispatchEvent::new(
                        corr.clone(),
                        EventKind::StreamChunk {
                            text: "unclassified".into(),
                        },
                    ),
                    &filter,
                )
                .unwrap();
            assert!(frame.get("stage_type").is_none());
        }
    }

    #[test]
    fn watch_terminal_identity_and_restart_rules() {
        use gremlins_magic_bus::CorrId;
        let stage = CorrId::new().with_run("parent").with_stage("build");
        let exact = stage.clone().with_stage_run_id("chosen");
        for (
            run,
            payload_run,
            corr_stage,
            payload_stage,
            invocation,
            payload_invocation,
            expected,
        ) in [
            (
                "parent",
                "parent",
                "build",
                "build",
                "chosen",
                "chosen",
                WatchEffect::InvocationClosed,
            ),
            (
                "parent:child",
                "parent:child",
                "build",
                "build",
                "chosen",
                "chosen",
                WatchEffect::InvocationClosed,
            ),
            (
                "parent:childish",
                "parent:childish",
                "build",
                "build",
                "other",
                "chosen",
                WatchEffect::None,
            ),
            (
                "foreign",
                "foreign",
                "build",
                "build",
                "chosen",
                "chosen",
                WatchEffect::None,
            ),
            (
                "parent",
                "other",
                "build",
                "build",
                "chosen",
                "chosen",
                WatchEffect::None,
            ),
            (
                "parent:child",
                "parent",
                "build",
                "build",
                "chosen",
                "chosen",
                WatchEffect::None,
            ),
            (
                "parent",
                "parent",
                "other",
                "build",
                "chosen",
                "chosen",
                WatchEffect::None,
            ),
            (
                "parent",
                "parent",
                "build",
                "other",
                "chosen",
                "chosen",
                WatchEffect::None,
            ),
            (
                "parent",
                "parent",
                "build",
                "build",
                "other",
                "chosen",
                WatchEffect::None,
            ),
            (
                "parent",
                "parent",
                "build",
                "build",
                "chosen",
                "other",
                WatchEffect::None,
            ),
        ] {
            let dispatch = DispatchEvent::new(
                CorrId::new()
                    .with_run(run)
                    .with_stage(corr_stage)
                    .with_stage_run_id(invocation),
                EventKind::StageBoundary {
                    id: payload_run.into(),
                    stage: payload_stage.into(),
                    stage_run_id: payload_invocation.into(),
                    stage_type: "agent".into(),
                    active: false,
                },
            );
            assert_eq!(watch_effect(&dispatch, &exact), expected);
            assert_eq!(watch_effect(&dispatch, &stage), WatchEffect::None);
        }
        for (corr_run, payload_run, matches) in [
            ("parent", "parent", true),
            ("foreign", "parent", false),
            ("parent", "foreign", false),
            ("parent:child", "parent:child", false),
            ("parent:child", "parent", false),
            ("parent", "parent:child", false),
        ] {
            for kind in [
                EventKind::RunStarted {
                    id: payload_run.into(),
                    definition: "test".into(),
                    stage: "build".into(),
                },
                EventKind::RunStopped {
                    id: payload_run.into(),
                },
                EventKind::RunCompleted {
                    id: payload_run.into(),
                    exit_code: 0,
                },
                EventKind::RunFailed {
                    id: payload_run.into(),
                    exit_code: 1,
                    error: None,
                },
            ] {
                let expected = if !matches {
                    WatchEffect::None
                } else if matches!(&kind, EventKind::RunStarted { .. }) {
                    WatchEffect::RunStarted
                } else {
                    WatchEffect::RunEnded
                };
                let dispatch = DispatchEvent::new(CorrId::new().with_run(corr_run), kind);
                for filter in [&exact, &stage] {
                    assert_eq!(watch_effect(&dispatch, filter), expected);
                }
            }
        }
    }
}
