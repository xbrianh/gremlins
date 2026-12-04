use super::*;
use state::StateStore;

/// The exhaustive match makes a new event variant require an explicit
/// persistence expectation here, rather than silently escaping coverage.
fn event_fixtures(id: &str) -> Vec<(EventKind, bool)> {
    use crate::events::{ModelCallUsage as CallUsage, UsageStats};
    use EventKind::*;
    let id = id.to_owned();
    let usage = || UsageStats {
        prompt_tokens: Some(10),
        completion_tokens: Some(3),
        cached_input_tokens: Some(2),
        cache_creation_input_tokens: None,
        reasoning_tokens: Some(1),
        turns: 1,
    };
    let events = vec![
        RunStarted {
            id: id.clone(),
            definition: "test".into(),
            stage: "plan".into(),
        },
        RunCompleted {
            id: id.clone(),
            exit_code: 0,
        },
        RunFailed {
            id: id.clone(),
            exit_code: 1,
            error: Some("failed".into()),
        },
        RunStopped { id: id.clone() },
        RunRemoved { id: id.clone() },
        TokenUsage {
            id: id.clone(),
            usage: usage(),
            cost_usd: Some(0.25),
            last_prompt_tokens: Some(10),
            last_cached_input_tokens: Some(2),
        },
        StageTransition {
            id: id.clone(),
            stage: "execute".into(),
            sub_stage: Some("tool".into()),
        },
        // The payload id deliberately differs: ownership comes from CorrId.
        LogLine {
            id: "payload-not-run".into(),
            line: "first\nsecond\n".into(),
        },
        Bail {
            id: id.clone(),
            reason: "stop".into(),
        },
        PromptRequest {
            id: id.clone(),
            json: "private prompt".into(),
        },
        EventKind::ModelCallUsage {
            usage: CallUsage {
                request_id: "request".into(),
                request_kind: "chat".into(),
                provider: "provider".into(),
                model: "model".into(),
                agent_id: "agent".into(),
                reported: true,
                completed: true,
                raw: serde_json::json!({"tokens": 13}),
                usage: usage(),
            },
        },
        TurnStarted {
            stage_run_id: "stage-run".into(),
        },
        TurnComplete {
            turn: 1,
            text: "complete".into(),
            tool_calls: vec!["tool".into()],
            stats: None,
            totals: Some(usage()),
        },
        Done {
            text: "done".into(),
            summary: "summary".into(),
            usage: Some(usage()),
        },
        StreamChunk {
            text: "stream\nchunk".into(),
        },
        ReasoningChunk {
            text: "reasoning".into(),
        },
        ToolOutputChunk {
            id: "call".into(),
            name: "tool".into(),
            call: "tool()".into(),
            text: "output".into(),
        },
        ToolResult {
            id: "call".into(),
            name: "tool".into(),
            call: "tool()".into(),
            output: "result".into(),
        },
        Ended {
            reason: "done".into(),
        },
        StreamReset,
        TaskProgress {
            parent_id: "call".into(),
            chain: "a.b".into(),
            kind: "Scout".into(),
            call: "Task()".into(),
            reasoning: "thinking".into(),
            text: "progress".into(),
            stats: None,
            totals: Some(usage()),
        },
        StageBoundary {
            id: id.clone(),
            stage_run_id: "stage-run".into(),
            stage: "execute".into(),
            stage_type: "exec".into(),
            active: true,
        },
        ExecOutput {
            id: id.clone(),
            is_stderr: true,
            text: "stderr\noutput".into(),
            ts: "timestamp".into(),
        },
        SkillLoaded {
            id: id.clone(),
            name: "skill".into(),
        },
        OperatorMessage {
            id,
            text: "correction".into(),
        },
        Error {
            message: "error".into(),
            turn: Some("turn".into()),
        },
        SystemWarning {
            message: "warning".into(),
            turn: Some("turn".into()),
        },
    ];
    events
        .into_iter()
        .map(|event| {
            let persisted = match &event {
                PromptRequest { .. } => false,
                RunStarted { .. }
                | RunCompleted { .. }
                | RunFailed { .. }
                | RunStopped { .. }
                | RunRemoved { .. }
                | TokenUsage { .. }
                | StageTransition { .. }
                | LogLine { .. }
                | Bail { .. }
                | EventKind::ModelCallUsage { .. }
                | TurnStarted { .. }
                | TurnComplete { .. }
                | Done { .. }
                | StreamChunk { .. }
                | ReasoningChunk { .. }
                | ToolOutputChunk { .. }
                | ToolResult { .. }
                | Ended { .. }
                | StreamReset
                | TaskProgress { .. }
                | StageBoundary { .. }
                | ExecOutput { .. }
                | SkillLoaded { .. }
                | OperatorMessage { .. }
                | Error { .. }
                | SystemWarning { .. } => true,
            };
            (event, persisted)
        })
        .collect()
}

#[tokio::test]
async fn writer_records_all_events_with_dispatch_metadata_and_exact_run_ownership() {
    use crate::events::{emit_corr_event_with_context, EventContext};
    use crate::log_record::LogRecord;
    use std::io::Read;

    let id = format!("log-records-{}", state::token_hex(8));
    let corr = CorrId::new()
        .with_run(&id)
        .with_stage("stage")
        .with_stage_run_id("stage-instance")
        .with_turn_token("turn-token")
        .with_stage_type("agent");
    let store =
        Arc::new(state::FileSystemStateStore::create(&id, &Default::default(), true).unwrap());
    let run_corr = CorrId::new().with_run(&id);
    let (sub, rx) = init_bus()
        .subscribe(SubscriberRegistration::lossless(run_corr.clone()))
        .unwrap();
    let (observer, mut observed) = init_bus()
        .subscribe(SubscriberRegistration::lossless(run_corr))
        .unwrap();
    let writer = spawn_log_writer(rx, store.clone(), None, id.clone());
    let fixtures = event_fixtures(&id);
    let expected_count = fixtures.iter().filter(|(_, persisted)| *persisted).count();
    for (event, _) in fixtures {
        emit_corr_event_with_context(
            &corr,
            EventContext {
                model: Some("test-model".into()),
                task_kind: Some("Implement".into()),
            },
            event,
        );
    }
    // A descendant with this run's payload id must still be excluded.
    emit_corr_event(
        &CorrId::new().with_run(format!("{id}:child")),
        EventKind::LogLine {
            id: id.clone(),
            line: "descendant must be absent".into(),
        },
    );
    emit_corr_event(
        &CorrId::new().with_run(format!("{id}:child")),
        EventKind::StreamChunk {
            text: "descendant stream must be absent".into(),
        },
    );
    drop(sub);
    writer.close().await;
    drop(observer);
    let mut expected = Vec::new();
    let mut descendants = 0;
    while let Recv::Event(event) = observed.recv().await {
        if event.corr_id().run() != Some(id.as_str()) {
            descendants += 1;
        }
        if LogRecord::for_run(&event, &id).is_some() {
            expected.push(event);
        }
    }
    let mut content = String::new();
    store
        .open(state::RUN_LOG_BLOB, state::BlobMode::Read)
        .unwrap()
        .read_to_string(&mut content)
        .unwrap();
    assert_eq!(descendants, 2);
    let records: Vec<_> = content
        .lines()
        .map(|line| LogRecord::decode(line).unwrap())
        .collect();
    assert_eq!(records.len(), expected_count);
    assert_eq!(records.len(), expected.len());
    let mut previous_seq = 0;
    for (record, dispatch) in records.iter().zip(&expected) {
        assert_eq!(record.ts, dispatch.ts().wall_millis());
        assert_eq!(record.seq, dispatch.seq());
        assert!(record.seq > previous_seq);
        previous_seq = record.seq;
        assert_eq!(&record.corr_id, dispatch.corr_id());
        assert_eq!(record.model, dispatch.context().model);
        assert_eq!(record.task_kind, dispatch.context().task_kind);
        assert_eq!(
            serde_json::to_value(&record.event).unwrap(),
            serde_json::to_value(dispatch.kind()).unwrap()
        );
    }
    // Embedded and trailing newlines remain in a single JSONL record.
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(&record.event,
                EventKind::LogLine { line, .. } if line == "first\nsecond\n"
            ))
            .count(),
        1
    );
    assert!(!content.contains("private prompt"));
    assert!(!content.contains("descendant"));
}

#[tokio::test]
async fn relay_preserves_parent_run_only_identity() {
    let parent_id = format!("relay-parent-{}", state::token_hex(8));
    let child_id = format!("{parent_id}:child");
    let parent_corr = CorrId::new().with_run(&parent_id);
    let store = Arc::new(
        state::FileSystemStateStore::create(&child_id, &Default::default(), true).unwrap(),
    );
    let (parent_sub, mut parent_rx) = init_bus()
        .subscribe(SubscriberRegistration::lossless(parent_corr.clone()))
        .unwrap();
    let (child_sub, child_rx) = init_bus()
        .subscribe(SubscriberRegistration::lossless(
            CorrId::new().with_run(&child_id),
        ))
        .unwrap();
    let relay = LogRelay::new(parent_id.clone(), "[parallel:group/child] ".into());
    let writer = spawn_log_writer(child_rx, store, Some(relay), child_id.clone());
    emit_corr_event(
        &CorrId::new().with_run(&child_id),
        EventKind::LogLine {
            id: child_id.clone(),
            line: "first\nsecond".into(),
        },
    );
    emit_corr_event(
        &CorrId::new().with_run(&child_id),
        EventKind::StreamChunk {
            text: "not relayed".into(),
        },
    );
    drop(child_sub);
    writer.close().await;
    drop(parent_sub);

    let mut lines = Vec::new();
    let mut original_child_events = 0;
    while let Recv::Event(event) = parent_rx.recv().await {
        if event.corr_id().run() == Some(child_id.as_str()) {
            original_child_events += 1;
            continue;
        }
        assert_eq!(event.corr_id(), &parent_corr);
        match event.kind() {
            EventKind::LogLine { id, line } => {
                assert_eq!(id, &parent_id);
                lines.push(line.clone());
            }
            other => panic!("unexpected parent-owned relay: {other:?}"),
        }
    }
    assert_eq!(original_child_events, 2);
    assert_eq!(
        lines,
        vec![
            "[parallel:group/child] first",
            "[parallel:group/child] second"
        ]
    );
}

#[tokio::test]
async fn log_writer_close_drains_and_joins() {
    let id = format!("log-close-{}", state::token_hex(8));
    let store =
        Arc::new(state::FileSystemStateStore::create(&id, &Default::default(), true).unwrap());
    let (sub, rx) = init_bus()
        .subscribe(SubscriberRegistration::lossless(
            CorrId::new().with_run(&id),
        ))
        .unwrap();
    let writer = spawn_log_writer(rx, store.clone(), None, id.clone());
    let finished = writer.task.abort_handle();
    for n in 0..100 {
        emit_corr_event(
            &CorrId::new().with_run(&id),
            EventKind::LogLine {
                id: id.clone(),
                line: format!("line {n}"),
            },
        );
    }
    drop(sub);
    writer.close().await;
    assert!(finished.is_finished());
    use std::io::Read;
    let mut content = String::new();
    store
        .open(state::RUN_LOG_BLOB, state::BlobMode::Read)
        .unwrap()
        .read_to_string(&mut content)
        .unwrap();
    assert_eq!(content.lines().count(), 100);
    for (n, line) in content.lines().enumerate() {
        let record = crate::log_record::LogRecord::decode(line).unwrap();
        match record.event {
            EventKind::LogLine { line, .. } => assert_eq!(line, format!("line {n}")),
            other => panic!("unexpected record: {other:?}"),
        }
    }
}
