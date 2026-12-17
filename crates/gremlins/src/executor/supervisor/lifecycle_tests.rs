use super::*;
use crate::events::Recv;
use state::contracts::StateStore;
use std::sync::Arc;

#[tokio::test]
async fn record_run_error_publishes_one_error_log() {
    let id = format!("run-error-{}", state::token_hex(8));
    let store: super::super::run_registry::StoreHandle =
        Arc::new(state::FileSystemStateStore::create(&id, &Default::default(), true).unwrap());
    let corr = CorrId::new().with_run(&id);
    let (_sub, mut rx) = init_bus()
        .subscribe(SubscriberRegistration::lossless(corr.clone()))
        .unwrap();

    record_run_error(&id, &store, "run failed");

    let event = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
        .await
        .expect("error event was not published");
    let Recv::Event(event) = event else {
        panic!("expected error event");
    };
    assert_eq!(event.corr_id(), &corr);
    assert!(matches!(
        event.kind(),
        EventKind::LogLine {
            level: crate::events::LogLevel::Error,
            line,
        }
            if line == "error: run failed"
    ));
    drop(_sub);
    assert!(matches!(rx.recv().await, Recv::Closed));
}

/// The exhaustive match makes a new event variant require an explicit
/// persistence expectation here, rather than silently escaping coverage.
fn event_fixtures() -> Vec<(EventKind, bool)> {
    use crate::events::{ModelCallUsage as CallUsage, UsageStats};
    use EventKind::*;
    let usage = || UsageStats {
        prompt_tokens: Some(10),
        completion_tokens: Some(3),
        cached_input_tokens: Some(2),
        cache_creation_input_tokens: None,
        reasoning_tokens: Some(1),
        turns: 1,
    };
    let mut events = vec![
        RunStarted {
            definition: "test".into(),
            stage: "plan".into(),
        },
        RunCompleted { exit_code: 0 },
        RunFailed {
            exit_code: 1,
            error: Some("failed".into()),
        },
        RunStopped {},
        RunRemoved {},
        UsageCommitted {
            revision: 0,
            usage: Default::default(),
        },
        TokenUsage {
            last_prompt_tokens: Some(10),
            last_cached_input_tokens: Some(2),
        },
        StageTransition {
            stage: "execute".into(),
            sub_stage: Some("tool".into()),
        },
        LogLine {
            level: crate::events::LogLevel::Info,
            line: "first\nsecond\n".into(),
        },
        Bail {
            reason: "stop".into(),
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
                cost_usd: None,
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
            text: String::new(),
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
        StageBoundary {
            stage_run_id: "stage-run".into(),
            stage: "execute".into(),
            stage_type: "exec".into(),
            active: true,
        },
        ExecOutput {
            is_stderr: true,
            text: "stderr\noutput".into(),
            ts: "timestamp".into(),
        },
        SkillLoaded {
            name: "skill".into(),
        },
        OperatorMessage {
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
    let aggregate = events
        .iter()
        .find_map(|event| match event {
            EventKind::ModelCallUsage { usage } => Some(usage.clone()),
            _ => None,
        })
        .unwrap();
    events.push(EventKind::ReportedAggregate { usage: aggregate });
    for outcome in [
        crate::events::TaskOutcome::Succeeded,
        crate::events::TaskOutcome::Failed,
        crate::events::TaskOutcome::Cancelled,
    ] {
        events.push(EventKind::TaskFinished { outcome });
    }
    events
        .into_iter()
        .map(|event| {
            let persisted = match &event {
                ToolOutputChunk { text, .. } if text.is_empty() => false,
                RunStarted { .. }
                | RunCompleted { .. }
                | RunFailed { .. }
                | RunStopped {}
                | RunRemoved {}
                | TaskFinished { .. }
                | UsageCommitted { .. }
                | TokenUsage { .. }
                | StageTransition { .. }
                | LogLine { .. }
                | Bail { .. }
                | TurnStarted { .. }
                | TurnComplete { .. }
                | Done { .. }
                | StreamChunk { .. }
                | ReasoningChunk { .. }
                | ToolOutputChunk { .. }
                | ToolResult { .. }
                | Ended { .. }
                | StreamReset
                | StageBoundary { .. }
                | ExecOutput { .. }
                | SkillLoaded { .. }
                | OperatorMessage { .. }
                | Error { .. }
                | SystemWarning { .. } => true,
                EventKind::ModelCallUsage { .. } | EventKind::ReportedAggregate { .. } => false,
            };
            (event, persisted)
        })
        .collect()
}

#[tokio::test]
async fn writer_records_nonusage_events_with_dispatch_metadata_and_dot_descendants() {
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
    let writer = RunLog::start(store.clone(), id.clone(), Some((sub, rx)));
    let fixtures = event_fixtures();
    let mut persistence_flags = fixtures
        .iter()
        .map(|(_, persisted)| *persisted)
        .chain([true, true])
        .collect::<Vec<_>>()
        .into_iter();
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
    // DOT descendants persist with their original ownership.
    emit_corr_event(
        &CorrId::new().with_run(format!("{id}.child")),
        EventKind::LogLine {
            level: crate::events::LogLevel::Info,
            line: "descendant log".into(),
        },
    );
    emit_corr_event(
        &CorrId::new().with_run(format!("{id}.child")),
        EventKind::StreamChunk {
            text: "descendant stream".into(),
        },
    );
    writer.close().await.unwrap();
    drop(observer);
    let mut expected = Vec::new();
    let mut descendants = 0;
    while let Recv::Event(event) = observed.recv().await {
        if event.corr_id().run() != Some(id.as_str()) {
            descendants += 1;
        }
        if persistence_flags.next().expect("unexpected dispatch") {
            expected.push(event);
        }
    }
    assert!(persistence_flags.next().is_none(), "missing dispatches");
    let mut content = String::new();
    store
        .open(
            state::contracts::RUN_LOG_BLOB,
            state::contracts::BlobMode::Read,
        )
        .unwrap()
        .read_to_string(&mut content)
        .unwrap();
    assert_eq!(descendants, 2);
    let records: Vec<_> = content
        .lines()
        .map(|line| LogRecord::decode(line).unwrap())
        .collect();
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
    assert!(content.contains("descendant log"));
    assert!(content.contains("descendant stream"));
}

#[tokio::test]
async fn independent_writers_persist_self_and_dot_descendants_once_without_relay() {
    use crate::events::{emit_corr_event_with_context, EventContext};
    use crate::log_record::LogRecord;
    use std::io::Read;

    let parent_id = format!("log-tree-{}", state::token_hex(8));
    let child_id = format!("{parent_id}.child");
    let grandchild_id = format!("{child_id}.grandchild");
    let ids = [parent_id, child_id, grandchild_id];
    let (observer, mut observed) = init_bus()
        .subscribe(SubscriberRegistration::lossless(
            CorrId::new().with_run(&ids[0]),
        ))
        .unwrap();
    let mut writers = Vec::new();
    for id in &ids {
        let store =
            Arc::new(state::FileSystemStateStore::create(id, &Default::default(), true).unwrap());
        let (sub, rx) = init_bus()
            .subscribe(SubscriberRegistration::lossless(CorrId::new().with_run(id)))
            .unwrap();
        let writer = RunLog::start(store.clone(), id.clone(), Some((sub, rx)));
        writers.push((writer, store));
    }

    for (level, id) in ids.iter().enumerate() {
        let corr = CorrId::new()
            .with_run(id)
            .with_stage(format!("stage-{level}"))
            .with_stage_run_id(format!("stage-instance-{level}"))
            .with_turn_token(format!("turn-{level}"))
            .with_stage_type("agent");
        for event in [
            EventKind::LogLine {
                level: crate::events::LogLevel::Info,
                line: format!("{id}: first\nsecond\n"),
            },
            EventKind::StreamChunk {
                text: format!("{id}: stream\nchunk\n"),
            },
        ] {
            emit_corr_event_with_context(
                &corr,
                EventContext {
                    model: Some(format!("model-{level}")),
                    task_kind: Some(format!("task-{level}")),
                },
                event,
            );
        }
    }

    let mut stores = Vec::new();
    for (writer, store) in writers {
        writer.close().await.unwrap();
        stores.push(store);
    }
    drop(observer);
    let mut originals = Vec::new();
    while let Recv::Event(event) = observed.recv().await {
        originals.push(event);
    }
    assert_eq!(originals.len(), 6, "writers must not emit synthetic relays");

    for (level, store) in stores.iter().enumerate() {
        let mut content = String::new();
        store
            .open(
                state::contracts::RUN_LOG_BLOB,
                state::contracts::BlobMode::Read,
            )
            .unwrap()
            .read_to_string(&mut content)
            .unwrap();
        let expected: Vec<_> = originals
            .iter()
            .filter(|event| {
                ids[level..]
                    .iter()
                    .any(|id| event.corr_id().run() == Some(id.as_str()))
            })
            .map(|event| LogRecord::encode(event).unwrap())
            .collect();
        let actual: Vec<_> = content.lines().collect();
        assert_eq!(actual.len(), 2 * (ids.len() - level));
        assert_eq!(actual, expected, "wrong records for {}", ids[level]);
    }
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
    let writer = RunLog::start(store.clone(), id.clone(), Some((sub, rx)));
    let clone = writer.clone();
    for n in 0..100 {
        emit_corr_event(
            &CorrId::new().with_run(&id),
            EventKind::LogLine {
                level: crate::events::LogLevel::Info,
                line: format!("line {n}"),
            },
        );
    }
    writer.close().await.unwrap();
    clone.close().await.unwrap();
    use std::io::Read;
    let mut content = String::new();
    store
        .open(
            state::contracts::RUN_LOG_BLOB,
            state::contracts::BlobMode::Read,
        )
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
