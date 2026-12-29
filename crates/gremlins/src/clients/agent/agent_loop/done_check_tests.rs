use super::*;
use crate::clients::agent::scripted::{
    done_call, finished_turn, read_call, reply_turn, request_tool_results, scripted_turn,
    task_call, LoopFixture,
};
use crate::conversation::standard::StandardConversation;
use crate::definition::{chat::ChatDefinition, ExecutorStage, GremlinDefinition};
use crate::events::{subscribe_run, LogLevel};
use crate::stage_spec::done_check::{DoneCheck, DoneMessage, DoneRole, DoneToolCall, DoneVerdict};
use crate::test_support::drain_events;
use rig_core::test_utils::MockStreamEvent;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};

fn assessment(check: DoneCheck) -> DoneAssessment {
    DoneAssessment::new([], Some(check), None, true)
}

#[tokio::test]
async fn non_chat_check_sees_current_prompt_text_reasoning_and_done_without_history() {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let captured = observed.clone();
    let check = DoneCheck::new(move |ctx| {
        captured.lock().unwrap().push(ctx);
        async { DoneVerdict::Accept }
    });
    let mut fixture = LoopFixture::assessed(1, assessment(check));
    fixture.conversation(Box::new(StandardConversation::new(
        "unused",
        false,
        Some(vec![
            Message::user("old prompt"),
            Message::assistant("old answer"),
        ]),
        None,
        crate::config::RunLimits::default(),
    )));
    let _run = fixture
        .run(
            "current prompt",
            [scripted_turn([
                MockStreamEvent::reasoning("current reasoning"),
                MockStreamEvent::text("current answer"),
                done_call("current-done", "current summary"),
            ])],
        )
        .await;
    fixture.assert_request_count(1, "accepting check completes immediately");
    let contexts = observed.lock().unwrap();
    assert_eq!(contexts.len(), 1);
    assert_eq!(contexts[0].summary, "current summary");
    assert_eq!(contexts[0].cwd, fixture.path);
    assert_eq!(
        contexts[0].transcript,
        vec![
            DoneMessage {
                role: DoneRole::User,
                text: "current prompt".into(),
                reasoning: vec![],
                tool_calls: vec![],
                tool_results: vec![],
            },
            DoneMessage {
                role: DoneRole::Assistant,
                text: "current answer".into(),
                reasoning: vec!["current reasoning".into()],
                tool_results: vec![],
                tool_calls: vec![DoneToolCall {
                    id: "current-done".into(),
                    name: "Done".into(),
                    arguments: serde_json::json!({"summary": "current summary"}),
                }],
            },
        ]
    );
}

#[tokio::test]
async fn assessment_preserves_run_transcript_across_compaction_with_history() {
    use crate::clients::agent::scripted::ContextProbe;

    let observed = Arc::new(Mutex::new(Vec::new()));
    let captured = observed.clone();
    let check = DoneCheck::new(move |ctx| {
        captured.lock().unwrap().push(ctx);
        async { DoneVerdict::Accept }
    });
    let compactions = Arc::new(Mutex::new(Vec::new()));
    let backend = Arc::new(ContextProbe {
        provider: "mock",
        seen: compactions.clone(),
    });
    let history = (0..20)
        .flat_map(|_| {
            [
                Message::user("old prompt"),
                Message::assistant("old answer"),
            ]
        })
        .collect();
    let conversation = StandardConversation::new(
        "unused",
        true,
        Some(history),
        Some(backend),
        crate::config::RunLimits {
            compaction_threshold_tokens: std::num::NonZeroU64::new(1),
            ..Default::default()
        },
    );
    let mut fixture = LoopFixture::assessed(12, assessment(check));
    fixture.configure(|ctx| ctx.completion_nudge_budget = 10);
    fixture.conversation(Box::new(conversation));
    let mut turns: Vec<_> = (0..10)
        .map(|index| {
            vec![
                MockStreamEvent::text(format!("answer {index}")),
                MockStreamEvent::final_response(Usage::new().input_tokens(2).output_tokens(1)),
            ]
        })
        .collect();
    turns.push(finished_turn("done", "finished"));
    let _run = fixture.run("current prompt", turns).await;
    assert!(!compactions.lock().unwrap().is_empty(), "must compact");
    let contexts = observed.lock().unwrap();
    assert_eq!(contexts.len(), 1);
    let transcript = &contexts[0].transcript;
    assert_eq!(transcript[0].text, "current prompt");
    for index in 0..10 {
        assert_eq!(
            transcript
                .iter()
                .filter(|message| message.text == format!("answer {index}"))
                .count(),
            if index == 9 { 2 } else { 1 },
            "drafts survive compaction, and Done also exposes the saved answer",
        );
    }
    assert!(transcript.iter().all(|message| {
        !message.text.contains("old prompt") && !message.text.contains("old answer")
    }));
    let assistants: Vec<_> = transcript
        .iter()
        .filter(|message| message.role == DoneRole::Assistant)
        .collect();
    let draft = assistants[assistants.len() - 2];
    let completion = assistants.last().unwrap();
    assert_eq!(draft.text, "answer 9");
    assert!(draft.tool_calls.is_empty());
    assert_eq!(completion.text, draft.text);
    assert_eq!(completion.tool_calls.len(), 1);
    assert_eq!(completion.tool_calls[0].name, "Done");
}

async fn always_retry_accepts_after_budget(budget: usize, id: &str) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let check = DoneCheck::new(move |ctx| {
        let attempt = counter.fetch_add(1, Ordering::SeqCst);
        if attempt > 0 {
            let result_message = ctx
                .transcript
                .iter()
                .find(|message| {
                    message
                        .tool_results
                        .iter()
                        .any(|result| result.id == "done-0")
                })
                .expect("rejected Done retains its tool-result provenance");
            let result = &result_message.tool_results[0];
            assert!(result.text.contains("still unsatisfied"));
            assert_eq!(result_message.tool_results.len(), 1);
        }
        async { DoneVerdict::Retry("still unsatisfied".into()) }
    });
    let mut fixture = LoopFixture::assessed(budget, assessment(check)).identified(id);
    let (_subscription, mut rx) = subscribe_run(id);
    let run = fixture
        .run(
            "go",
            (0..=budget).map(|i| finished_turn(&format!("done-{i}"), &format!("summary-{i}"))),
        )
        .await;
    assert_eq!(
        run.summary.as_deref(),
        Some(format!("summary-{budget}").as_str())
    );
    assert_eq!(calls.load(Ordering::SeqCst), budget + 1);
    fixture.assert_request_count(budget + 1, "retry budget limits additional turns");
    if budget > 0 {
        fixture.assert_request_text(1, "still unsatisfied");
    }
    let events = drain_events(&mut rx);
    assert!(
        events.iter().all(|event| !matches!(
            event.kind(),
            EventKind::LogLine {
                level: LogLevel::Error,
                ..
            }
        )),
        "budget exhaustion must not emit an error"
    );
    let warnings: Vec<_> = events
        .iter()
        .filter_map(|event| match event.kind() {
            EventKind::LogLine {
                level: LogLevel::Warn,
                line,
                ..
            } if !line.starts_with("stream anomaly [") => Some(line),
            _ => None,
        })
        .collect();
    assert_eq!(
        warnings.len(),
        1,
        "only acceptance at exhaustion emits a non-stream warning"
    );
    assert!(warnings[0].contains("still unsatisfied"));
    assert!(warnings[0].contains("Done was accepted"));
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event.kind(), EventKind::Done { .. }))
            .count(),
        1
    );
}

#[tokio::test]
async fn always_retry_budget_one_accepts_second_done_with_one_warning() {
    always_retry_accepts_after_budget(1, "always-retry-budget-one").await;
}

#[tokio::test]
async fn always_retry_budget_zero_accepts_immediately_with_one_warning() {
    always_retry_accepts_after_budget(0, "always-retry-budget-zero").await;
}

#[tokio::test]
async fn generated_chat_stage_delivers_done_answers() {
    for (case, reply_text, delegated) in [
        ("answer-only", "", false),
        ("answer-with-narration", "Here's what I found:", false),
        ("child-answer", "", true),
    ] {
        let run_id = format!("{case}-{}", uuid::Uuid::new_v4());
        let _debug = super::stream_log_tests::DebugRun::new(&run_id);
        let (_subscription, mut rx) = subscribe_run(&run_id);
        let mut fixture = LoopFixture::new().identified(&run_id);
        let model = crate::model_uri::ModelURI::parse("openai/gpt-4").unwrap();
        let mut definition =
            ChatDefinition::new("chat".into(), fixture.path.clone(), model.clone());
        definition
            .set_pending(
                "What is the timeout?",
                &model,
                "system",
                None,
                None,
                Vec::new(),
            )
            .unwrap();
        let ExecutorStage::Agent { stage, .. } = definition.next_stage().await.unwrap() else {
            panic!("expected generated chat agent");
        };
        fixture.assess(1, assessment(stage.done_check.expect("chat answer check")));
        let answer = "The timeout is 30 seconds, set in config.rs:42.";
        let mut completion = Vec::new();
        if !reply_text.is_empty() {
            completion.push(MockStreamEvent::text(reply_text));
        }
        completion.push(MockStreamEvent::tool_call(
            "answer-done",
            "Done",
            serde_json::json!({"summary": "Configuration inspected", "answer": answer}),
        ));
        let mut turns = Vec::new();
        if delegated {
            turns.push(scripted_turn([task_call(
                "inspect",
                "Scout",
                "Find the timeout",
            )]));
        }
        turns.push(scripted_turn(completion));
        if delegated {
            turns.push(reply_turn(answer, "Configuration inspected"));
        }
        let run = fixture.run(&stage.prompts[0], turns).await;
        assert_eq!(run.text_result.as_deref(), Some(answer), "{case}");
        fixture.assert_request_count(
            if delegated { 3 } else { 1 },
            "Done.answer completes without a retry",
        );
        let events = drain_events(&mut rx);
        let done_texts: Vec<_> = events
            .iter()
            .filter_map(|event| match event.kind() {
                EventKind::Done { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(done_texts, [answer], "{case}");
        assert!(
            events.iter().all(|event| !matches!(
                event.kind(),
                EventKind::LogLine { line, .. } if line.contains("done_without_text")
            )),
            "a delivered answer is not missing: {case}"
        );
        if delegated {
            let requests = fixture.model.requests();
            let results = request_tool_results(requests.last().unwrap());
            assert_eq!(results.len(), 1, "the parent receives one Task result");
            assert!(results[0].contains(answer), "{}", results[0]);
        }
    }
}

#[tokio::test]
async fn generated_chat_stage_recovers_saved_answer_with_textless_done() {
    use crate::events::{subscribe_run, LogLevel};
    use crate::test_support::drain_events;
    use rig_core::completion::message::AssistantContent;

    let run_id = format!("saved-answer-{}", uuid::Uuid::new_v4());
    let _debug = super::stream_log_tests::DebugRun::new(&run_id);
    let (_subscription, mut rx) = subscribe_run(&run_id);
    let mut fixture = LoopFixture::new().identified(&run_id);
    let model = crate::model_uri::ModelURI::parse("openai/gpt-4").unwrap();
    let mut definition = ChatDefinition::new("chat".into(), fixture.path.clone(), model.clone());
    definition
        .set_pending("hello", &model, "system", None, None, Vec::new())
        .unwrap();
    let ExecutorStage::Agent { stage, .. } = definition.next_stage().await.unwrap() else {
        panic!("expected generated chat agent");
    };
    fixture.assess(
        1,
        DoneAssessment::new(
            [],
            Some(stage.done_check.expect("chat answer check")),
            None,
            true,
        ),
    );
    fixture.nudge_budget(1);
    let answer = "The original complete answer";
    let summary = "Saved answer delivered";
    let run = fixture
        .run(
            &stage.prompts[0],
            [
                scripted_turn([MockStreamEvent::text(answer)]),
                finished_turn("saved-answer-done", summary),
            ],
        )
        .await;
    assert_eq!(run.text_result.as_deref(), Some(answer));
    assert_eq!(run.summary.as_deref(), Some(summary));
    let diagnostics: Vec<_> = drain_events(&mut rx)
        .into_iter()
        .filter_map(|event| match event.kind() {
            EventKind::LogLine { level, line } if line.starts_with("stream") => {
                Some((*level, line.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(diagnostics.len(), 2, "{diagnostics:?}");
    for (turn, (level, line)) in diagnostics.iter().enumerate() {
        assert_eq!(*level, LogLevel::Debug);
        assert!(line.starts_with(&format!("stream: turn={turn} ")), "{line}");
    }
    assert!(diagnostics[0]
        .1
        .contains(&format!(" text_len={} ", answer.chars().count())));
    assert!(diagnostics[0].1.contains(" tool_calls=[] "));
    assert!(diagnostics[1].1.contains(" text_len=0 "));
    assert!(diagnostics[1].1.contains(" tool_calls=[Done] "));
    fixture.assert_request_count(2, "saved answer satisfies the generated chat check");
    fixture.assert_request_text(1, "Your previous answer is saved. Do not repeat it.");

    let messages = run
        .conversation
        .as_ref()
        .expect("finalized conversation")
        .messages();
    let assistants: Vec<_> = messages
        .iter()
        .filter_map(|message| match message {
            Message::Assistant(message) => Some(message),
            _ => None,
        })
        .collect();
    assert_eq!(assistants.len(), 2);
    let texts: Vec<_> = assistants
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|content| match content {
            AssistantContent::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(texts.iter().filter(|text| **text == answer).count(), 1);
    assert!(matches!(
        assistants[0].content.as_slice(),
        [AssistantContent::Text(text)] if text.text == answer
    ));
    assert!(
        matches!(
            assistants[1].content.as_slice(),
            [AssistantContent::ToolCall(call)]
                if call.function.name == "Done"
                    && call.function.arguments.get("summary") == Some(&serde_json::json!(summary))
        ),
        "the actual completing turn must contain only Done, without answer text"
    );
}

#[tokio::test]
async fn generated_chat_stage_retries_textless_done_after_draft_then_accepts_answer() {
    let mut fixture = LoopFixture::new();
    let model = crate::model_uri::ModelURI::parse("openai/gpt-4").unwrap();
    let mut definition = ChatDefinition::new("chat".into(), fixture.path.clone(), model.clone());
    definition
        .set_pending("hello", &model, "system", None, None, Vec::new())
        .unwrap();
    let ExecutorStage::Agent { stage, .. } = definition.next_stage().await.unwrap() else {
        panic!("expected generated chat agent");
    };
    fixture.assess(1, assessment(stage.done_check.expect("chat answer check")));
    fixture.conversation(Box::new(StandardConversation::new(
        "unused",
        false,
        Some(vec![
            Message::user("earlier prompt"),
            Message::assistant("earlier answer"),
        ]),
        None,
        crate::config::RunLimits::default(),
    )));
    let draft_path = fixture.path.join("draft.txt");
    std::fs::write(&draft_path, "draft context").unwrap();
    let notes_path = fixture.path.join("notes.txt");
    std::fs::write(&notes_path, "supporting notes").unwrap();
    let run = fixture
        .run(
            &stage.prompts[0],
            [
                scripted_turn([
                    MockStreamEvent::text("Here is a draft"),
                    read_call("read-draft", &draft_path),
                    read_call("read-notes", &notes_path),
                ]),
                scripted_turn([
                    MockStreamEvent::reasoning("reasoning is not a visible answer"),
                    done_call("summary-only", "x"),
                ]),
                reply_turn("The answer", "x"),
            ],
        )
        .await;
    assert_eq!(run.text_result.as_deref(), Some("The answer"));
    assert_eq!(run.summary.as_deref(), Some("x"));
    fixture.assert_request_count(
        3,
        "earlier answers, reasoning and summary cannot satisfy chat check",
    );
    fixture.assert_request_text(2, "No answer was given. Call Done again, alone, with the complete answer in its `answer` argument.");
    let requests = fixture.model.requests();
    let Message::User { content } = requests[1]
        .chat_history
        .last()
        .expect("tool continuation")
        .as_ref()
    else {
        panic!("tool continuation must be a user message");
    };
    use rig_core::completion::message::{ToolResultContent, UserContent};
    let [UserContent::ToolResult(draft), UserContent::ToolResult(notes)] = content.as_slice()
    else {
        panic!("the user message must contain only both tool results");
    };
    for (result, id, payload) in [
        (draft, "read-draft", "draft context"),
        (notes, "read-notes", "supporting notes"),
    ] {
        assert_eq!(result.call.to_string(), id);
        assert!(
            result.content.iter().any(|block| matches!(
                block,
                ToolResultContent::Text(text) if text.text.contains(payload)
            )),
            "missing payload for {id}"
        );
    }
    let messages = run
        .conversation
        .as_ref()
        .expect("persisted conversation")
        .messages();
    assert!(
        messages.windows(2).all(|pair| !matches!(
            (&pair[0], &pair[1]),
            (Message::User { .. }, Message::User { .. })
        )),
        "scripted chat history must not contain consecutive user messages"
    );
}
