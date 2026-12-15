//! Headless tests; included as a child of `request_usage` by the parent module.
use super::*;
use crate::clients::backends::anthropic::capture_compaction;
use crate::events::{subscribe_run, CorrId, EventContext, ReceiverHalf, TryRecvError};
use futures::{stream, StreamExt};
use rig_core::message::Origin;
use rig_core::streaming::Relayed;
use serde_json::{json, Value};
use std::sync::Arc;

fn corr() -> CorrId {
    CorrId::new()
        .with_run(uuid::Uuid::new_v4().to_string())
        .with_stage("implement")
        .with_stage_run_id("stage-instance")
        .with_turn(7)
        .with_turn_token("caller-turn")
        .with_attempt(2)
}

fn response(usage: Usage, raw: Value) -> CompletionResponse {
    CompletionResponse::new(
        vec![],
        usage,
        Origin::new("test-wire", "provider", "model"),
        raw,
    )
}

fn done(corr: &CorrId, chain: &str, response: CompletionResponse) -> UsageStream {
    UsageStream::new(
        Streamed::relay(
            "headless",
            Box::pin(stream::iter([Ok(Relayed::Done(Arc::new(response)))])),
        ),
        RequestUsage::new(
            &EventRoute::new(corr.clone(), EventContext::default()),
            "provider",
            "model",
            chain,
        ),
    )
}

fn published(rx: &mut ReceiverHalf<EventKind>, corr: &CorrId) -> ModelCallUsage {
    published_for_case("usage publication", rx, corr)
}

fn published_for_case(
    case: &str,
    rx: &mut ReceiverHalf<EventKind>,
    corr: &CorrId,
) -> ModelCallUsage {
    let event = rx
        .try_recv()
        .unwrap_or_else(|error| panic!("{case}: usage published synchronously on drop: {error:?}"));
    assert_eq!(event.corr_id(), corr, "{case}: usage correlation");
    match event.into_kind() {
        EventKind::ModelCallUsage { usage } => usage,
        other => panic!("{case}: unexpected event: {other:?}"),
    }
}

#[test]
fn record_opt_before_capture_preserves_unreported_attempt_and_emits_once() {
    let corr = corr();
    let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
    let owner = RequestUsage::new(
        &EventRoute::new(corr.clone(), EventContext::default()),
        "provider",
        "model",
        "child",
    );
    let mut record = owner.record_opt().expect("new request has a record");
    assert!(!record.request_id.is_empty());
    assert!(!record.reported);
    assert!(!record.completed);
    assert_eq!(record.raw, Value::Null);
    let request_id = record.request_id.clone();
    record.model = "changed clone".into();
    assert_eq!(owner.record_opt().unwrap().model, "model");
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

    drop(owner);
    let emitted = published(&mut rx, &corr);
    assert_eq!(emitted.request_id, request_id);
    assert!(!emitted.reported);
    assert!(!emitted.completed);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
}

#[test]
fn request_context_survives_drop_for_completion_and_compaction() {
    for compaction in [false, true] {
        let corr = corr();
        let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
        let context = EventContext {
            model: Some("selected-model".into()),
            task_kind: Some("Implement".into()),
        };
        let route = EventRoute::new(corr.clone(), context.clone());
        let mut owner = RequestUsage::new(&route, "provider", "selected-model", "child");
        drop(route);
        if compaction {
            owner.mark_compaction();
        }
        drop(owner);
        let event = rx.try_recv().unwrap();
        assert_eq!(event.corr_id(), &corr);
        assert_eq!(event.context(), &context);
        let EventKind::ModelCallUsage { usage } = event.into_kind() else {
            panic!("expected request accounting");
        };
        assert_eq!(usage.model, "selected-model");
        assert_eq!(
            usage.request_kind,
            if compaction { "compaction" } else { "" }
        );
        assert!(rx.try_recv().is_err());
    }
}

#[test]
fn compaction_cancelled_before_response_keeps_request_kind() {
    let corr = corr();
    let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
    let mut owner = RequestUsage::new(
        &EventRoute::new(corr.clone(), EventContext::default()),
        "anthropic",
        "model",
        "",
    );
    owner.mark_compaction();
    drop(owner);
    let record = published(&mut rx, &corr);
    assert_eq!(record.request_kind, "compaction");
    assert!(!record.completed);
    assert!(!record.reported);
}

#[test]
fn compaction_capture_cases() {
    for (name, raw, completed, expected) in [
        (
            "compaction_iterations_are_charged_without_summary_prose",
            json!({
                "content": [{"type": "compaction", "content": null, "signature": "secret"}],
                "usage": {"input_tokens": 0, "output_tokens": 0, "iterations": [
                    {"type": "message", "input_tokens": 99999, "output_tokens": 99999},
                    {"type": "compaction", "input_tokens": 100, "output_tokens": 20,
                     "cache_read_input_tokens": 40, "cache_creation_input_tokens": 10},
                    {"type": "compaction", "input_tokens": 50, "output_tokens": 5}
                ]}
            }),
            true,
            json!({"prompt_tokens": 200, "completion_tokens": 25,
                "cached_input_tokens": 40, "cache_creation_input_tokens": 10, "turns": 0}),
        ),
        (
            "compaction_missing_counters_do_not_use_zero_top_level_totals",
            json!({"usage": {"input_tokens": 0, "output_tokens": 0}}),
            true,
            json!({"turns": 0}),
        ),
        (
            "compaction_error_json_retains_charges_without_completed_turn",
            json!({"type": "error", "error": {"message": "private HTTP failure"},
                "usage": {"iterations": [{"type": "compaction", "input_tokens": 100,
                    "output_tokens": 20, "cache_read_input_tokens": 40}]}}),
            false,
            json!({"prompt_tokens": 140, "completion_tokens": 20,
                "cached_input_tokens": 40, "turns": 0}),
        ),
        (
            "compaction_error_without_usage_does_not_invent_charges_or_turns",
            json!({"error": {"message": "private failure"}}),
            false,
            json!({"turns": 0}),
        ),
    ] {
        let corr = corr();
        let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
        let (model, chain) = if name == "compaction_iterations_are_charged_without_summary_prose" {
            ("selected-model", "parent/child")
        } else {
            ("model", "")
        };
        let mut owner = RequestUsage::new(
            &EventRoute::new(corr.clone(), EventContext::default()),
            "anthropic",
            model,
            chain,
        );
        owner.mark_compaction();
        capture_compaction(&mut owner, &raw, true);
        drop(owner);
        let record = published(&mut rx, &corr);
        assert_eq!(record.completed, completed, "{name}");
        let reported = expected.get("prompt_tokens").is_some();
        assert_eq!(record.reported, reported, "{name}");
        assert_eq!(record.agent_id, chain, "{name}");
        assert_eq!(record.model, model, "{name}");
        assert_eq!(record.request_kind, "compaction", "{name}");
        assert_eq!(
            serde_json::to_value(&record.usage).unwrap(),
            expected,
            "{name}"
        );
        if reported {
            assert_eq!(record.raw, json!({"usage": raw["usage"]}), "{name}");
        }
        if name == "compaction_error_without_usage_does_not_invent_charges_or_turns" {
            assert_eq!(
                record.raw,
                serde_json::to_value(Usage::default()).unwrap(),
                "{name}"
            );
        }
        assert!(
            !serde_json::to_string(&record).unwrap().contains("private"),
            "{name}"
        );
        empty(&mut rx);
    }
}

#[tokio::test]
async fn final_observation_is_request_local_and_only_available_after_drop() {
    let corr = corr();
    let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
    let mut stream = done(
        &corr,
        "same-chain",
        response(Usage::new().input_tokens(17), json!({})),
    );
    let observation = stream.observation();
    while stream.next().await.is_some() {}
    assert!(observation.take().is_none());
    empty(&mut rx);
    let mut unrelated = RequestUsage::new(
        &EventRoute::new(corr.clone(), EventContext::default()),
        "provider",
        "model",
        "same-chain",
    );
    unrelated.capture_usage(&Usage::new().input_tokens(999), &json!({}), false, false);
    drop(unrelated);
    drop(stream);
    assert_eq!(observation.take().unwrap().usage.prompt_tokens, Some(17));
    assert!(observation.take().is_none());
    assert_eq!(published(&mut rx, &corr).usage.prompt_tokens, Some(999));
    assert_eq!(published(&mut rx, &corr).usage.prompt_tokens, Some(17));
    empty(&mut rx);
}

#[tokio::test]
async fn stream_preserves_all_usage_metadata_keys_together() {
    let corr = corr();
    let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
    let raw = json!({
        "usage": {"input_tokens": 17},
        "usageMetadata": {"custom": 1},
        "usage_metadata": {"custom": 2},
        "copilot_usage": {"billing": 3},
        "content": "private"
    });
    let mut stream = done(
        &corr,
        "",
        response(Usage::new().input_tokens(17), raw.clone()),
    );
    while stream.next().await.is_some() {}
    drop(stream);
    let record = published(&mut rx, &corr);
    let mut expected = raw;
    expected.as_object_mut().unwrap().remove("content");
    assert_eq!(record.raw, expected);
    empty(&mut rx);
}

fn empty(rx: &mut ReceiverHalf<EventKind>) {
    empty_for_case("usage subscription", rx);
}

fn empty_for_case(case: &str, rx: &mut ReceiverHalf<EventKind>) {
    let result = rx.try_recv();
    assert!(
        matches!(result, Err(TryRecvError::Empty)),
        "{case}: expected empty subscription, actual {result:?}"
    );
}

#[tokio::test]
async fn aborting_pending_task_publishes_one_incomplete_request() {
    let corr = corr();
    let (sub, mut rx) = subscribe_run(corr.run().unwrap());
    let usage = RequestUsage::new(
        &EventRoute::new(corr.clone(), EventContext::default()),
        "provider",
        "model",
        "[task.aborted]",
    );
    let id = usage.record.as_ref().unwrap().request_id.clone();
    let (ready, started) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut stream = UsageStream::new(
            Streamed::relay("headless", Box::pin(stream::pending())),
            usage,
        );
        let mut next = Box::pin(stream.next());
        assert!(futures::poll!(next.as_mut()).is_pending());
        ready.send(()).unwrap();
        next.await
    });
    started.await.unwrap();
    empty(&mut rx);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let record = published(&mut rx, &corr);
    assert_eq!(record.request_id, id);
    assert_eq!(record.agent_id, "[task.aborted]");
    assert!(!record.completed);
    assert!(!record.reported);
    assert_eq!(record.usage.turns, 0);
    assert_eq!(record.usage.prompt_tokens, None);
    empty(&mut rx);
    drop(sub);
}

#[tokio::test]
async fn request_completion_outcome_cases() {
    for (case, usage, failure, expected) in [
        ("missing_usage", Usage::default(), None, json!({"turns": 1})),
        (
            "explicit_zero_usage",
            Usage::new().input_tokens(0).output_tokens(0),
            None,
            json!({"prompt_tokens": 0, "completion_tokens": 0, "turns": 1}),
        ),
        (
            "provider_error",
            Usage::new().input_tokens(25),
            Some(false),
            json!({"prompt_tokens": 25, "turns": 0}),
        ),
        (
            "provider_abort",
            Usage::new().input_tokens(25),
            Some(true),
            json!({"prompt_tokens": 25, "turns": 0}),
        ),
    ] {
        let corr = corr();
        let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
        let fallback_raw = serde_json::to_value(usage).unwrap();
        let reported = usage.is_reported();
        let raw = if failure.is_some() {
            json!({"usage": {"input_tokens": 25}, "error": "private failure"})
        } else {
            json!({"content": "private", "error": "private"})
        };
        let mut response = response(usage, raw);
        match failure {
            Some(true) => response.aborted = Some("private cancellation".into()),
            Some(false) => response.error = Some("private failure".into()),
            None => {}
        }
        let chain = if failure.is_some() {
            "[task.a3f1]"
        } else {
            "root"
        };
        let mut stream = done(&corr, chain, response);
        if failure.is_none() {
            assert!(stream.next().await.is_none(), "{case}");
        } else {
            while stream.next().await.is_some() {}
        }
        drop(stream);
        let record = published(&mut rx, &corr);
        assert_eq!(record.completed, failure.is_none(), "{case}");
        assert_eq!(record.reported, reported, "{case}");
        assert_eq!(
            serde_json::to_value(&record.usage).unwrap(),
            expected,
            "{case}"
        );
        let expected_raw = if failure.is_some() {
            json!({"usage": {"input_tokens": 25}})
        } else {
            fallback_raw
        };
        assert_eq!(record.raw, expected_raw, "{case}");
    }
}

// These frames go through the production wire decoders, not synthetic normalized
// CompletionResponses: upgrading rig must not silently change what we persist.
fn decode_usage_fixture<W>(wire: &W, frames: Vec<Value>) -> CompletionResponse
where
    W: rig_core::wire::Wire<Op = Completion, Frame = rig_core::wire::WireFrame>,
{
    rig_core::wire::decode_reply(
        wire,
        &rig_core::completion::CompletionRequest::new("private prompt"),
        rig_core::wire::Mode::Streaming,
        frames
            .into_iter()
            .map(|frame| rig_core::wire::WireFrame::Text(frame.to_string())),
    )
    .unwrap()
}

async fn assert_wire_usage(
    case: &str,
    corr: &CorrId,
    response: CompletionResponse,
    expected_raw: Value,
    expected: Value,
) -> ModelCallUsage {
    for (name, actual) in [
        ("prompt_tokens", response.usage.input_tokens),
        ("completion_tokens", response.usage.output_tokens),
        ("cached_input_tokens", response.usage.cached_input_tokens),
        (
            "cache_creation_input_tokens",
            response.usage.cache_creation_input_tokens,
        ),
        ("reasoning_tokens", response.usage.reasoning_tokens),
    ] {
        assert_eq!(
            actual,
            expected[name].as_u64(),
            "{case}: wire usage field {name}"
        );
    }
    // Verify the wire actually preserved the provider counters before capture.
    for (key, value) in expected_raw.as_object().unwrap() {
        assert_eq!(&response.raw[key], value, "{case}: wire raw field {key}");
    }
    let (sub, mut rx) = subscribe_run(corr.run().unwrap());
    let mut stream = done(corr, "[task.fixture]", response);
    assert!(stream.next().await.is_none(), "{case}: stream exhausted");
    drop(stream);
    let record = published_for_case(case, &mut rx, corr);
    assert_eq!(record.raw, expected_raw, "{case}: captured raw usage");
    assert_eq!(
        serde_json::to_value(&record.usage).unwrap(),
        expected,
        "{case}: captured usage"
    );
    assert!(record.reported, "{case}: usage reported");
    assert!(record.completed, "{case}: request completed");
    assert!(
        !record.raw.to_string().contains("private"),
        "{case}: private content in raw usage: {:?}",
        record.raw
    );
    empty_for_case(case, &mut rx);
    drop(sub);
    record
}

fn assert_successive_requests(case: &str, records: &[ModelCallUsage]) {
    assert_eq!(records.len(), 2, "{case}: request count");
    assert_ne!(
        records[0].request_id, records[1].request_id,
        "{case}: distinct requests"
    );
    assert_eq!(
        records[0].agent_id, records[1].agent_id,
        "{case}: same agent"
    );
    let prompts: Vec<_> = records
        .iter()
        .map(|r| r.usage.prompt_tokens.unwrap())
        .collect();
    assert_eq!(prompts, [50_000, 60_000], "{case}: successive prompts");
    assert_eq!(
        prompts.iter().sum::<u64>(),
        110_000,
        "{case}: total prompt tokens"
    );
    assert_eq!(
        records[1].usage.cached_input_tokens,
        Some(40_000),
        "{case}: second cached input"
    );
    assert_eq!(
        records.iter().map(|r| r.usage.turns).sum::<usize>(),
        2,
        "{case}: total turns"
    );
}

type WireFixture = fn(u64, u64, bool) -> (CompletionResponse, Value, Value);

fn anthropic_fixture(
    input: u64,
    cached: u64,
    _copilot: bool,
) -> (CompletionResponse, Value, Value) {
    let start = json!({"input_tokens": input - cached - 10_000, "output_tokens": 0,
        "cache_read_input_tokens": cached, "cache_creation_input_tokens": 10_000,
        "cache_creation": {"ephemeral_5m_input_tokens": 7_000, "ephemeral_1h_input_tokens": 3_000}});
    let end = json!({"output_tokens": 2_000, "output_tokens_details": {"thinking_tokens": 500}});
    let response = decode_usage_fixture(
        &rig_core::providers::anthropic::AnthropicConfig::new("unused")
            .completion("claude-sonnet-4-6"),
        vec![
            json!({"type": "message_start", "message": {"id": "msg_fixture", "type": "message",
                "role": "assistant", "model": "claude-sonnet-4-6", "content": [], "usage": start}}),
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "private answer"}}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": end}),
            json!({"type": "message_stop"}),
        ],
    );
    let mut usage = start;
    usage
        .as_object_mut()
        .unwrap()
        .extend(end.as_object().unwrap().clone());
    (
        response,
        json!({"usage": usage}),
        json!({"prompt_tokens": input, "completion_tokens": 2_000, "cached_input_tokens": cached, "cache_creation_input_tokens": 10_000, "reasoning_tokens": 500, "turns": 1}),
    )
}

fn chat_fixture(input: u64, cached: u64, copilot: bool) -> (CompletionResponse, Value, Value) {
    use rig_core::providers::openai::wire::{OpenAIConfig, OPENAI};
    let dialect = if copilot {
        &rig_core::providers::copilot::DIALECT
    } else {
        &OPENAI
    };
    let usage = json!({"prompt_tokens": input, "completion_tokens": 1_000, "total_tokens": input + 1_000,
            "prompt_tokens_details": {"cached_tokens": cached},
            "completion_tokens_details": {"reasoning_tokens": 500}});
    let billing = json!({"total_nano_aiu": 42, "token_details": [{"token_type": "cache_read", "token_count": cached}]});
    let mut terminal = json!({"id": "chat_fixture", "object": "chat.completion.chunk", "created": 0,
            "model": "gpt-4o", "choices": [], "usage": usage});
    let mut raw = json!({"usage": usage});
    if copilot {
        terminal["copilot_usage"] = billing.clone();
        raw["copilot_usage"] = billing;
    }
    let response = decode_usage_fixture(
        &OpenAIConfig::with_key(dialect, "unused").chat("gpt-4o"),
        vec![
            json!({"id": "chat_fixture", "object": "chat.completion.chunk", "created": 0,
                "model": "gpt-4o", "choices": [{"index": 0, "delta": {"role": "assistant", "content": "private answer"}, "finish_reason": null}]}),
            json!({"id": "chat_fixture", "object": "chat.completion.chunk", "created": 0,
                "model": "gpt-4o", "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}),
            terminal,
        ],
    );
    (
        response,
        raw,
        json!({"prompt_tokens": input, "completion_tokens": 1_000, "cached_input_tokens": cached, "reasoning_tokens": 500, "turns": 1}),
    )
}

fn responses_fixture(input: u64, cached: u64, copilot: bool) -> (CompletionResponse, Value, Value) {
    use rig_core::providers::openai::{OpenAIConfig, Route};
    let config = if copilot {
        OpenAIConfig::with_key(&rig_core::providers::copilot::DIALECT, "unused")
    } else {
        OpenAIConfig::new("unused")
    }
    .with_route(Route::Responses)
    .client();
    let usage = json!({"input_tokens": input, "output_tokens": 1_000, "total_tokens": input + 1_000,
            "input_tokens_details": {"cached_tokens": cached},
            "output_tokens_details": {"reasoning_tokens": 500}});
    let mut terminal = json!({"type": "response.completed", "response": {
            "id": "resp_fixture", "object": "response", "status": "completed", "model": "gpt-4o",
            "output": [{"id": "msg_fixture", "type": "message", "role": "assistant", "status": "completed",
                "content": [{"type": "output_text", "text": "private answer", "annotations": []}]}], "usage": usage}});
    let mut raw = json!({"usage": usage});
    if copilot {
        let billing = json!({"total_nano_aiu": 123});
        terminal["copilot_usage"] = billing.clone();
        raw["copilot_usage"] = billing;
    }
    let response = decode_usage_fixture(&config.completion("gpt-4o").wire, vec![terminal]);
    (
        response,
        raw,
        json!({"prompt_tokens": input, "completion_tokens": 1_000, "cached_input_tokens": cached, "reasoning_tokens": 500, "turns": 1}),
    )
}

#[tokio::test]
async fn stream_wire_usage_cases() {
    for (name, fixture, variants) in [
        (
            "anthropic_stream_wire_keeps_disjoint_cache_and_reasoning_metadata",
            anthropic_fixture as WireFixture,
            &[false][..],
        ),
        (
            "chat_stream_wire_keeps_inclusive_usage_and_copilot_billing",
            chat_fixture as WireFixture,
            &[false, true][..],
        ),
        (
            "responses_stream_wire_keeps_usage_and_sibling_copilot_billing",
            responses_fixture as WireFixture,
            &[false, true][..],
        ),
    ] {
        for &copilot in variants {
            let case = format!("{name}/copilot={copilot}");
            let corr = corr();
            let mut records = Vec::new();
            for (input, cached) in [(50_000, 0), (60_000, 40_000)] {
                let (response, raw, expected) = fixture(input, cached, copilot);
                records.push(assert_wire_usage(&case, &corr, response, raw, expected).await);
            }
            assert_successive_requests(&case, &records);
        }
    }
}

#[test]
fn local_compaction_stream_keeps_tokens_without_counting_a_turn() {
    let corr = corr();
    let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
    let mut owner = RequestUsage::new(
        &EventRoute::new(corr.clone(), EventContext::default()),
        "provider",
        "model",
        "",
    );
    owner.mark_compaction();
    let mut usage = Usage::default();
    usage.input_tokens = Some(30);
    usage.output_tokens = Some(7);
    let mut stream = UsageStream::new(
        Streamed::relay(
            "headless",
            Box::pin(stream::iter([Ok(Relayed::Done(Arc::new(response(
                usage,
                json!({}),
            ))))])),
        ),
        owner,
    );
    futures::executor::block_on(async { while stream.next().await.is_some() {} });
    drop(stream);
    let record = published(&mut rx, &corr);
    assert_eq!(record.request_kind, "compaction");
    assert!(record.completed);
    assert_eq!(record.usage.turns, 0);
    assert_eq!(record.usage.prompt_tokens, Some(30));
    assert_eq!(record.usage.completion_tokens, Some(7));
}
