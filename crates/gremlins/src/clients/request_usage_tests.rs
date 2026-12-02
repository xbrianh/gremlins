//! Headless tests; included as a child of `request_usage` by the parent module.
use super::*;
use crate::clients::backends::anthropic::capture_compaction;
use crate::events::{subscribe_run, ReceiverHalf, TryRecvError};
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
        RequestUsage::new(corr, "provider", "model", chain),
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
fn compaction_cancelled_before_response_keeps_request_kind() {
    let corr = corr();
    let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
    let mut owner = RequestUsage::new(&corr, "anthropic", "model", "");
    owner.mark_compaction();
    drop(owner);
    let record = published(&mut rx, &corr);
    assert_eq!(record.request_kind, "compaction");
    assert!(!record.completed);
    assert!(!record.reported);
}

#[tokio::test]
async fn compaction_then_agent_turn_persists_one_turn_and_both_requests() {
    use crate::executor::accounting::AccountingCollector;
    use crate::executor::state::FileSystemStateStore;

    let corr = corr();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("state.json"), "{}").unwrap();
    let store = Arc::new(FileSystemStateStore::from_path(dir.path().to_path_buf()));
    let collector = AccountingCollector::start(corr.run().unwrap(), store).unwrap();
    collector
        .register_execution(corr.stage_run_id().unwrap(), "pipeline/agent")
        .unwrap();

    let mut compaction = RequestUsage::new(&corr, "anthropic", "model", "agent");
    compaction.mark_compaction();
    capture_compaction(
        &mut compaction,
        &json!({
            "usage": {"iterations": [{"type": "compaction",
                "input_tokens": 100, "output_tokens": 20,
                "cache_read_input_tokens": 40, "cache_creation_input_tokens": 10}]}
        }),
        true,
    );
    drop(compaction);
    let mut usage = Usage::default();
    usage.input_tokens = Some(30);
    usage.output_tokens = Some(5);
    let mut agent = done(&corr, "agent", response(usage, json!({})));
    while agent.next().await.is_some() {}
    drop(agent);
    collector.flush().await.unwrap();

    let read = |name: &str| -> Value {
        serde_json::from_slice(&std::fs::read(dir.path().join(name)).unwrap()).unwrap()
    };
    let run = read("state.json");
    let execution: Value = serde_json::from_str(
        std::fs::read_to_string(dir.path().join("token_usage.jsonl"))
            .unwrap()
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    for summary in [&run["token_usage"], &execution] {
        assert_eq!(summary["turns"], 1);
        assert_eq!(summary["prompt_tokens"], 180);
        assert_eq!(summary["completion_tokens"], 25);
        assert_eq!(summary["cached_input_tokens"], 40);
        assert_eq!(summary["cache_creation_input_tokens"], 10);
    }
    let journal = read("native_accounting.json");
    let records = journal["records"].as_array().unwrap();
    assert_eq!(records.len(), 2);
    assert_ne!(
        records[0]["usage"]["request_id"],
        records[1]["usage"]["request_id"]
    );
    for record in records {
        assert_eq!(record["usage"]["completed"], true);
        assert_eq!(record["usage"]["reported"], true);
    }
}

#[test]
fn compaction_capture_cases() {
    for (name, raw, completed, reported, prompt, completion, cached, creation) in [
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
            true,
            Some(200),
            Some(25),
            Some(40),
            Some(10),
        ),
        (
            "compaction_missing_counters_do_not_use_zero_top_level_totals",
            json!({"usage": {"input_tokens": 0, "output_tokens": 0}}),
            true,
            false,
            None,
            None,
            None,
            None,
        ),
        (
            "compaction_error_json_retains_charges_without_completed_turn",
            json!({"type": "error", "error": {"message": "private HTTP failure"},
                "usage": {"iterations": [{"type": "compaction", "input_tokens": 100,
                    "output_tokens": 20, "cache_read_input_tokens": 40}]}}),
            false,
            true,
            Some(140),
            Some(20),
            Some(40),
            None,
        ),
        (
            "compaction_error_without_usage_does_not_invent_charges_or_turns",
            json!({"error": {"message": "private failure"}}),
            false,
            false,
            None,
            None,
            None,
            None,
        ),
    ] {
        let corr = corr();
        let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
        let (model, chain) = if name == "compaction_iterations_are_charged_without_summary_prose" {
            ("selected-model", "parent/child")
        } else {
            ("model", "")
        };
        let mut owner = RequestUsage::new(&corr, "anthropic", model, chain);
        owner.mark_compaction();
        capture_compaction(&mut owner, &raw, true);
        drop(owner);
        let record = published(&mut rx, &corr);
        assert_eq!(record.completed, completed, "{name}");
        assert_eq!(record.reported, reported, "{name}");
        assert_eq!(record.agent_id, chain, "{name}");
        assert_eq!(record.model, model, "{name}");
        assert_eq!(record.request_kind, "compaction", "{name}");
        assert_eq!(record.usage.turns, 0, "{name}");
        assert_eq!(record.usage.prompt_tokens, prompt, "{name}");
        assert_eq!(record.usage.completion_tokens, completion, "{name}");
        assert_eq!(record.usage.cached_input_tokens, cached, "{name}");
        assert_eq!(record.usage.cache_creation_input_tokens, creation, "{name}");
        if reported {
            assert_eq!(record.raw, json!({"usage": raw["usage"]}), "{name}");
        }
        if name == "compaction_error_without_usage_does_not_invent_charges_or_turns" {
            assert_eq!(
                serde_json::to_value(&record.usage).unwrap(),
                json!({"turns": 0}),
                "{name}"
            );
            assert_eq!(
                record.raw,
                serde_json::to_value(Usage::default()).unwrap(),
                "{name}"
            );
        }
        if name == "compaction_error_json_retains_charges_without_completed_turn" {
            assert!(
                !serde_json::to_string(&record).unwrap().contains("private"),
                "{name}"
            );
        }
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
    let mut unrelated = RequestUsage::new(&corr, "provider", "model", "same-chain");
    unrelated.capture_usage(&Usage::new().input_tokens(999), &json!({}), false, false);
    drop(unrelated);
    drop(stream);
    assert_eq!(observation.take().unwrap().input_tokens, Some(17));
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
async fn missing_usage_stays_missing_and_fallback_never_copies_response() {
    for usage in [
        Usage::default(),
        Usage::new().input_tokens(0).output_tokens(0),
    ] {
        let corr = corr();
        let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
        let expected = serde_json::to_value(usage).unwrap();
        let reported = usage.is_reported();
        let mut stream = done(
            &corr,
            "root",
            response(usage, json!({"content": "private", "error": "private"})),
        );
        assert!(stream.next().await.is_none());
        drop(stream);
        let record = published(&mut rx, &corr);
        assert!(record.completed);
        assert_eq!(record.reported, reported);
        assert_eq!(record.raw, expected);
        assert_eq!(
            record.usage.prompt_tokens,
            if reported { Some(0) } else { None }
        );
        assert_eq!(
            record.usage.completion_tokens,
            if reported { Some(0) } else { None }
        );
        assert_eq!(record.usage.turns, 1);
    }
}

#[tokio::test]
async fn aborting_pending_task_publishes_one_incomplete_request() {
    let corr = corr();
    let (sub, mut rx) = subscribe_run(corr.run().unwrap());
    let usage = RequestUsage::new(&corr, "provider", "model", "[task.aborted]");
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
async fn provider_error_or_abort_keeps_reported_usage_without_completed_turn() {
    for aborted in [false, true] {
        let mut response = response(
            Usage::new().input_tokens(25),
            json!({"usage": {"input_tokens": 25}, "error": "private failure"}),
        );
        if aborted {
            response.aborted = Some("private cancellation".into());
        } else {
            response.error = Some("private failure".into());
        }
        let corr = corr();
        let (_sub, mut rx) = subscribe_run(corr.run().unwrap());
        let mut stream = done(&corr, "[task.a3f1]", response);
        while let Some(item) = stream.next().await {
            let _ = item;
        }
        drop(stream);
        let record = published(&mut rx, &corr);
        assert!(!record.completed);
        assert!(record.reported);
        assert_eq!(record.usage.prompt_tokens, Some(25));
        assert_eq!(record.usage.turns, 0);
        assert_eq!(record.raw, json!({"usage": {"input_tokens": 25}}));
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
    assert_eq!(
        records[0].usage.prompt_tokens,
        Some(50_000),
        "{case}: first prompt"
    );
    assert_eq!(
        records[1].usage.prompt_tokens,
        Some(60_000),
        "{case}: second prompt"
    );
    assert_eq!(
        records[1].usage.cached_input_tokens,
        Some(40_000),
        "{case}: second cached input"
    );
    assert_eq!(
        records
            .iter()
            .map(|r| r.usage.prompt_tokens.unwrap())
            .sum::<u64>(),
        110_000,
        "{case}: total prompt tokens"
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
    for (name, fixture, copilot) in [
        (
            "anthropic_stream_wire_keeps_disjoint_cache_and_reasoning_metadata",
            anthropic_fixture as WireFixture,
            false,
        ),
        (
            "chat_stream_wire_keeps_inclusive_usage_and_copilot_billing/openai",
            chat_fixture as WireFixture,
            false,
        ),
        (
            "chat_stream_wire_keeps_inclusive_usage_and_copilot_billing/copilot",
            chat_fixture as WireFixture,
            true,
        ),
        (
            "responses_stream_wire_keeps_usage_and_sibling_copilot_billing/openai",
            responses_fixture as WireFixture,
            false,
        ),
        (
            "responses_stream_wire_keeps_usage_and_sibling_copilot_billing/copilot",
            responses_fixture as WireFixture,
            true,
        ),
    ] {
        let corr = corr();
        let mut records = Vec::new();
        for (input, cached) in [(50_000, 0), (60_000, 40_000)] {
            let (response, raw, expected) = fixture(input, cached, copilot);
            records.push(assert_wire_usage(name, &corr, response, raw, expected).await);
        }
        assert_successive_requests(name, &records);
    }
}
