//! Consume one model stream and report its outcome to the agent loop.

use std::time::{Duration, Instant};

use crate::clients::request_usage::UsageStream;
use rig_core::completion::message::{Origin, Reasoning};
use rig_core::streaming::{Item, StreamEvent};

use crate::clients::cancel::CancelToken;
use crate::clients::error::ClientError;
use crate::clients::format::{apply_chunk, format_tool_call};
use crate::events::EventKind;

use super::agent_loop::{retry_backoff, LoopOpts, LoopState, StreamTurnOutcome, StreamTurnOutput};
use super::done_helpers::done_answer;
use super::event_emit::emit_cancellable;
use super::stream_diagnostics::stream_diagnostics;

// rig-core 0.46 streams no usage: StreamEvent has only Start, Text, Reasoning,
// Arguments and End. The Anthropic decoder reads usage from message_start and
// each message_delta into internal counters, reporting them only with the final
// response. Exact token counts therefore reach the TUI once per model call via
// TurnComplete.invocation_totals; the reasoning header estimates output tokens
// from streamed text in between.
// If a later rig release streams partial usage or exposes the message_start
// input count, map it here to an event consumed by the TUI reasoning band, which
// can show those counts instead of character estimates. The obvious first win
// is exact input tokens at the start of each Anthropic call.
fn chunk_event(chunk: &Item<StreamEvent>) -> Option<EventKind> {
    match chunk {
        Item::Event(StreamEvent::Text { text, .. }) => {
            Some(EventKind::StreamChunk { text: text.clone() })
        }
        Item::Event(StreamEvent::Reasoning { text, .. }) => {
            Some(EventKind::ReasoningChunk { text: text.clone() })
        }
        Item::Event(StreamEvent::End {
            content: rig_core::completion::message::AssistantContent::ToolCall(tc),
            ..
        }) => Some(EventKind::ReasoningChunk {
            text: format_tool_call(tc),
        }),
        _ => None,
    }
}

/// Drive the model stream to completion: forward live deltas, accumulate
/// assistant content, and handle cancellation, operator pause, idle
/// timeout, and mid-stream retry from within the event loop.
#[allow(clippy::too_many_arguments)]
pub(super) async fn consume_stream_events(
    state: &mut LoopState,
    mut response: UsageStream,
    cancel: &CancelToken,
    opts: &LoopOpts<'_>,
    prefix: &str,
    idle_timeout: f64,
    nested: bool,
    wants_events: bool,
    timeout_retry_backoff: &[f64],
    turn_retry_backoff: &[f64],
) -> Result<StreamTurnOutcome, ClientError> {
    let mut first_token: Option<Instant> = None;
    let mut last_token: Option<Instant> = None;

    let mut text = String::new();
    let mut reasoning = String::new();
    let mut reasoning_items: Vec<Reasoning> = Vec::new();
    let mut tool_calls = Vec::new();
    let origin: Option<Origin>;
    let finish_reason;

    let usage = loop {
        let item = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                state.hook_log(&format!("agent_loop: cancelled mid-stream (label={})", prefix));
                state.hook_log(&format!("{prefix}exit: cancelled mid-stream"));
                drop(response);
                return Err(ClientError::Cancelled);
            }
            interrupted = state.interactive.stream_interrupted() => {
                if !interrupted {
                    drop(response);
                    return Err(ClientError::Cancelled);
                }
                // Inbox input interrupts only model streaming, never a tool
                // batch. Preserve partial prose and sealed reasoning exactly
                // as for the legacy pause boundary.
                return Ok(StreamTurnOutcome::Interrupted {
                    text: response.partial().text(),
                    reasoning_items,
                });
            }
            timed = tokio::time::timeout(
                Duration::from_secs_f64(idle_timeout),
                futures::StreamExt::next(&mut response),
            ) => timed,
        };
        match item {
            Err(_) => {
                if first_token.is_some() {
                    state.discard_saved_answer();
                }
                if state.timeout_retries < timeout_retry_backoff.len() {
                    let wait = timeout_retry_backoff[state.timeout_retries];
                    state.timeout_retries += 1;
                    state.hook_log(&format!(
                        "agent_loop: idle timeout on turn {} (attempt {}), backing off {wait}s",
                        state.turn_num, state.timeout_retries
                    ));
                    state.hook_log(&format!("{prefix}retry: idle timeout, backing off {wait}s"));
                    drop(response);
                    if retry_backoff(cancel, wait).await {
                        state.hook_log(&format!(
                            "agent_loop: cancelled during timeout backoff (label={})",
                            prefix
                        ));
                        state.hook_log(&format!("{prefix}exit: cancelled during timeout backoff"));
                        return Err(ClientError::Cancelled);
                    }
                    return Ok(StreamTurnOutcome::RetryTimeout);
                }
                state.exhausted_timeout_retries = true;
                state.timed_out = true;
                return Ok(StreamTurnOutcome::Break);
            }
            Ok(None) => {
                let partial = response.partial();
                let diagnostics = stream_diagnostics(
                    state.turn_num,
                    &text,
                    &reasoning,
                    &tool_calls,
                    &partial,
                    state.confirms_saved_answer(&text, &tool_calls),
                    tool_calls.iter().any(|call| done_answer(call).is_some()),
                );
                diagnostics.report(
                    &partial.raw,
                    || state.hook_debug_enabled(),
                    |msg| state.hook_debug(msg),
                    |msg| state.hook_warn(msg),
                );
                finish_reason = partial.finish_reason();
                origin = Some(partial.origin);
                break partial.usage;
            }
            Ok(Some(Err(e))) => {
                if first_token.is_some() {
                    state.discard_saved_answer();
                }
                if state.turn_retries < turn_retry_backoff.len()
                    && crate::clients::cancel::is_retryable(&e, opts.classify_error)
                {
                    let wait = turn_retry_backoff[state.turn_retries];
                    state.turn_retries += 1;
                    state.hook_log(&format!(
                        "agent_loop: retryable mid-stream error on turn {} (attempt {}), backing off {wait}s: {e}", state.turn_num, state.turn_retries
                    ));
                    state.hook_log(&format!(
                        "{prefix}retry: transient error, backing off {wait}s"
                    ));
                    drop(response);
                    if retry_backoff(cancel, wait).await {
                        state.hook_log(&format!(
                            "agent_loop: cancelled during retry backoff (label={})",
                            prefix
                        ));
                        state.hook_log(&format!("{prefix}exit: cancelled during retry backoff"));
                        return Err(ClientError::Cancelled);
                    }
                    if !nested {
                        emit_cancellable(&state.route, cancel, EventKind::StreamReset).await?;
                    }
                    return Ok(StreamTurnOutcome::RetryModelError);
                }
                let retryable = crate::clients::cancel::is_retryable(&e, opts.classify_error);
                if retryable {
                    state.exhausted_turn_retries = true;
                }
                state.stream_error = Some(e);
                return Ok(StreamTurnOutcome::Break);
            }
            Ok(Some(Ok(chunk))) => {
                let now = Instant::now();
                if first_token.is_none() {
                    first_token = Some(now);
                }
                last_token = Some(now);
                if wants_events {
                    if let Some(event) = chunk_event(&chunk) {
                        emit_cancellable(&state.route, cancel, event).await?;
                    }
                }
                apply_chunk(
                    chunk,
                    &mut text,
                    &mut reasoning,
                    &mut reasoning_items,
                    &mut tool_calls,
                );
            }
        }
    };

    Ok(StreamTurnOutcome::Output(Box::new(StreamTurnOutput {
        text,
        reasoning,
        reasoning_items,
        tool_calls,
        turn_usage: Some(usage),
        finish_reason,
        first_token,
        last_token,
        origin,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rig_core::completion::message::{AssistantContent, ToolCall, ToolFunction};
    use rig_core::message::ToolName;
    use rig_core::streaming::{Part, PartKind};

    #[test]
    fn maps_live_text_reasoning_and_completed_tools() {
        let part = Part::new(0);
        let text = Item::Event(StreamEvent::Text {
            part,
            text: "hello".into(),
        });
        assert!(
            matches!(chunk_event(&text), Some(EventKind::StreamChunk { text }) if text == "hello")
        );
        let reasoning = Item::Event(StreamEvent::Reasoning {
            part,
            text: "thinking".into(),
        });
        assert!(
            matches!(chunk_event(&reasoning), Some(EventKind::ReasoningChunk { text }) if text == "thinking")
        );
        let tool = ToolCall::from_wire(
            "call",
            ToolFunction::new(
                ToolName::new("Read").unwrap(),
                serde_json::json!({"file_path": "src/lib.rs"}),
            ),
        );
        let expected = format_tool_call(&tool);
        let end = Item::Event(StreamEvent::End {
            part,
            content: AssistantContent::ToolCall(tool),
        });
        assert!(
            matches!(chunk_event(&end), Some(EventKind::ReasoningChunk { text }) if text == expected)
        );
    }

    #[test]
    fn ignores_non_live_chunks_without_duplicate_finalized_prose() {
        let part = Part::new(0);
        for chunk in [
            Item::Event(StreamEvent::Start {
                part,
                kind: PartKind::Text,
                name: None,
            }),
            Item::Event(StreamEvent::Arguments {
                part,
                json: "{}".into(),
            }),
            Item::Event(StreamEvent::End {
                part,
                content: AssistantContent::text("hello"),
            }),
            Item::Unknown(serde_json::json!({"ignored": true}).into()),
        ] {
            assert!(chunk_event(&chunk).is_none());
        }
    }
}
