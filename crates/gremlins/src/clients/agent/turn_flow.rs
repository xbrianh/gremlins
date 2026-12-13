// ── Turn-flow subsystem ───────────────────────────────────────────────────────
//
// handle_done_decision   — inspect tool calls for a Done signal
// handle_empty_turn      — act on a turn with no tool calls
// commit_turn_to_history — append assistant turn to conversation
// fold_turn_usage        — fold turn usage into running totals
// emit_turn_artifacts    — emit TurnComplete and metrics
//
// Free functions that accept &mut LoopState to keep the turn-resolution
// pipeline self-contained while still accessing LoopState fields through
// pub(super) visibility.

use std::time::Instant;

use rig_core::completion::message::{Origin, Reasoning, ToolCall};
use rig_core::completion::Usage;

use super::done_assess::{assess, missing_outputs, Assessment, DoneAssessment};
use super::done_helpers::done_user_message;
use super::event_emit::emit_cancellable;
use crate::clients::cancel::CancelToken;
use crate::clients::conversation::Conversation;
use crate::clients::error::ClientError;
use crate::clients::format::{format_tool_call, trunc};
use crate::clients::protocol::{add_opt, CompletedRun, TurnStats, UsageStats};
use crate::clients::tools::{self, AgentLoopRuntime};
use crate::events::EventKind;

use super::agent_loop::{cancelled_error, DoneDecision, EmptyTurnAction, LoopState};

pub(super) struct CompletedTurn {
    pub(super) text: String,
    pub(super) reasoning: String,
    pub(super) reasoning_items: Vec<Reasoning>,
    pub(super) tool_calls: Vec<ToolCall>,
    pub(super) turn_stats: Option<TurnStats>,
    pub(super) first_token: Option<Instant>,
    pub(super) last_token: Option<Instant>,
    pub(super) turn_start: Instant,
    pub(super) turn_usage: Option<Usage>,
}

#[derive(Clone, Copy)]
pub(super) struct RunResolution<'a> {
    pub(super) tool_ctx: &'a AgentLoopRuntime,
    pub(super) cancel: &'a CancelToken,
    pub(super) nested: bool,
    pub(super) done: Option<&'a DoneAssessment>,
    pub(super) loop_start: Instant,
    pub(super) prefix: &'a str,
}

fn usage_stats(
    turns: usize,
    prompt: Option<u64>,
    completion: Option<u64>,
    cached: Option<u64>,
    cache_creation: Option<u64>,
    reasoning: Option<u64>,
) -> UsageStats {
    UsageStats {
        prompt_tokens: prompt,
        completion_tokens: completion,
        cached_input_tokens: cached,
        cache_creation_input_tokens: cache_creation,
        reasoning_tokens: reasoning,
        turns,
    }
}

pub(super) fn event_usage(baseline: Option<&UsageStats>, usage: &UsageStats) -> UsageStats {
    let Some(baseline) = baseline else {
        return usage.clone();
    };
    UsageStats {
        turns: baseline.turns + usage.turns,
        prompt_tokens: add_opt(baseline.prompt_tokens, usage.prompt_tokens),
        completion_tokens: add_opt(baseline.completion_tokens, usage.completion_tokens),
        cached_input_tokens: add_opt(baseline.cached_input_tokens, usage.cached_input_tokens),
        cache_creation_input_tokens: add_opt(
            baseline.cache_creation_input_tokens,
            usage.cache_creation_input_tokens,
        ),
        reasoning_tokens: add_opt(baseline.reasoning_tokens, usage.reasoning_tokens),
    }
}

fn completed_run(
    text: Option<String>,
    summary: Option<String>,
    usage: UsageStats,
    conversation: Option<Box<dyn Conversation>>,
) -> CompletedRun {
    CompletedRun {
        exit_code: 0,
        text_result: text,
        summary,
        cost_usd: None,
        token_usage: Some(usage),
        conversation,
    }
}

fn assessment_transcript(
    state: &LoopState,
    turn: &CompletedTurn,
) -> Vec<crate::stage_spec::done_check::DoneMessage> {
    use crate::stage_spec::done_check::{DoneMessage, DoneRole, DoneToolCall, DoneToolResult};
    use rig_core::completion::message::{AssistantContent, ToolResultContent, UserContent};
    use rig_core::completion::Message;

    let mut messages = state.transcript.clone();
    messages.extend(state.conv.messages_from(state.transcript_start));
    messages.push(crate::clients::format::assistant_tool_message(
        &turn.text,
        &turn.reasoning_items,
        &turn.tool_calls,
        true,
        None,
    ));
    messages
        .into_iter()
        .filter_map(|message| {
            let mut result = DoneMessage {
                role: DoneRole::User,
                text: String::new(),
                reasoning: vec![],
                tool_calls: vec![],
                tool_results: vec![],
            };
            match message {
                Message::User { content } => {
                    for item in content {
                        match item {
                            UserContent::Text(text) => result.text.push_str(&text.text),
                            UserContent::ToolResult(tool) => {
                                let mut text = String::new();
                                for content in tool.content {
                                    if let ToolResultContent::Text(content) = content {
                                        text.push_str(&content.text);
                                    }
                                }
                                result.tool_results.push(DoneToolResult {
                                    id: tool.call.to_string(),
                                    text,
                                });
                            }
                            _ => {}
                        }
                    }
                }
                Message::Assistant(message) => {
                    result.role = DoneRole::Assistant;
                    for item in message.content {
                        match item {
                            AssistantContent::Text(text) => result.text.push_str(&text.text),
                            AssistantContent::Reasoning(reasoning) => {
                                result.reasoning.push(reasoning.text)
                            }
                            AssistantContent::ToolCall(call) => {
                                result.tool_calls.push(DoneToolCall {
                                    id: call.id.to_string(),
                                    name: call.function.name.to_string(),
                                    arguments: call.function.arguments_value(),
                                })
                            }
                            _ => {}
                        }
                    }
                }
                Message::System { .. } => return None,
            }
            Some(result)
        })
        .collect()
}

/// Inspect the assistant's tool calls for a Done signal and act on it.
pub(super) async fn handle_done_decision(
    state: &mut LoopState,
    turn: &CompletedTurn,
    context: &RunResolution<'_>,
) -> Result<DoneDecision, ClientError> {
    let RunResolution {
        tool_ctx,
        cancel,
        nested,
        done,
        loop_start,
        prefix,
    } = *context;
    let CompletedTurn {
        text,
        reasoning_items,
        tool_calls,
        ..
    } = turn;
    let done_call = tool_calls
        .iter()
        .find(|tc| tools::is_completion(tc.function.name.as_str()));

    match done_call {
        Some(_) if tool_calls.len() != 1 => {
            let mut results = Vec::with_capacity(tool_calls.len());
            for tc in tool_calls {
                let body = if tools::is_completion(tc.function.name.as_str()) {
                    "Error: Done must be called alone — do not combine Done with \
                     other tool calls in the same message. Re-issue your tool \
                     calls without Done, then call Done by itself when finished."
                } else {
                    "Skipped: this call was rejected because Done was combined \
                     with other tool calls in the same message. Re-issue without \
                     Done."
                };
                results.push(rig_core::completion::Message::tool_result(
                    tc.id.clone(),
                    tc.function.name.clone(),
                    body,
                ));
            }
            state.conv.done_rejected(
                text,
                reasoning_items,
                tool_calls,
                results,
                rig_core::completion::Message::user(
                    "Done was rejected because it was combined with other tool calls. \
                     Try again — either use tools without Done, or call Done exactly once by itself.",
                ),
            );
            return Ok(DoneDecision::RetryNeeded);
        }
        Some(done_tc) => {
            let done_summary = done_tc
                .function
                .arguments
                .get("summary")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            state.hook_log(&format!("{prefix}tool: Done {}", trunc(&done_summary, 200)));
            if let (false, Some(done)) = (nested, done) {
                let transcript = assessment_transcript(state, turn);
                match assess(done, tool_ctx.cwd.as_deref(), &done_summary, &transcript, cancel).await? {
                    Assessment::Accept => {}
                    Assessment::Retry(reminder) if state.reminder_budget > 0 => {
                        state.reminder_budget -= 1;
                        let rejected_ledger = format!(
                            "[turn {}]: Done {} (rejected)\n\n{}",
                            state.turn_num, done_summary, reminder
                        );
                        state.conv.done_rejected(
                            text,
                            reasoning_items,
                            std::slice::from_ref(done_tc),
                            vec![],
                            done_user_message(
                                &rejected_ledger,
                                done_tc.id.clone(),
                                done_tc.function.name.clone(),
                                &reminder,
                            ),
                        );
                        return Ok(DoneDecision::RetryNeeded);
                    }
                    Assessment::Retry(diagnostic) => state.hook_warn(&format!(
                        "Done check was not satisfied; reminder budget is exhausted; Done was accepted: {}",
                        trunc(&diagnostic, 1000),
                    )),
                }
            }

            let result_text = if text.trim().is_empty() && !done_summary.is_empty() {
                done_summary.clone()
            } else {
                text.to_string()
            };
            let usage = usage_stats(
                state.turn_num,
                state.total_prompt_tokens,
                state.total_completion_tokens,
                state.total_cached_tokens,
                state.total_cache_creation_tokens,
                state.total_reasoning_tokens,
            );
            if !nested {
                state.emit_final(prefix, state.turns, "");
                state.emit_summary(
                    prefix,
                    state.turn_num,
                    loop_start,
                    state.total_prompt_tokens,
                    state.total_completion_tokens,
                    state.total_cached_tokens,
                    state.total_cache_creation_tokens,
                    state.total_reasoning_tokens,
                );
            }
            if !nested && !state.defer_done {
                log::debug!("agent_loop: broadcasting Done (turn={})", state.turn_num);
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        return Err(cancelled_error());
                    }
                    _ = state.route.emit_async(EventKind::Done {
                        text: result_text.clone(),
                        summary: done_summary.clone(),
                        usage: Some(event_usage(state.usage_baseline.as_ref(), &usage)),
                    }) => {}
                }
            }
            let artifact =
                state
                    .conv
                    .finalize(state.turn_num, text, reasoning_items, Some(done_tc));
            return Ok(DoneDecision::Accepted(Box::new(completed_run(
                Some(artifact.final_text),
                Some(done_summary),
                usage,
                Some(state.conv.clone_box()),
            ))));
        }
        None => {}
    }
    Ok(DoneDecision::NotDone)
}

/// Handle a turn that produced no tool calls: continue (interactive / or
/// nudged / reminded) or return the exhausted run.
pub(super) async fn handle_empty_turn(
    state: &mut LoopState,
    turn: &CompletedTurn,
    context: &RunResolution<'_>,
) -> Result<EmptyTurnAction, ClientError> {
    let RunResolution {
        tool_ctx,
        cancel,
        nested,
        done,
        loop_start,
        prefix,
    } = *context;
    let cwd = tool_ctx.cwd.as_deref();
    let input_tokens = turn.turn_usage.as_ref().and_then(|u| u.input_tokens);
    let CompletedTurn {
        text,
        reasoning,
        reasoning_items,
        ..
    } = turn;
    if state.interactive.inbox_paused() {
        state
            .conv
            .record_turn(text, reasoning_items, &[], input_tokens, None);
        return Ok(EmptyTurnAction::ContinueLoop);
    }

    if text.is_empty() && !reasoning.is_empty() && !state.single_turn {
        log::debug!("reasoning-only turn: turn={} — continuing", state.turn_num);
        state
            .conv
            .record_turn("", reasoning_items, &[], input_tokens, None);
        state.conv.set_next_prompt("Continue.");
        return Ok(EmptyTurnAction::ContinueLoop);
    }

    log::warn!(
        "empty turn: turn={} text_empty={} reasoning_empty={} budget={}",
        state.turn_num,
        text.is_empty(),
        reasoning.is_empty(),
        state.completion_nudge_budget,
    );

    if text.is_empty()
        && reasoning.is_empty()
        && !state.single_turn
        && state.completion_nudge_budget > 0
    {
        state.completion_nudge_budget -= 1;
        state.hook_log(&format!(
            "empty turn — retrying (remaining_budget={})",
            state.completion_nudge_budget,
        ));
        return Ok(EmptyTurnAction::ContinueLoop);
    }

    if !nested && state.reminder_budget > 0 && !text.is_empty() {
        let reminder = match done {
            Some(done) => {
                let signal = CancelToken::new();
                super::done_assess::cancellable(
                    cancel,
                    &signal,
                    || super::done_assess::grace_for(done, false),
                    missing_outputs(
                        done,
                        cwd,
                        "",
                        || assessment_transcript(state, turn),
                        &signal,
                    ),
                )
                .await?
            }
            None => None,
        };
        if let Some(reminder) = reminder {
            state.reminder_budget -= 1;
            state.hook_log(&format!(
                "reminder: missing artifact(s) — nudging agent (remaining_budget={})",
                state.reminder_budget,
            ));
            state
                .conv
                .record_turn(text, reasoning_items, &[], input_tokens, None);
            state.conv.set_next_prompt(&reminder);
            return Ok(EmptyTurnAction::ContinueLoop);
        }
    }

    if !text.is_empty() && state.completion_nudge_budget > 0 {
        state.completion_nudge_budget -= 1;
        state.hook_log(&format!(
            "empty turn — nudging agent (remaining_budget={})",
            state.completion_nudge_budget,
        ));
        let nudge_msg = "You wrote text but made no tool call. If the request is unfinished, \
             continue the work now. If it is finished, write the complete answer again as ordinary \
             assistant text in the same turn that calls Done. Text from earlier turns is not shown \
             to the user.";
        state
            .conv
            .record_turn(text, reasoning_items, &[], input_tokens, None);
        state.conv.set_next_prompt(nudge_msg);
        return Ok(EmptyTurnAction::ContinueLoop);
    }

    log::warn!(
        "empty-turn exhausted: turn={} text_empty={} reasoning_empty={} budget={}",
        state.turn_num,
        text.is_empty(),
        reasoning.is_empty(),
        state.completion_nudge_budget,
    );
    let usage = usage_stats(
        state.turn_num,
        state.total_prompt_tokens,
        state.total_completion_tokens,
        state.total_cached_tokens,
        state.total_cache_creation_tokens,
        state.total_reasoning_tokens,
    );
    if !nested {
        state.emit_final(prefix, state.turns, " (exhausted)");
        state.emit_summary(
            prefix,
            state.turn_num,
            loop_start,
            state.total_prompt_tokens,
            state.total_completion_tokens,
            state.total_cached_tokens,
            state.total_cache_creation_tokens,
            state.total_reasoning_tokens,
        );
    }
    let artifact = state
        .conv
        .finalize(state.turn_num, text, reasoning_items, None);
    Ok(EmptyTurnAction::ReturnRun(Box::new(completed_run(
        Some(artifact.final_text),
        None,
        usage,
        Some(state.conv.clone_box()),
    ))))
}

/// Append the current assistant turn to the conversation history.
pub(super) fn commit_turn_to_history(
    state: &mut LoopState,
    text: &str,
    reasoning_items: &[Reasoning],
    tool_calls: &[ToolCall],
    input_tokens: Option<u64>,
    origin: Option<Origin>,
) {
    state
        .conv
        .record_turn(text, reasoning_items, tool_calls, input_tokens, origin);
}

/// Fold this turn's provider usage into the running totals and return the
/// cumulative [`UsageStats`].
pub(super) fn fold_turn_usage(state: &mut LoopState, turn_usage: Option<&Usage>) -> UsageStats {
    if let Some(u) = turn_usage {
        state.total_prompt_tokens = add_opt(state.total_prompt_tokens, u.input_tokens);
        state.total_completion_tokens = add_opt(state.total_completion_tokens, u.output_tokens);
        state.total_cached_tokens = add_opt(state.total_cached_tokens, u.cached_input_tokens);
        state.total_cache_creation_tokens = add_opt(
            state.total_cache_creation_tokens,
            u.cache_creation_input_tokens,
        );
        state.total_reasoning_tokens = add_opt(state.total_reasoning_tokens, u.reasoning_tokens);
    }
    usage_stats(
        state.turn_num + 1,
        state.total_prompt_tokens,
        state.total_completion_tokens,
        state.total_cached_tokens,
        state.total_cache_creation_tokens,
        state.total_reasoning_tokens,
    )
}

/// Emit TurnComplete and turn metrics for a completed turn.
pub(super) async fn emit_turn_artifacts(
    state: &mut LoopState,
    turn: &CompletedTurn,
    cancel: &CancelToken,
    totals: &UsageStats,
    prefix: &str,
    wants_events: bool,
) -> Result<(), ClientError> {
    let CompletedTurn {
        text,
        tool_calls,
        turn_stats,
        ..
    } = turn;
    if wants_events {
        log::debug!(
            "agent_loop: broadcasting TurnComplete (turn={})",
            state.turn_num
        );
        emit_cancellable(
            &state.route,
            cancel,
            EventKind::TurnComplete {
                turn: state.turn_num,
                text: text.to_string(),
                tool_calls: tool_calls.iter().map(format_tool_call).collect(),
                stats: turn_stats.clone(),
                totals: Some(event_usage(state.usage_baseline.as_ref(), totals)),
            },
        )
        .await?;
    }

    state.conv.record_prose(text);

    state.emit_turn_metrics(
        prefix,
        state.turn_num,
        turn.first_token,
        turn.last_token,
        turn.turn_start,
        &turn.reasoning,
        text,
        tool_calls,
        turn.turn_usage.as_ref(),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{event_usage, usage_stats};

    #[test]
    fn event_baseline_preserves_missing_counters_and_reported_zero() {
        let local = usage_stats(1, None, Some(0), Some(3), None, None);
        let baseline = usage_stats(2, Some(9), None, Some(4), None, None);
        let combined = event_usage(Some(&baseline), &local);
        assert_eq!(combined.turns, 3);
        assert_eq!(combined.prompt_tokens, Some(9));
        assert_eq!(combined.completion_tokens, Some(0));
        assert_eq!(combined.cached_input_tokens, Some(7));
        assert_eq!(combined.cache_creation_input_tokens, None);
        assert_eq!(combined.reasoning_tokens, None);
        assert_eq!(
            serde_json::to_value(event_usage(None, &local)).unwrap(),
            serde_json::to_value(&local).unwrap(),
        );
        assert_eq!(local.turns, 1);
        assert_eq!(local.prompt_tokens, None);
    }
}
