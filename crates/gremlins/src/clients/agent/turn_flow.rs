// ── Turn-flow subsystem ───────────────────────────────────────────────────────
//
// handle_done_decision   — inspect tool calls for a Done signal
// handle_empty_turn      — act on a turn with no tool calls
// commit_turn_to_history — append assistant turn to conversation
// emit_turn_artifacts    — emit TurnComplete and metrics
//
// Free functions that accept &mut LoopState to keep the turn-resolution
// pipeline self-contained while still accessing LoopState fields through
// pub(super) visibility.

use std::time::Instant;

use futures::future::BoxFuture;

use rig_core::completion::message::{Origin, Reasoning, ToolCall};
use rig_core::completion::Usage;

use super::done_assess::{assess, missing_outputs, Assessment, DoneAssessment};
use super::done_helpers::{done_answer, done_user_message};
use super::event_emit::emit_cancellable;
use crate::clients::cancel::CancelToken;
use crate::clients::conversation::Conversation;
use crate::clients::error::ClientError;
use crate::clients::format::{format_tool_call, trunc};
use crate::clients::protocol::{CompletedRun, TurnStats, UsageStats};
use crate::clients::tools::{self, AgentLoopRuntime};
use crate::events::EventKind;

use super::agent_loop::{DoneDecision, EmptyTurnAction, LoopState};

pub(super) struct CompletedTurn {
    pub(super) finish_reason: Option<rig_core::completion::FinishReason>,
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

pub(super) type StopHook =
    for<'a> fn(&'a AgentLoopRuntime) -> BoxFuture<'a, Result<Option<String>, ClientError>>;

pub(super) fn run_stop_hook(
    ctx: &AgentLoopRuntime,
) -> BoxFuture<'_, Result<Option<String>, ClientError>> {
    Box::pin(tools::run_stop_hooks(ctx))
}

#[derive(Clone, Copy)]
pub(super) struct RunResolution<'a> {
    pub(super) tool_ctx: &'a AgentLoopRuntime,
    pub(super) cancel: &'a CancelToken,
    pub(super) stop_hooks: Option<StopHook>,
    pub(super) done: Option<&'a DoneAssessment>,
    pub(super) assess_text: bool,
    pub(super) loop_start: Instant,
}

fn completed_run(
    text: Option<String>,
    summary: Option<String>,
    usage: UsageStats,
    conversation: Option<Box<dyn Conversation>>,
    evidence: String,
    finish_reason: Option<rig_core::completion::FinishReason>,
) -> CompletedRun {
    CompletedRun {
        text_result: text,
        finish_reason,
        summary,
        token_usage: Some(usage),
        conversation,
        evidence,
    }
}

fn assessment_transcript(
    state: &LoopState,
    turn: &CompletedTurn,
    answer: Option<&str>,
) -> Vec<crate::stage_spec::done_check::DoneMessage> {
    use crate::stage_spec::done_check::{DoneMessage, DoneRole, DoneToolCall, DoneToolResult};
    use rig_core::completion::message::{AssistantContent, ToolResultContent, UserContent};
    use rig_core::completion::Message;

    let mut messages = state.transcript.clone();
    messages.extend(state.conv.messages_from(state.transcript_start));
    messages.push(crate::clients::format::assistant_tool_message(
        answer.unwrap_or(&turn.text),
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

async fn stop_reminder(
    state: &mut LoopState,
    context: &RunResolution<'_>,
) -> Result<Option<String>, ClientError> {
    let Some(op) = context.stop_hooks else {
        return Ok(None);
    };
    let reason = tokio::select! {
        biased;
        _ = context.cancel.cancelled() => return Err(ClientError::Cancelled),
        reason = op(context.tool_ctx) => reason?,
    };
    let Some(reason) = reason else {
        return Ok(None);
    };
    if state.reminder_budget == 0 {
        state.hook_warn(&format!(
            "Stop hook blocked completion; reminder budget is exhausted; turn was accepted: {reason}"
        ));
        return Ok(None);
    }
    state.reminder_budget -= 1;
    Ok(Some(reason))
}

const BACKGROUND_HELD: &str = "Done was not accepted: background tasks are still running. Their reports follow; continue the work, then call Done again.";

async fn hold_background_finish(
    state: &mut LoopState,
    turn: &CompletedTurn,
    context: &RunResolution<'_>,
    done: Option<&ToolCall>,
) -> Result<bool, ClientError> {
    let Some(jobs) = context
        .tool_ctx
        .task_jobs
        .as_ref()
        .and_then(|jobs| jobs.owned())
    else {
        return Ok(false);
    };
    if !jobs.has_outstanding() {
        return Ok(false);
    }
    state.discard_saved_answer();
    state.conv.record_prose(None);
    if let Some(done) = done {
        let mut call = done.clone();
        call.function.arguments.remove("answer");
        state.conv.done_rejected(
            &turn.text,
            &turn.reasoning_items,
            std::slice::from_ref(&call),
            vec![],
            done_user_message(
                "",
                call.id.clone(),
                call.function.name.clone(),
                BACKGROUND_HELD,
            ),
        );
    } else {
        state.conv.record_turn(
            &turn.text,
            &turn.reasoning_items,
            &[],
            turn.turn_usage
                .as_ref()
                .and_then(|usage| usage.input_tokens),
            None,
        );
        state.conv.append_notice(BACKGROUND_HELD);
    }
    if state.remaining_turns == 0 {
        return Ok(true);
    }
    tokio::select! {
        biased;
        _ = context.cancel.cancelled() => return Err(ClientError::Cancelled),
        _ = state.interactive.input_requested() => {},
        _ = jobs.wait_for_report() => {},
    }
    Ok(true)
}

async fn accept_finish(
    state: &mut LoopState,
    turn: &CompletedTurn,
    context: &RunResolution<'_>,
    done_tc: Option<&ToolCall>,
    done_summary: &str,
    done_answer: Option<&str>,
    saved_answer: Option<&str>,
) -> Result<DoneDecision, ClientError> {
    if hold_background_finish(state, turn, context, done_tc).await? {
        return Ok(DoneDecision::RetryNeeded);
    }
    let RunResolution {
        tool_ctx,
        cancel,
        stop_hooks: _,
        done,
        assess_text: _,
        loop_start,
    } = *context;
    let CompletedTurn {
        text,
        reasoning_items,
        ..
    } = turn;
    let explicit_answer = done_answer.or(saved_answer);
    let answer = explicit_answer.unwrap_or(text);
    let reminder = if let Some(done) = done {
        match assess(
            done,
            tool_ctx.command_context.cwd.as_deref(),
            done_summary,
            || assessment_transcript(state, turn, Some(answer)),
            cancel,
        )
        .await?
        {
            Assessment::Accept => None,
            Assessment::Retry(reminder) if state.reminder_budget > 0 => {
                state.reminder_budget -= 1;
                Some(reminder)
            }
            Assessment::Retry(diagnostic) => {
                state.hook_warn(&format!(
                    "Done check was not satisfied; reminder budget is exhausted; Done was accepted: {}",
                    trunc(&diagnostic, 1000),
                ));
                None
            }
        }
    } else {
        None
    };
    let reminder = match reminder {
        Some(reminder) => Some(reminder),
        None => stop_reminder(state, context).await?,
    };

    if let Some(reminder) = reminder {
        if let Some(done_tc) = done_tc {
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
        } else {
            state.conv.record_turn(
                text,
                reasoning_items,
                &[],
                turn.turn_usage
                    .as_ref()
                    .and_then(|usage| usage.input_tokens),
                None,
            );
            state.conv.set_next_prompt(&reminder);
        }
        return Ok(DoneDecision::RetryNeeded);
    }

    let result_text = if answer.trim().is_empty() && !done_summary.is_empty() {
        done_summary
    } else {
        answer
    };
    let usage = state.usage.local();
    state.finish("", loop_start);
    if let Some(route) = state.done_route() {
        log::debug!("agent_loop: broadcasting Done (turn={})", state.turn_num);
        emit_cancellable(
            route,
            cancel,
            EventKind::Done {
                text: result_text.to_owned(),
                summary: done_summary.to_owned(),
            },
        )
        .await?;
    }
    let artifact = state
        .conv
        .finalize(state.turn_num, text, reasoning_items, done_tc);
    Ok(DoneDecision::Accepted(Box::new(completed_run(
        Some(if explicit_answer.is_some() {
            result_text.to_owned()
        } else {
            artifact.final_text
        }),
        Some(done_summary.to_owned()),
        usage,
        Some(state.conv.clone_box()),
        state.evidence.clone(),
        turn.finish_reason.clone(),
    ))))
}

/// Inspect the assistant's tool calls for a Done signal and act on it.
pub(super) async fn handle_done_decision(
    state: &mut LoopState,
    turn: &CompletedTurn,
    context: &RunResolution<'_>,
) -> Result<DoneDecision, ClientError> {
    let CompletedTurn {
        text,
        reasoning_items,
        tool_calls,
        ..
    } = turn;
    let done_call = tool_calls
        .iter()
        .find(|tc| tools::is_completion(tc.function.name.as_str()));

    let saved_answer = state.take_confirmable_answer(text, tool_calls);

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
            if !state.events_enabled() {
                let call = crate::clients::format::format_tool_call_parts(
                    done_tc.function.name.as_str(),
                    &done_tc.function.arguments_value(),
                );
                state.hook_log(&format!("tool: {call}"));
            }
            return accept_finish(
                state,
                turn,
                context,
                Some(done_tc),
                &done_summary,
                done_answer(done_tc),
                saved_answer.as_deref(),
            )
            .await;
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
        stop_hooks: _,
        done,
        assess_text,
        loop_start,
    } = *context;
    let cwd = tool_ctx.command_context.cwd.as_deref();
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

    if text.trim().is_empty() && !reasoning.is_empty() && !state.single_turn {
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

    if text.trim().is_empty()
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

    if !text.trim().is_empty() && assess_text {
        return match accept_finish(state, turn, context, None, "", None, None).await? {
            DoneDecision::Accepted(run) => Ok(EmptyTurnAction::ReturnRun(run)),
            DoneDecision::RetryNeeded => Ok(EmptyTurnAction::ContinueLoop),
            DoneDecision::NotDone => unreachable!("a proposed finish is accepted or retried"),
        };
    }

    if state.reminder_budget > 0 && !text.is_empty() {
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
                        || assessment_transcript(state, turn, None),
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

    if !text.trim().is_empty() && state.completion_nudge_budget > 0 {
        state.completion_nudge_budget -= 1;
        state.hook_log(&format!(
            "text without tool call — nudging agent (remaining_budget={})",
            state.completion_nudge_budget,
        ));
        state.save_nudged_answer(text);
        let nudge_msg = "Your previous answer is saved. Do not repeat it. If it completes the assignment, call Done now as your only tool, with just a short internal summary. Any text you write now replaces the saved answer. Otherwise, call the next tool needed to continue the work, and write a new final answer when you finish.";
        state
            .conv
            .record_turn(text, reasoning_items, &[], input_tokens, None);
        state.conv.set_next_prompt(nudge_msg);
        return Ok(EmptyTurnAction::ContinueLoop);
    }

    if hold_background_finish(state, turn, context, None).await? {
        return Ok(EmptyTurnAction::ContinueLoop);
    }
    if let Some(reminder) = stop_reminder(state, context).await? {
        state
            .conv
            .record_turn(text, reasoning_items, &[], input_tokens, None);
        state.conv.set_next_prompt(&reminder);
        return Ok(EmptyTurnAction::ContinueLoop);
    }

    log::warn!(
        "empty-turn exhausted: turn={} text_empty={} reasoning_empty={} budget={}",
        state.turn_num,
        text.is_empty(),
        reasoning.is_empty(),
        state.completion_nudge_budget,
    );
    let usage = state.usage.local();
    state.finish(" (exhausted)", loop_start);
    let artifact = state
        .conv
        .finalize(state.turn_num, text, reasoning_items, None);
    Ok(EmptyTurnAction::ReturnRun(Box::new(completed_run(
        Some(artifact.final_text),
        None,
        usage,
        Some(state.conv.clone_box()),
        state.evidence.clone(),
        turn.finish_reason.clone(),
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

/// Emit TurnComplete and turn metrics for a completed turn.
pub(super) async fn emit_turn_artifacts(
    state: &mut LoopState,
    turn: &CompletedTurn,
    cancel: &CancelToken,
) -> Result<(), ClientError> {
    let CompletedTurn {
        text,
        tool_calls,
        turn_stats,
        ..
    } = turn;
    if state.events_enabled() {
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
                totals: Some(state.usage.conversational()),
                invocation_totals: Some(state.usage.local()),
            },
        )
        .await?;
    }

    state.conv.record_prose(Some(text));

    state.emit_turn_metrics(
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
