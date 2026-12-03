use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::join_all;
use rig_core::completion::message::{CallId, Origin, Reasoning, ToolCall, ToolName};
use rig_core::completion::{CompletionRequest, Message, ToolDefinition, Usage};
use rig_core::driver::DynModel;
use rig_core::error::ProviderError;
use rig_core::operation::Completion;
use tokio::sync::Semaphore;

use crate::clients::interactive::InteractiveSession;

use super::done_assess::DoneAssessment;
use super::interactive::inbox_boundary;
use crate::clients::cancel::{default_classify, is_retryable, CancelToken};
use crate::clients::conversation::{Conversation, TurnScriptError};
use crate::clients::error::ClientError;
use crate::clients::format::{enrich_log_line, format_tool_call_parts, trunc};
#[cfg(test)]
use crate::clients::path_context::PathContext;
use crate::clients::protocol::{CompletedRun, TurnStats, UsageStats};
use crate::clients::tools::tool_specs::ToolMode;
use crate::clients::tools::{self, AgentLoopRuntime, ToolOutcome};
use crate::events::{emit_corr_event, emit_corr_event_async, CorrId, EventKind};

pub(crate) use super::run_context::{LoopOpts, RunContext};

// ── Architecture ────────────────────────────────────────────────────────────
// agent_loop.rs orchestrates a single agent turn-sequence:
//
//   LoopState::run_agent_loop_core           // main while-loop
//     ├─ LoopState::stream_turn              // one model completion turn
//     │   ├─ prepare_stream_request           // build messages
//     │   ├─ launch_model_stream              // error-handling + retry
//     │   └─ consume_stream_events            // stream output, interrupt, or retry
//     └─ LoopState::execute_tools            // batch tool execution
//         ├─ collect_tool_jobs                // validate + build ToolJob list
//         ├─ dispatch_tool_jobs               // concurrent execute with cancel
//         └─ emit_tool_results                // history + prompt roll-forward
//
// Supporting types: ToolJob, StreamTurnOutcome,
// LoopOpts, InteractiveSession, TurnFlow, etc.
// ────────────────────────────────────────────────────────────────────────────
pub(super) fn cancelled_error() -> ClientError {
    ClientError::Cancelled
}

/// Sleep for the turn-level backoff, aborting early when the cancel token is
/// set. Returns `true` if cancellation was observed (the caller must abandon
/// the retry and unwind), `false` if the full backoff elapsed.
pub(super) async fn retry_backoff(cancel: &CancelToken, wait: f64) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs_f64(wait)) => false,
        _ = cancel.cancelled() => true,
    }
}

/// A single tool invocation queued for concurrent execution within a turn.
pub(super) struct ToolJob {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) args: String,
    pub(super) call: String,
    pub(super) over_cap: Option<String>,
}

/// Mutable state threaded through one agent-loop run.
pub(super) struct LoopState {
    pub(super) system_prompt: Option<String>,
    pub(super) conv: Box<dyn Conversation>,
    pub(super) turns: usize,
    pub(super) turn_num: usize,
    pub(super) turn_retries: usize,
    pub(super) timeout_retries: usize,
    pub(super) timed_out: bool,
    pub(super) exhausted_turn_retries: bool,
    pub(super) exhausted_timeout_retries: bool,
    pub(super) stream_error: Option<ProviderError>,
    pub(super) defer_done: bool,
    pub(super) usage_baseline: Option<UsageStats>,
    pub(super) total_prompt_tokens: Option<u64>,
    pub(super) total_completion_tokens: Option<u64>,
    pub(super) total_cached_tokens: Option<u64>,
    pub(super) total_cache_creation_tokens: Option<u64>,
    pub(super) total_reasoning_tokens: Option<u64>,
    pending_inbox_step: bool,
    pub(super) interactive: InteractiveSession,
    pub(super) remaining_turns: usize,
    pub(super) reminder_budget: usize,
    pub(super) completion_nudge_budget: usize,
    pub(super) single_turn: bool,
    /// Run-scoped id for direct bus emission of log lines and stream events.
    pub(super) message_prefix: String,
    pub(super) corr_id: CorrId,
}

/// Result of streaming one turn's request: the accumulated assistant content
/// plus the timestamps needed for metric emission by the caller.
pub(super) struct StreamTurnOutput {
    pub(super) text: String,
    pub(super) reasoning: String,
    pub(super) reasoning_items: Vec<Reasoning>,
    pub(super) tool_calls: Vec<ToolCall>,
    pub(super) turn_usage: Option<Usage>,
    pub(super) first_token: Option<Instant>,
    pub(super) last_token: Option<Instant>,
    /// Origin of the response that produced this turn, threaded into history
    /// so same-model replay keeps provider-native items.
    pub(super) origin: Option<Origin>,
}

/// Control-flow signal returned by [`LoopState::stream_turn`].
pub(super) enum StreamTurnOutcome {
    /// A turn's stream completed — caller processes the accumulated output.
    Output(Box<StreamTurnOutput>),
    /// Operator paused the stream before completion. Tool calls were not dispatched.
    Interrupted {
        text: String,
        reasoning_items: Vec<Reasoning>,
    },
    /// Re-execute the request after a model error, preserving any active step.
    RetryModelError,
    /// Return to the ordinary turn boundary after an idle timeout.
    RetryTimeout,
    /// Caller should stop the loop (terminal stream error).
    Break,
}

/// Authorization to execute a turn after the execution-input boundary.
enum InteractiveBoundary {
    RunTurn,
}

/// Result of inspecting the assistant's tool calls for a Done signal.
pub(super) enum DoneDecision {
    /// No Done call present — proceed to execute the remaining tools.
    NotDone,
    /// Done was rejected (mixed or missing artifacts) — re-run the turn.
    RetryNeeded,
    /// Done was accepted — the run is complete.
    Accepted(Box<CompletedRun>),
}

/// Result of handling a turn that produced no tool calls.
pub(super) enum EmptyTurnAction {
    ContinueLoop,
    ReturnRun(Box<CompletedRun>),
}

impl LoopState {
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(super) fn new(
        system_prompt: Option<String>,
        prompt: &str,
        prepopulated_conversation: Box<dyn Conversation>,
        reminder_budget: usize,
        completion_nudge_budget: usize,
        single_turn: bool,
        interactive: InteractiveSession,
        max_turns: usize,
        preserve_reasoning_in_history: bool,
        message_prefix: &str,
        corr_id: CorrId,
    ) -> Self {
        let mut conv = prepopulated_conversation;
        // Always apply the stage prompt so chat continuations (built by
        // run.rs with an empty "" initial prompt) receive the stage
        // instructions in their first user message.
        conv.set_next_prompt(prompt);
        // Chat continuations are built with preserve_reasoning=false
        // hardcoded. Apply the run's actual setting here.
        conv.set_preserve_reasoning(preserve_reasoning_in_history);

        Self {
            system_prompt,
            conv,
            turns: 0,
            turn_num: 0,
            turn_retries: 0,
            timeout_retries: 0,
            timed_out: false,
            exhausted_turn_retries: false,
            exhausted_timeout_retries: false,
            stream_error: None,
            defer_done: false,
            usage_baseline: None,
            total_prompt_tokens: None,
            total_completion_tokens: None,
            total_cached_tokens: None,
            total_cache_creation_tokens: None,
            total_reasoning_tokens: None,
            pending_inbox_step: false,
            interactive,
            remaining_turns: max_turns,
            reminder_budget,
            completion_nudge_budget,
            single_turn,
            message_prefix: message_prefix.to_string(),
            corr_id,
        }
    }

    /// Emit a log line to both `log::info!` (handled by the `log` crate
    /// subscriber) and the event bus (when a message prefix is set).
    ///
    /// When `message_prefix` is empty (naked runs / tests with no subscriber),
    /// the `emit_event` call is skipped to avoid per-message allocation and
    /// lock overhead on the hot path.
    pub(super) fn hook_log(&self, msg: &str) {
        log::info!("{msg}");
        if !self.message_prefix.is_empty() {
            emit_corr_event(
                &self.corr_id,
                EventKind::LogLine {
                    id: self.message_prefix.clone(),
                    line: msg.to_string(),
                },
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn stream_turn(
        &mut self,
        model: &DynModel<Completion>,
        tool_defs: &[ToolDefinition],
        cancel: &CancelToken,
        opts: &LoopOpts<'_>,
        prefix: &str,
        idle_timeout: f64,
        nested: bool,
        wants_events: bool,
        parent_id: &str,
        parent_call: &str,
        kind: &str,
        chain: &str,
        turn_retry_backoff: &[f64],
        timeout_retry_backoff: &[f64],
    ) -> Result<StreamTurnOutcome, ClientError> {
        // Phase 1: assemble the request (messages, gen params).
        // Race against cancellation so an unresponsive compaction endpoint
        // cannot block shutdown.
        let builder = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(cancelled_error());
            }
            b = self.prepare_stream_request(model, tool_defs, opts, nested, chain) => b?,
        };

        // Emit unconditionally — the executor-side subscriber owns the
        // DEBUG-threshold check. Nested loops never dump (they share the
        // parent run's id and would otherwise duplicate the parent's dumps).
        if !nested {
            emit_corr_event(
                &self.corr_id,
                EventKind::PromptRequest {
                    id: self.message_prefix.clone(),
                    json: serde_json::to_string_pretty(&builder).unwrap_or_default(),
                },
            );
        }

        // Phase 2: launch the model stream, handling pre-stream errors and
        // retry inline (each path returns early).
        let usage = crate::clients::request_usage::RequestUsage::new(
            &self.corr_id,
            self.conv.request_provider().unwrap_or_default(),
            model.id().unwrap_or_default(),
            chain,
        );
        let response = match model.stream(builder) {
            Ok(s) => s,
            Err(e) => {
                drop(usage);
                // Retryable (429/5xx) error before streaming began — back off
                // and re-execute this same turn with history intact.
                if self.turn_retries < turn_retry_backoff.len()
                    && is_retryable(&e, opts.classify_error)
                {
                    let wait = turn_retry_backoff[self.turn_retries];
                    self.turn_retries += 1;
                    self.hook_log(&format!(
                        "agent_loop: retryable stream error on turn {} (attempt {}), backing off {wait}s: {e}", self.turn_num, self.turn_retries
                    ));
                    self.hook_log(&format!(
                        "{prefix}retry: transient error, backing off {wait}s"
                    ));
                    if retry_backoff(cancel, wait).await {
                        self.hook_log(&format!("{prefix}exit: cancelled during retry backoff"));
                        return Err(cancelled_error());
                    }
                    return Ok(StreamTurnOutcome::RetryModelError);
                }
                let retryable = is_retryable(&e, opts.classify_error);
                if retryable {
                    self.exhausted_turn_retries = true;
                }
                self.stream_error = Some(e);
                return Ok(StreamTurnOutcome::Break);
            }
        };

        let response = crate::clients::request_usage::UsageStream::new(response, usage);
        let final_usage = response.observation();
        let outcome = super::stream_consume::consume_stream_events(
            self,
            response,
            cancel,
            opts,
            prefix,
            idle_timeout,
            nested,
            wants_events,
            parent_id,
            parent_call,
            kind,
            chain,
            timeout_retry_backoff,
            turn_retry_backoff,
        )
        .await;
        if matches!(
            outcome,
            Ok(StreamTurnOutcome::RetryModelError | StreamTurnOutcome::RetryTimeout)
        ) {
            if let Some(usage) = final_usage.take() {
                self.fold_turn_usage(Some(&usage));
            }
        }
        outcome
    }

    /// Build the [`CompletionRequest`] for one model turn: assemble the request
    /// messages,
    /// and apply the caller's generation parameters.
    pub(super) async fn prepare_stream_request(
        &mut self,
        model: &DynModel<Completion>,
        tool_defs: &[ToolDefinition],
        opts: &LoopOpts<'_>,
        nested: bool,
        chain: &str,
    ) -> Result<CompletionRequest, ClientError> {
        let effective_system = self.system_prompt.clone().or_else(|| opts.preamble.clone());
        let mut context = crate::clients::compaction::ResolvedRequestContext {
            usage_attribution: Some(crate::clients::compaction::UsageAttribution {
                corr_id: self.corr_id.clone(),
                agent_id: chain.to_owned(),
            }),
            provider: self.conv.request_provider().unwrap_or_default().to_owned(),
            model: model.id().unwrap_or_default().to_string(),
            system: effective_system.clone(),
            tools: tool_defs.to_vec(),
            extra: opts.extra.clone(),
            temperature: opts.temperature,
            max_tokens: opts.max_tokens,
        };
        self.conv.set_request_context(context.clone());
        let script = self
            .conv
            .render_turn(nested, effective_system)
            .await
            .map_err(|e| match e {
                TurnScriptError::TooLarge { limit, actual } => {
                    ClientError::PromptTooLarge { limit, actual }
                }
            })?;

        context.system = script.system_prompt.or_else(|| opts.preamble.clone());
        self.conv.set_request_context(context.clone());
        let mut messages = script.messages;
        messages.push(script.next_user_prompt);
        Ok(context.request(messages))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn execute_tools(
        &mut self,
        tool_calls: &[ToolCall],
        tool_ctx: &AgentLoopRuntime,
        prefix: &str,
        cancel: &CancelToken,
        raw: &mut Option<std::fs::File>,
        captured: &mut Option<Vec<serde_json::Value>>,
        nested: bool,
    ) -> Result<(), ClientError> {
        // Phase 1: collect + validate tool calls into owned jobs.
        let jobs = self.collect_tool_jobs(tool_calls, prefix, nested, raw, captured);

        // Phase 2: finish the batch before incorporating queued input.
        let outcomes = self
            .dispatch_tool_jobs(&jobs, tool_ctx, prefix, cancel)
            .await?;

        // Phase 3: emit results, extend history, roll the prompt forward.
        self.emit_tool_results(
            jobs, outcomes, tool_ctx, prefix, nested, raw, captured, cancel,
        )
        .await?;

        Ok(())
    }

    /// Validate the turn's tool calls and build the owned [`ToolJob`] list.
    /// Emits per-call tool-start events (unless nested) and enforces the
    /// per-message Task cap by marking over-cap jobs for rejection.
    pub(super) fn collect_tool_jobs(
        &mut self,
        tool_calls: &[ToolCall],
        prefix: &str,
        nested: bool,
        raw: &mut Option<std::fs::File>,
        captured: &mut Option<Vec<serde_json::Value>>,
    ) -> Vec<ToolJob> {
        let mut jobs: Vec<ToolJob> = Vec::new();
        let mut task_count: usize = 0;
        for tc in tool_calls {
            let args_json =
                serde_json::to_string(&tc.function.arguments).unwrap_or_else(|_| "{}".into());
            let tool_msg = format!(
                "tool: {} {}",
                tc.function.name,
                trunc(
                    &enrich_log_line(&tc.function.name, &tc.function.arguments_value()),
                    200
                )
            );
            self.hook_log(&format!("{prefix}{tool_msg}"));
            let id_str = tc.id.to_string();
            let tool_evt = tool_use_event(
                &id_str,
                tc.function.name.as_str(),
                &tc.function.arguments_value(),
            );
            write_raw(raw, &tool_evt);
            if !nested {
                if let Some(evts) = captured.as_mut() {
                    evts.push(tool_evt);
                }
            }
            jobs.push(ToolJob {
                id: tc.id.to_string(),
                name: tc.function.name.to_string(),
                args: args_json,
                call: format_tool_call_parts(&tc.function.name, &tc.function.arguments_value()),
                over_cap: tools::max_per_message(tc.function.name.as_str()).and_then(|cap| {
                    task_count += 1;
                    (task_count > cap).then(|| {
                        format!(
                            "Error: at most {} {} calls per message",
                            cap, tc.function.name
                        )
                    })
                }),
            });
        }
        jobs
    }

    /// Execute a batch of tool jobs concurrently, capped by a semaphore so
    /// excess calls queue rather than being rejected (preserving result
    /// order). Cancellation and execution retirement interrupt the batch.
    /// Ordinary input waits for results: replaying a batch can repeat side effects.
    ///
    /// The fan-out cap is *not* re-checked here: it is a hard rejection
    /// applied in [`Self::collect_tool_jobs`] via each tool's
    /// `max_per_message()` policy, because a capped tool spawns a child loop.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn dispatch_tool_jobs(
        &mut self,
        jobs: &[ToolJob],
        tool_ctx: &AgentLoopRuntime,
        prefix: &str,
        cancel: &CancelToken,
    ) -> Result<Vec<ToolOutcome>, ClientError> {
        let ctx = tool_ctx.clone();
        let sem = Arc::new(Semaphore::new(tools::MAX_CONCURRENT_TOOLS));
        // Borrow self.conv as &dyn Conversation so concurrent async blocks
        // can seed child task loops without needing a mutable borrow.
        let conv: &dyn Conversation = &*self.conv;
        let exec_fut = join_all(jobs.iter().map(|j| {
            let ctx = &ctx;
            let sem = sem.clone();
            async move {
                if let Some(msg) = &j.over_cap {
                    ToolOutcome::text(msg.clone())
                } else {
                    let _permit = sem.acquire_owned().await;
                    tools::invoke_with_conversation(&j.id, &j.name, ctx, &j.args, conv).await
                }
            }
        }));

        let outcomes = tokio::select! {
            outcomes = exec_fut => {
                outcomes
            }
            _ = cancel.cancelled() => {
                // Esc / cancel_chat during a tool batch: drop the join_all
                // future (cancelling pending tool futures) and unwind the
                // turn immediately. This is what lets run_chat_turn::finish
                // re-insert the chat gremlin without waiting for every tool
                // to complete.
                self.hook_log(&format!("agent_loop: cancelled mid-tool (label={})", prefix));
                self.hook_log(&format!("{prefix}exit: cancelled mid-tool"));
                return Err(cancelled_error());
            }
            _ = self.interactive.wait_execution_end() => {
                self.hook_log(&format!("agent_loop: execution revoked mid-tool (label={})", prefix));
                self.hook_log(&format!("{prefix}exit: interactive execution revoked mid-tool"));
                return Err(cancelled_error());
            }
        };

        Ok(outcomes)
    }

    /// Emit tool results in request order, publish ToolResult events,
    /// extend history, and roll the prompt forward.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn emit_tool_results(
        &mut self,
        jobs: Vec<ToolJob>,
        outcomes: Vec<ToolOutcome>,
        tool_ctx: &AgentLoopRuntime,
        prefix: &str,
        nested: bool,
        raw: &mut Option<std::fs::File>,
        captured: &mut Option<Vec<serde_json::Value>>,
        cancel: &CancelToken,
    ) -> Result<(), ClientError> {
        // Jobs and results are 1:1 and in request order; `job_count` stands in
        // for `tool_calls.len()` when bumping the turn counter below.
        let job_count = jobs.len();
        let mut result_msgs = Vec::new();
        for (job, outcome) in jobs.into_iter().zip(outcomes) {
            let output = outcome.output;
            let exit_code = outcome.exit_code;
            let result_msg = format!("result: {}", trunc(&output, 200));
            self.hook_log(&format!("{prefix}{result_msg}"));
            let result_evt = tool_result_event(&job.id, &output, exit_code);
            write_raw(raw, &result_evt);
            if !nested {
                if let Some(evts) = captured.as_mut() {
                    evts.push(result_evt);
                }
            }
            // Emit tool result via direct bus call.
            // Per-tool preview budget (Read uses a larger preview).
            let display = trunc(&output, tools::display_truncation(&job.name));
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(cancelled_error());
                }
                _ = emit_corr_event_async(&self.corr_id, EventKind::ToolResult {
                    id: format!("{}{}", tool_ctx.id_prefix, job.id),
                    name: job.name.clone(),
                    call: job.call.clone(),
                    output: display,
                }) => {}
            }

            result_msgs.push(Message::tool_result(
                CallId::from_wire(job.id.clone()),
                ToolName::new(job.name.clone()).expect("tool name must not be empty"),
                output,
            ));
        }
        self.turns += job_count;
        // Every tool result lands in history so the results stay adjacent to
        // the assistant tool_calls message.
        self.conv.finish_turn(result_msgs);
        self.remaining_turns -= 1;
        Ok(())
    }

    /// A step granted mid-stream runs once before stopping here again.
    async fn await_interactive_turn(
        &mut self,
        cancel: &CancelToken,
        prefix: &str,
    ) -> Result<InteractiveBoundary, ClientError> {
        let boundary = self.await_interactive_gates(cancel, prefix).await?;
        if matches!(boundary, InteractiveBoundary::RunTurn) {
            self.pending_inbox_step = false;
        }
        Ok(boundary)
    }

    async fn await_interactive_gates(
        &mut self,
        cancel: &CancelToken,
        _prefix: &str,
    ) -> Result<InteractiveBoundary, ClientError> {
        // Preserve a step granted while incorporating interrupted input.
        if self.interactive.input_pending() || self.interactive.inbox_paused() {
            let step = std::mem::take(&mut self.pending_inbox_step);
            self.pending_inbox_step = inbox_boundary(
                cancel,
                &mut *self.conv,
                &mut self.interactive,
                &self.message_prefix,
                &self.corr_id,
                step,
            )
            .await?;
        }
        Ok(InteractiveBoundary::RunTurn)
    }

    /// Partial stream history has already been committed.
    /// Only now acknowledge the pause and accept the next operator command.
    async fn pause_interrupted_turn(
        &mut self,
        cancel: &CancelToken,
        _prefix: &str,
    ) -> Result<(), ClientError> {
        if self.interactive.input_pending() || self.interactive.inbox_paused() {
            self.pending_inbox_step = inbox_boundary(
                cancel,
                &mut *self.conv,
                &mut self.interactive,
                &self.message_prefix,
                &self.corr_id,
                std::mem::take(&mut self.pending_inbox_step),
            )
            .await?;
        }
        Ok(())
    }

    /// Fold this turn's provider usage into the running totals and return the
    /// cumulative [`UsageStats`]. Absent fields stay `None`; a reported zero
    /// is preserved as `Some(0)`.
    fn fold_turn_usage(&mut self, turn_usage: Option<&Usage>) -> UsageStats {
        super::turn_flow::fold_turn_usage(self, turn_usage)
    }

    /// Emit TurnComplete plus the raw/captured transcript entries and turn
    /// metrics for a completed turn.
    #[allow(clippy::too_many_arguments)]
    async fn emit_turn_artifacts(
        &mut self,
        tool_ctx: &AgentLoopRuntime,
        cancel: &CancelToken,
        nested: bool,
        text: &str,
        reasoning: &str,
        tool_calls: &[ToolCall],
        turn_stats: Option<TurnStats>,
        totals: &UsageStats,
        first_token: Option<Instant>,
        last_token: Option<Instant>,
        turn_start: Instant,
        turn_usage: Option<&Usage>,
        raw: &mut Option<std::fs::File>,
        captured: &mut Option<Vec<serde_json::Value>>,
        prefix: &str,
        wants_events: bool,
        parent_id: &str,
        parent_call: &str,
        kind: &str,
        chain: &str,
    ) -> Result<(), ClientError> {
        super::turn_flow::emit_turn_artifacts(
            self,
            tool_ctx,
            cancel,
            nested,
            text,
            reasoning,
            tool_calls,
            turn_stats,
            totals,
            first_token,
            last_token,
            turn_start,
            turn_usage,
            raw,
            captured,
            prefix,
            wants_events,
            parent_id,
            parent_call,
            kind,
            chain,
        )
        .await
    }

    /// Inspect the assistant's tool calls for a Done signal and act on it.
    #[allow(clippy::too_many_arguments)]
    async fn handle_done_decision(
        &mut self,
        tool_ctx: &AgentLoopRuntime,
        cancel: &CancelToken,
        nested: bool,
        text: &str,
        reasoning_items: &[Reasoning],
        tool_calls: &[ToolCall],
        done: Option<&DoneAssessment>,
        captured: &mut Option<Vec<serde_json::Value>>,
        loop_start: Instant,
        prefix: &str,
    ) -> Result<DoneDecision, ClientError> {
        super::turn_flow::handle_done_decision(
            self,
            tool_ctx,
            cancel,
            nested,
            text,
            reasoning_items,
            tool_calls,
            done,
            captured,
            loop_start,
            prefix,
        )
        .await
    }

    /// Handle a turn that produced no tool calls: continue (interactive / or
    /// nudged / reminded) or return the exhausted run.
    #[allow(clippy::too_many_arguments)]
    async fn handle_empty_turn(
        &mut self,
        nested: bool,
        text: &str,
        reasoning: &str,
        reasoning_items: &[Reasoning],
        done: Option<&DoneAssessment>,
        cwd: Option<&std::path::Path>,
        input_tokens: Option<u64>,
        loop_start: Instant,
        raw: &mut Option<std::fs::File>,
        captured: &mut Option<Vec<serde_json::Value>>,
        prefix: &str,
        cancel: &CancelToken,
    ) -> Result<EmptyTurnAction, ClientError> {
        super::turn_flow::handle_empty_turn(
            self,
            nested,
            text,
            reasoning,
            reasoning_items,
            done,
            cwd,
            input_tokens,
            loop_start,
            raw,
            captured,
            prefix,
            cancel,
        )
        .await
    }

    /// Append the current assistant turn to the conversation history.
    fn commit_turn_to_history(
        &mut self,
        text: &str,
        reasoning_items: &[Reasoning],
        tool_calls: &[ToolCall],
        input_tokens: Option<u64>,
        origin: Option<Origin>,
    ) {
        super::turn_flow::commit_turn_to_history(
            self,
            text,
            reasoning_items,
            tool_calls,
            input_tokens,
            origin,
        )
    }

    // ── summary / final helpers ───────────────────────────────

    /// Emit stage-end telemetry summary (always emitted, not gated by GREMLINS_TELEMETRY).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn emit_summary(
        &self,
        prefix: &str,
        turns: usize,
        loop_start: Instant,
        total_prompt: Option<u64>,
        total_completion: Option<u64>,
        total_cached: Option<u64>,
        total_cache_creation: Option<u64>,
        total_reasoning: Option<u64>,
    ) {
        let wall = loop_start.elapsed();
        let total_prompt_u = total_prompt.unwrap_or(0);
        let total_completion_u = total_completion.unwrap_or(0);
        let token_total = total_prompt_u + total_completion_u;

        let prompt_avg = if turns > 0 {
            total_prompt_u / turns as u64
        } else {
            0
        };
        let completion_avg = if turns > 0 {
            total_completion_u / turns as u64
        } else {
            0
        };
        let cached_avg = if total_prompt_u > 0 {
            format!(
                "{:.0}%",
                (total_cached.unwrap_or(0) as f64 / total_prompt_u as f64) * 100.0
            )
        } else {
            "-".into()
        };
        let reasoning_pct = if total_completion_u > 0 {
            format!(
                "{:.0}%",
                (total_reasoning.unwrap_or(0) as f64 / total_completion_u as f64) * 100.0
            )
        } else {
            "-".into()
        };

        let msg = format!(
            "summary: turns={} wall={:.1}s token_total={} prompt_avg={} completion_avg={} cached_avg={} cache_creation={} reasoning_pct={}",
            turns,
            wall.as_secs_f64(),
            token_total,
            prompt_avg,
            completion_avg,
            cached_avg,
            total_cache_creation.unwrap_or(0),
            reasoning_pct,
        );
        self.hook_log(&format!("{prefix}{msg}"));
    }

    pub(super) fn emit_final(&self, prefix: &str, turns: usize, suffix: &str) {
        let msg = format!("final: turns={turns} cost=not-reported{suffix}");
        self.hook_log(&format!("{prefix}{msg}"));
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn emit_turn_metrics(
        &self,
        prefix: &str,
        turn: usize,
        first_token: Option<Instant>,
        last_token: Option<Instant>,
        turn_start: Instant,
        reasoning: &str,
        text: &str,
        tool_calls: &[ToolCall],
        usage: Option<&Usage>,
    ) {
        if !crate::config::telemetry_enabled() {
            return;
        }

        let ttft = first_token
            .map(|ft| ft.duration_since(turn_start))
            .map(|d| format!("{:.1}s", d.as_secs_f64()))
            .unwrap_or_else(|| "-".into());

        let gen_time = match (first_token, last_token) {
            (Some(ft), Some(lt)) => {
                let d = lt.duration_since(ft);
                format!("{:.1}s", d.as_secs_f64())
            }
            _ => "-".into(),
        };

        let prompt = usage.and_then(|u| u.input_tokens).unwrap_or(0);
        let completion = usage.and_then(|u| u.output_tokens).unwrap_or(0);
        let cached = usage.and_then(|u| u.cached_input_tokens).unwrap_or(0);
        let reasoning_tok = usage.and_then(|u| u.reasoning_tokens).unwrap_or(0);

        let cache_pct = if prompt > 0 {
            format!("{:.0}%", (cached as f64 / (prompt as f64).max(1.0)) * 100.0)
        } else {
            "-".into()
        };

        let reasoning_bytes = reasoning.len();
        let text_bytes = text.len();
        let total_bytes = reasoning_bytes + text_bytes;
        let reasoning_byte_ratio = if total_bytes > 0 {
            format!(
                "{:.0}%",
                (reasoning_bytes as f64 / total_bytes as f64) * 100.0
            )
        } else {
            "-".into()
        };

        let msg = format!(
            "metrics: turn={} ttft={} gen={} tools={} prompt={} completion={} cached={}({}) reasoning_tok={} reasoning_byte_ratio={}",
            turn,
            ttft,
            gen_time,
            tool_calls.len(),
            prompt,
            completion,
            cached,
            cache_pct,
            reasoning_tok,
            reasoning_byte_ratio,
        );
        self.hook_log(&format!("{prefix}{msg}"));
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_agent_loop(
    model: DynModel<Completion>,
    prompt: &str,
    ctx: RunContext,
    cancel: Arc<CancelToken>,
    opts: LoopOpts<'_>,
    interactive: InteractiveSession,
) -> Result<CompletedRun, ClientError> {
    let cwd = ctx.params.cwd.clone();
    let extra_env = ctx.params.extra_env.clone();
    let raw_path = ctx.params.raw_path.clone();
    let capture_events = ctx.params.capture_events;
    let idle_timeout = ctx.idle_timeout;
    let model_name = ctx
        .params
        .model
        .clone()
        .filter(|m| !m.is_empty())
        .unwrap_or_else(|| "model".into());

    // Insert model name after the stage bracket so every agent-loop line
    // identifies which model produced it: [stage][model] …
    let prefix = format!("{}[{model_name}] ", ctx.prefix.trim_end());

    let cwd_display = cwd
        .as_ref()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| "?".into());
    let reasoning_effort = opts
        .extra
        .as_ref()
        .and_then(|v| v.get("reasoning"))
        .and_then(|r| r.get("effort"))
        .and_then(|e| e.as_str());
    let log_line = format!(
        "using client cwd={} reasoning_effort={}",
        cwd_display,
        trunc(reasoning_effort.unwrap_or("default"), 50)
    );
    log::info!("{prefix}{log_line}");

    if cwd.is_none() {
        log::info!("{prefix}warning: no cwd set for worktree enforcement");
    }

    let mut raw = raw_path
        .as_ref()
        .map(|p| {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(p)
        })
        .transpose()
        .map_err(|e| ClientError::Runtime {
            message: format!("failed to open raw_path: {e}"),
        })?;
    let mut captured: Option<Vec<serde_json::Value>> = if capture_events {
        Some(Vec::new())
    } else {
        None
    };

    let worktree = crate::core::paths::worktree_root(cwd.as_deref());
    let audit_log = raw_path.as_ref().map(|p| tools::audit_log_path(p));
    let max_turns = crate::config::max_agent_turns();
    // When the run requests allow-all, skip building the roots list entirely;
    // otherwise assemble [worktree, artifact_dir, extra_sandbox_roots…].
    let sandbox = if ctx.params.allow_all {
        tools::SandboxMode::AllowAll
    } else {
        let mut allowed_roots = vec![worktree];
        if let Some(ref artifact_dir) = ctx.params.artifact_dir {
            allowed_roots.push(crate::core::paths::canonicalize_or_ancestor(artifact_dir));
        }
        for root in &ctx.params.extra_sandbox_roots {
            allowed_roots.push(crate::core::paths::canonicalize_or_ancestor(root));
        }
        tools::SandboxMode::Roots(allowed_roots)
    };
    // Run-scoped id for direct bus emission. Empty for naked runs/tests.
    let message_prefix = ctx.params.gremlin_id.clone().unwrap_or_default();
    let mut tool_ctx = AgentLoopRuntime {
        cwd: cwd.clone(),
        extra_env,
        base_env: ctx.params.base_env.clone(),
        sandbox,
        audit_log,
        allowed_tools: opts.tool_filter.map(|s| s.to_vec()),
        task_fn: None,
        audit_lock: Some(Arc::new(std::sync::Mutex::new(()))),
        id_prefix: String::new(),
        message_prefix: message_prefix.clone(),
        corr_id: ctx.params.output_corr_id.clone().unwrap_or_else(|| {
            super::run_context::execution_corr_id(&message_prefix, &interactive)
        }),
        discovered_skills: ctx.params.discovered_skills.clone(),
        path_context: ctx.params.path_context.clone(),
        root_raw_stream_path: raw_path.clone(),
    };
    let tool_defs = tools::tool_definitions(
        opts.tool_filter,
        ctx.params.discovered_skills.is_some(),
        opts.tool_mode,
    );

    // Wire up the Task runner before entering the turn loop.
    let runner = super::task::make_task_runner(
        model.clone(),
        ctx.params.task_models.clone(),
        opts.tool_filter.map(|f| f.to_vec()),
        cancel.clone(),
        tool_ctx.clone(),
        ctx.prefix.clone(),
        model_name.clone(),
        idle_timeout,
        max_turns,
        ctx.completion_nudge_budget,
        opts.temperature,
        opts.max_tokens,
        opts.extra.clone(),
        opts.preserve_reasoning_in_history,
    );
    tool_ctx.task_fn = Some(runner);

    // Live output is routed by run id, independently of operator commands.
    let wants_events = !message_prefix.is_empty();
    let done = ctx
        .params
        .done
        .clone()
        .or_else(|| DoneAssessment::from_paths(&ctx.expected_artifact_paths));
    let result = run_agent_loop_core(
        ctx.params.defer_done,
        ctx.params.usage_baseline.clone(),
        &model,
        prompt,
        ctx.params.system_prompt.clone(),
        &tool_ctx,
        &tool_defs,
        &cancel,
        &opts,
        &prefix,
        max_turns,
        idle_timeout,
        &mut raw,
        &mut captured,
        false,
        done.as_ref(),
        ctx.reminder_budget,
        ctx.completion_nudge_budget,
        interactive,
        ctx.prepopulated_conversation.clone(),
        wants_events,
        "",
        "",
        "",
        "",
    )
    .await;
    result
}

/// Nested agent loop — same logic as the parent loop but without raw transcript
/// writes, captured-event pushes, or final/summary stream emissions.
/// Stream events (think, text, tool, result, turn metrics) are emitted.
/// Used by the Task tool.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_agent_loop_nested(
    model: DynModel<Completion>,
    prompt: &str,
    system_prompt: Option<String>,
    tool_ctx: &AgentLoopRuntime,
    cancel: &CancelToken,
    tool_filter: Option<&[String]>,
    prefix: &str,
    id_chain: &str,
    idle_timeout: f64,
    max_turns: usize,
    completion_nudge_budget: usize,
    temperature: Option<f64>,
    max_tokens: Option<u64>,
    extra: Option<serde_json::Value>,
    preserve_reasoning_in_history: bool,
    prepopulated_conversation: Box<dyn Conversation>,
    parent_id: &str,
    parent_call: &str,
    kind: &str,
) -> Result<CompletedRun, ClientError> {
    let opts = LoopOpts {
        extra,
        tool_filter,
        tool_mode: crate::clients::tools::tool_specs::ToolMode::Full,
        classify_error: None,
        temperature,
        max_tokens,
        preserve_reasoning_in_history,
        preamble: None,
        single_turn: false,
    };
    // Nested loops never expose LoadSkill even when the parent has skills.
    // `tool_definitions(…, false, …)` omits skills-gated tools from the
    // schema entirely; clearing `discovered_skills` is defense-in-depth at
    // the dispatch/handler layers so a sub-agent cannot emit SkillLoaded
    // attributed to the parent run.
    let tool_defs = tools::tool_definitions(tool_filter, false, ToolMode::Full);
    // Open a per-task raw stream file when the root stream path is available.
    // Derive the sibling filename from the root stream stem and the task id
    // chain, e.g. stream-implement.task.0001.jsonl.  Create exclusively; if
    // the name already exists, insert a numbered suffix (-0001, -0002, …)
    // between the chain and .jsonl and retry (bounded).  The suffix uses a
    // leading hyphen so it can never collide with a real id-chain segment
    // (all segments are dot-separated hex).
    let mut raw: Option<std::fs::File> = match &tool_ctx.root_raw_stream_path {
        Some(root) => {
            let stem = match root.file_stem() {
                Some(s) => s,
                None => {
                    return Err(ClientError::Runtime {
                        message: format!(
                            "task: root raw stream path has no file stem: {}",
                            root.display()
                        ),
                    });
                }
            };
            let parent_dir = root.parent().unwrap_or(std::path::Path::new("."));
            let base = format!("{}.task.{}.jsonl", stem.to_string_lossy(), id_chain);
            let candidate = parent_dir.join(&base);

            // Try `create_new` in a bounded retry loop.  This avoids the
            // TOCTOU gap between a separate exists check and the open.
            const MAX_SUFFIX: u64 = 1000;
            let mut current = candidate;
            let mut suffix: u64 = 0;
            let file = loop {
                match std::fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&current)
                {
                    Ok(f) => break f,
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                        suffix += 1;
                        if suffix > MAX_SUFFIX {
                            return Err(ClientError::Runtime {
                                message: format!(
                                    "task: exhausted {MAX_SUFFIX} suffix retries for \
                                     raw stream file (base {})",
                                    current.display()
                                ),
                            });
                        }
                        current = parent_dir.join(format!(
                            "{}.task.{}-{:04}.jsonl",
                            stem.to_string_lossy(),
                            id_chain,
                            suffix
                        ));
                    }
                    Err(e) => {
                        return Err(ClientError::Runtime {
                            message: format!(
                                "task: failed to create raw stream file {}: {e}",
                                current.display()
                            ),
                        });
                    }
                }
            };
            Some(file)
        }
        None => None,
    };
    let mut captured: Option<Vec<serde_json::Value>> = None;
    let mut nested_tool_ctx = tool_ctx.clone();
    nested_tool_ctx.discovered_skills = None;
    // Nested loops keep the parent's stream (so their `ToolResult` events reach
    // the parent TUI) via the same `message_prefix`.
    // Prefix this task's tool call IDs with its chain so two tasks that reuse a
    // raw provider ID (e.g. `call_0`) don't collide on the parent TUI's per-ID
    // live slots. Model history keeps the original IDs.
    nested_tool_ctx.id_prefix = if id_chain.is_empty() {
        String::new()
    } else {
        format!("{id_chain}.")
    };
    let wants_events = !nested_tool_ctx.message_prefix.is_empty();
    log::info!("{prefix}task: begin (max_turns={max_turns})");
    if !nested_tool_ctx.message_prefix.is_empty() {
        emit_corr_event(
            &nested_tool_ctx.corr_id,
            EventKind::LogLine {
                id: nested_tool_ctx.message_prefix.clone(),
                line: format!("{prefix}task: begin (max_turns={max_turns})"),
            },
        );
    }
    let result = run_agent_loop_core(
        false,
        None,
        &model,
        prompt,
        system_prompt,
        &nested_tool_ctx,
        &tool_defs,
        cancel,
        &opts,
        prefix,
        max_turns,
        idle_timeout,
        &mut raw,
        &mut captured,
        true,
        None,
        0,
        completion_nudge_budget,
        InteractiveSession::unattached(),
        prepopulated_conversation,
        wants_events,
        parent_id,
        parent_call,
        kind,
        id_chain,
    )
    .await;
    log::info!("{prefix}task: end");
    if !nested_tool_ctx.message_prefix.is_empty() {
        emit_corr_event(
            &nested_tool_ctx.corr_id,
            EventKind::LogLine {
                id: nested_tool_ctx.message_prefix.clone(),
                line: format!("{prefix}task: end"),
            },
        );
    }
    result
}

// ── helpers for completion-decision bookkeeping ───────────────────────────

fn turn_stats(turn: usize, usage: Option<&Usage>) -> Option<TurnStats> {
    let u = usage?;
    // `response.partial().usage` is a bare `Usage` struct, so the stream-end
    // handler wraps it in `Some` even when the provider reported no token
    // fields at all. In that case consumers must see `None` (unavailable
    // usage), not a measured zero-filled record. Explicitly reported zeros
    // are preserved because only the all-absent case is filtered out.
    if u.input_tokens.is_none()
        && u.output_tokens.is_none()
        && u.cached_input_tokens.is_none()
        && u.cache_creation_input_tokens.is_none()
        && u.reasoning_tokens.is_none()
    {
        return None;
    }
    Some(TurnStats {
        turn,
        prompt_tokens: u.input_tokens,
        completion_tokens: u.output_tokens,
        cached_input_tokens: u.cached_input_tokens,
        cache_creation_input_tokens: u.cache_creation_input_tokens,
        reasoning_tokens: u.reasoning_tokens,
    })
}

// ── agent loop ────────────────────────────────────────────────────────────

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub(crate) async fn run_agent_loop_core(
    defer_done: bool,
    usage_baseline: Option<UsageStats>,
    model: &DynModel<Completion>,
    prompt: &str,
    system_prompt: Option<String>,
    tool_ctx: &AgentLoopRuntime,
    tool_defs: &[ToolDefinition],
    cancel: &CancelToken,
    opts: &LoopOpts<'_>,
    prefix: &str,
    max_turns: usize,
    idle_timeout: f64,
    raw: &mut Option<std::fs::File>,
    captured: &mut Option<Vec<serde_json::Value>>,
    nested: bool,
    done: Option<&DoneAssessment>,
    reminder_budget: usize,
    completion_nudge_budget: usize,
    interactive: InteractiveSession,
    prepopulated_conversation: Box<dyn Conversation>,
    wants_events: bool,
    parent_id: &str,
    parent_call: &str,
    kind: &str,
    chain: &str,
) -> Result<CompletedRun, ClientError> {
    let mut state = LoopState::new(
        system_prompt,
        prompt,
        prepopulated_conversation,
        reminder_budget,
        completion_nudge_budget,
        opts.single_turn,
        interactive,
        max_turns,
        opts.preserve_reasoning_in_history,
        &tool_ctx.message_prefix,
        tool_ctx.corr_id.clone(),
    );
    state.defer_done = defer_done;
    state.usage_baseline = usage_baseline;
    let loop_start = Instant::now();
    let turn_retry_backoff = crate::config::turn_retry_backoff();
    let timeout_retry_backoff = crate::config::timeout_retry_backoff();
    while state.remaining_turns > 0 {
        if cancel.is_cancelled() {
            log::info!("agent_loop: cancelled before turn (label={})", prefix);
            state.hook_log(&format!("{prefix}exit: cancelled before turn"));
            return Err(cancelled_error());
        }

        match state.await_interactive_turn(cancel, prefix).await? {
            InteractiveBoundary::RunTurn => {}
        }

        // Snapshot before request construction so TTFT includes connection /
        // queue latency, not just server-side time-to-first-token.
        let turn_start = Instant::now();

        let outcome = state
            .stream_turn(
                model,
                tool_defs,
                cancel,
                opts,
                prefix,
                idle_timeout,
                nested,
                wants_events,
                parent_id,
                parent_call,
                kind,
                chain,
                &turn_retry_backoff,
                &timeout_retry_backoff,
            )
            .await?;
        let out = match outcome {
            StreamTurnOutcome::Interrupted {
                text,
                reasoning_items,
            } => {
                state.hook_log(&format!("agent_loop: paused mid-stream (label={prefix})"));
                state.hook_log(&format!(
                    "{prefix}pause: entering interactive mode (mid-stream)"
                ));
                state
                    .conv
                    .record_interrupted_response(text, &reasoning_items);
                state.pause_interrupted_turn(cancel, prefix).await?;
                continue;
            }
            StreamTurnOutcome::RetryModelError => continue,
            StreamTurnOutcome::RetryTimeout => continue,
            StreamTurnOutcome::Break => break,
            StreamTurnOutcome::Output(out) => *out,
        };
        let StreamTurnOutput {
            text,
            reasoning,
            reasoning_items,
            tool_calls,
            turn_usage,
            first_token,
            last_token,
            origin,
        } = out;

        log::debug!(
            "turn complete: turn={} text_len={} reasoning_len={} tool_calls={}",
            state.turn_num,
            text.len(),
            reasoning.len(),
            tool_calls.len(),
        );

        let turn_stats = turn_stats(state.turn_num, turn_usage.as_ref());
        let totals = state.fold_turn_usage(turn_usage.as_ref());

        // ── Emit cumulative token usage ─────
        // Nested loops fold into the parent's totals; only the outer loop
        // reports so usage is never double-counted.
        if !nested {
            let (last_prompt, last_cached) = turn_stats
                .as_ref()
                .map(|ts| (ts.prompt_tokens, ts.cached_input_tokens))
                .unwrap_or((None, None));
            emit_corr_event(
                &state.corr_id,
                EventKind::TokenUsage {
                    id: state.message_prefix.clone(),
                    usage: super::turn_flow::event_usage(state.usage_baseline.as_ref(), &totals),
                    cost_usd: None,
                    last_prompt_tokens: last_prompt,
                    last_cached_input_tokens: last_cached,
                },
            );
        }

        emit_turn_stats(prefix, state.turn_num, turn_stats.as_ref(), &totals);

        state
            .emit_turn_artifacts(
                tool_ctx,
                cancel,
                nested,
                &text,
                &reasoning,
                &tool_calls,
                turn_stats,
                &totals,
                first_token,
                last_token,
                turn_start,
                turn_usage.as_ref(),
                raw,
                captured,
                prefix,
                wants_events,
                parent_id,
                parent_call,
                kind,
                chain,
            )
            .await?;

        state.turn_num += 1;
        state.turn_retries = 0;
        state.timeout_retries = 0;

        match state
            .handle_done_decision(
                tool_ctx,
                cancel,
                nested,
                &text,
                &reasoning_items,
                &tool_calls,
                done,
                captured,
                loop_start,
                prefix,
            )
            .await?
        {
            DoneDecision::Accepted(run) => return Ok(*run),
            DoneDecision::RetryNeeded => continue,
            DoneDecision::NotDone => {}
        }

        // Done handled — filter it out before execution.
        let tool_calls: Vec<ToolCall> = tool_calls
            .into_iter()
            .filter(|tc| !tools::is_completion(tc.function.name.as_str()))
            .collect();

        if tool_calls.is_empty() {
            match state
                .handle_empty_turn(
                    nested,
                    &text,
                    &reasoning,
                    &reasoning_items,
                    done,
                    tool_ctx.cwd.as_deref(),
                    turn_usage.as_ref().and_then(|u| u.input_tokens),
                    loop_start,
                    raw,
                    captured,
                    prefix,
                    cancel,
                )
                .await?
            {
                EmptyTurnAction::ContinueLoop => continue,
                EmptyTurnAction::ReturnRun(run) => return Ok(*run),
            }
        }

        state.commit_turn_to_history(
            &text,
            &reasoning_items,
            &tool_calls,
            turn_usage.as_ref().and_then(|u| u.input_tokens),
            origin,
        );

        state
            .execute_tools(&tool_calls, tool_ctx, prefix, cancel, raw, captured, nested)
            .await?;
    }

    if !nested {
        let suffix = if state.timed_out {
            " (timeout)"
        } else if state.stream_error.is_some() {
            " (stream-error)"
        } else {
            ""
        };
        state.emit_final(prefix, state.turns, suffix);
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

    if state.timed_out {
        log::info!("agent_loop: exit (stream idle timeout, label={})", prefix);
        log::info!("{prefix}exit: stream idle timeout");
        if state.exhausted_timeout_retries {
            log::error!(
                "agent_loop: exhausted turn-level timeout retries, giving up (label={})",
                prefix
            );
            log::info!("{prefix}exit: exhausted turn-level timeout retries");
            return Err(ClientError::RetryExhausted {
                message: "exhausted turn-level timeout retries".into(),
            });
        }
        return Err(ClientError::Timeout {
            message: "stream idle timeout".into(),
        });
    }
    if let Some(err) = state.stream_error {
        log::info!("agent_loop: exit (stream error, label={})", prefix);
        log::info!("{prefix}exit: stream error");
        if state.exhausted_turn_retries {
            log::error!(
                "agent_loop: exhausted turn-level retries ({} attempts), giving up (label={}): {err}",
                turn_retry_backoff.len() + 1,
                prefix
            );
            log::info!("{prefix}exit: exhausted turn-level retries");
            return Err(ClientError::RetryExhausted {
                message: format!(
                    "exhausted turn-level retries ({} attempts): {err}",
                    turn_retry_backoff.len() + 1,
                ),
            });
        }
        let classify = opts.classify_error.unwrap_or(default_classify);
        return Err(classify(err));
    }
    log::info!("agent_loop: exit (exceeded max turns, label={})", prefix);
    state.hook_log(&format!("{prefix}exit: exceeded max turns ({max_turns})"));
    Err(ClientError::Runtime {
        message: format!("exceeded max turns ({max_turns})"),
    })
}

#[cfg(test)]
pub(crate) fn assistant_text_event(text: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "assistant",
        "message": {"content": [{"type": "text", "text": text}]}
    })
}

pub(crate) fn tool_use_event(id: &str, name: &str, input: &serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "type": "assistant",
        "message": {
            "content": [{
                "type": "tool_use",
                "id": id,
                "name": name,
                "input": input
            }]
        }
    })
}

pub(crate) fn tool_result_event(
    id: &str,
    content: &str,
    exit_code: Option<i32>,
) -> serde_json::Value {
    let mut msg = serde_json::json!({
        "type": "user",
        "message": {
            "content": [{
                "type": "tool_result",
                "tool_use_id": id,
                "content": content
            }]
        }
    });
    if let Some(code) = exit_code {
        msg["message"]["content"][0]["exit_code"] = serde_json::json!(code);
    }
    msg
}

fn write_raw(raw: &mut Option<std::fs::File>, evt: &serde_json::Value) {
    if let Some(f) = raw {
        if let Ok(line) = serde_json::to_string(evt) {
            let _ = writeln!(f, "{line}");
            let _ = f.flush();
        }
    }
}

/// Emit a structured per-turn token/cache log line for every completed turn.
///
/// This is always logged regardless of the telemetry gate; timing and output
/// byte-ratio extras live in the [`emit_turn_metrics`] path in `turn_flow.rs`.
fn emit_turn_stats(prefix: &str, turn: usize, stats: Option<&TurnStats>, totals: &UsageStats) {
    let payload = serde_json::json!({
        "type": "turn_stats",
        "turn": turn,
        "stats": stats,
        "totals": totals,
    });
    let msg = format!("{prefix}{payload}");
    log::info!("{msg}");
}

#[cfg(test)]
pub(crate) fn loop_opts(filter: Option<&[String]>) -> LoopOpts<'_> {
    LoopOpts {
        extra: None,
        tool_filter: filter,
        tool_mode: ToolMode::Full,
        classify_error: None,
        temperature: None,
        max_tokens: None,
        preserve_reasoning_in_history: false,
        preamble: None,
        single_turn: false,
    }
}

#[cfg(test)]
pub(crate) fn loop_opts_preserve_reasoning(filter: Option<&[String]>) -> LoopOpts<'_> {
    LoopOpts {
        preserve_reasoning_in_history: true,
        ..loop_opts(filter)
    }
}

#[cfg(test)]
pub(crate) fn test_ctx(
    cwd: Option<std::path::PathBuf>,
    raw_path: Option<std::path::PathBuf>,
) -> RunContext {
    let conv: Box<dyn crate::clients::conversation::Conversation> =
        Box::new(crate::clients::conversation::ConversationStub::new("hi"));
    RunContext {
        params: crate::clients::backend::RunParams {
            prompt: "hi".into(),
            label: "t".into(),
            model: Some("mock".into()),
            raw_path,
            capture_events: true,
            cwd,
            idle_timeout: Some(0.05),
            prepopulated_conversation: conv.clone(),
            ..crate::clients::backend::RunParams::empty()
        },
        prefix: "[t] ".into(),
        idle_timeout: 0.05,
        expected_artifact_paths: vec![],
        reminder_budget: 0,
        completion_nudge_budget: 0,
        prepopulated_conversation: conv,
    }
}

#[cfg(test)]
pub(crate) fn test_tool_ctx() -> crate::clients::tools::AgentLoopRuntime {
    crate::clients::tools::AgentLoopRuntime {
        cwd: None,
        extra_env: None,
        base_env: None,
        sandbox: crate::clients::tools::SandboxMode::Roots(vec![]),
        audit_log: None,
        allowed_tools: None,
        task_fn: None,
        audit_lock: Some(std::sync::Arc::new(std::sync::Mutex::new(()))),
        id_prefix: String::new(),
        message_prefix: String::new(),
        corr_id: CorrId::new(),
        discovered_skills: None,
        path_context: PathContext::default(),
        root_raw_stream_path: None,
    }
}

#[cfg(test)]
mod accounting_tests;

#[cfg(test)]
mod interrupted_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clients::agent::scripted::{
        named_mock, PendingTransport, Scripted, ScriptedModel, Step,
    };
    use crate::clients::conversation::ConversationStub;
    use crate::clients::format::{assistant_tool_message, key_arg};
    use crate::clients::interactive::InteractiveSessionFactory;
    use http::StatusCode;
    use rig_core::completion::message::AssistantContent;
    use rig_core::completion::message::{Reasoning, ToolFunction, ToolResultContent, UserContent};
    use rig_core::operation::Completion;
    use rig_core::test_utils::MockStreamEvent;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::events::{subscribe_run, ReceiverHalf, Recv};

    fn request_tool_results(request: &CompletionRequest) -> Vec<String> {
        let contents = request
            .chat_history
            .iter()
            .filter_map(|m| user_content(m.as_ref()));
        contents
            .flatten()
            .filter_map(|content| {
                let UserContent::ToolResult(result) = content else {
                    return None;
                };
                Some(
                    result
                        .content
                        .iter()
                        .filter_map(|c| match c {
                            ToolResultContent::Text(text) => Some(text.text.as_str()),
                            _ => None,
                        })
                        .collect(),
                )
            })
            .collect()
    }

    fn captured_content(event: &serde_json::Value) -> &str {
        event["message"]["content"][0]["content"].as_str().unwrap()
    }

    fn first_tool_result(events: &[serde_json::Value]) -> &str {
        captured_content(captured_kind(events, "tool_result")[0])
    }

    fn captured_kind<'a>(
        events: &'a [serde_json::Value],
        kind: &str,
    ) -> Vec<&'a serde_json::Value> {
        events
            .iter()
            .filter(|event| event["message"]["content"][0]["type"] == kind)
            .collect()
    }

    fn assert_tool_fields(
        events: &[serde_json::Value],
        kind: &str,
        field: &str,
        expected: &[&str],
    ) {
        assert_equals(
            captured_kind(events, kind)
                .iter()
                .map(|event| &event["message"]["content"][0][field]),
            expected.iter().copied(),
        );
    }

    #[track_caller]
    fn assert_contains(actual: impl std::fmt::Display, expected: &str) {
        assert!(
            actual.to_string().contains(expected),
            "expected {expected:?} in {actual}"
        );
    }

    #[track_caller]
    fn assert_equals<A, E>(
        actual: impl IntoIterator<Item = A>,
        expected: impl IntoIterator<Item = E>,
    ) where
        A: std::fmt::Debug + PartialEq<E>,
        E: std::fmt::Debug,
    {
        assert_eq!(
            actual.into_iter().collect::<Vec<_>>(),
            expected.into_iter().collect::<Vec<_>>()
        );
    }

    fn scripted_turn(events: impl IntoIterator<Item = MockStreamEvent>) -> Vec<MockStreamEvent> {
        events
            .into_iter()
            .chain([MockStreamEvent::final_response_with_default_usage()])
            .collect()
    }

    fn task_call(id: &str, kind: &str, prompt: &str) -> MockStreamEvent {
        MockStreamEvent::tool_call(id, "Task", serde_json::json!({"kind":kind,"prompt":prompt}))
    }

    fn bash_call(id: &str, command: &str) -> MockStreamEvent {
        MockStreamEvent::tool_call(id, "Bash", serde_json::json!({"command": command}))
    }

    fn read_call(id: &str, path: impl AsRef<std::path::Path>) -> MockStreamEvent {
        MockStreamEvent::tool_call(id, "Read", serde_json::json!({"file_path": path.as_ref()}))
    }

    fn write_call(id: &str, path: impl AsRef<std::path::Path>, content: &str) -> MockStreamEvent {
        MockStreamEvent::tool_call(
            id,
            "Write",
            serde_json::json!({"file_path":path.as_ref(), "content":content}),
        )
    }

    fn reply_turn(text: &str, summary: &str) -> Vec<MockStreamEvent> {
        scripted_turn([MockStreamEvent::text(text), done_call("done1", summary)])
    }

    fn finished_turn(id: &str, summary: &str) -> Vec<MockStreamEvent> {
        scripted_turn([done_call(id, summary)])
    }

    fn done_call(id: &str, summary: &str) -> MockStreamEvent {
        MockStreamEvent::tool_call(id, "Done", serde_json::json!({"summary": summary}))
    }

    fn run_context(
        cwd: Option<std::path::PathBuf>,
        raw_path: Option<std::path::PathBuf>,
    ) -> RunContext {
        let mut ctx = test_ctx(cwd, raw_path);
        set_idle_timeout(&mut ctx, 5.0);
        ctx
    }

    /// Runs with a fresh cancellation token, default loop options, and an unattached session.
    pub(super) async fn run_test_loop(
        model: rig_core::driver::DynModel<Completion>,
        prompt: &str,
        ctx: RunContext,
    ) -> Result<CompletedRun, ClientError> {
        run_agent_loop(
            model,
            prompt,
            ctx,
            CancelToken::new(),
            loop_opts(None),
            InteractiveSession::unattached(),
        )
        .await
    }

    fn set_idle_timeout(ctx: &mut RunContext, seconds: f64) {
        ctx.idle_timeout = seconds;
        ctx.params.idle_timeout = Some(seconds);
    }

    use crate::test_support::drain_log_lines as drain_bus_log;

    #[tokio::test]
    async fn normal_builder_installs_resolved_context_and_appends_prompt_once() {
        use crate::conversation::standard::StandardConversation;
        let model: DynModel<Completion> = rig_core::providers::anthropic::Anthropic::new("offline")
            .completion("effective-model")
            .into();
        let conv =
            StandardConversation::new("pending", false, Some(vec![Message::user("history")]), None);
        let mut state = LoopState::new(
            Some("system".into()),
            "pending",
            Box::new(conv),
            0,
            0,
            false,
            InteractiveSession::unattached(),
            1,
            false,
            "context-test",
            CorrId::new(),
        );
        let mut opts = loop_opts(None);
        opts.extra = Some(serde_json::json!({"thinking": {"type": "adaptive"}}));
        opts.temperature = Some(0.5);
        opts.max_tokens = Some(1024);
        let request = state
            .prepare_stream_request(&model, &[], &opts, false, "context-test")
            .await
            .unwrap();
        let context = state.conv.request_context().expect("resolved context");
        let attribution = context.usage_attribution.as_ref().unwrap();
        assert_eq!(attribution.corr_id, state.corr_id);
        assert_eq!(attribution.agent_id, "context-test");
        assert_eq!(context.model, "effective-model");
        assert_eq!(context.system.as_deref(), Some("system"));
        assert_eq!(context.extra, opts.extra);
        assert_eq!(context.temperature, opts.temperature);
        assert_eq!(context.max_tokens, opts.max_tokens);
        assert_equals(
            request
                .chat_history
                .iter()
                .map(|message| message.as_ref().clone()),
            [
                Message::system("system"),
                Message::user("history"),
                Message::user("pending"),
            ],
        );
    }

    #[test]
    fn turn_stats_passes_through_partial_usage_without_zero_filling() {
        let usage = Usage::default()
            .input_tokens(10)
            .cached_input_tokens(4)
            .reasoning_tokens(3);

        let stats = turn_stats(1, Some(&usage)).unwrap();

        assert_eq!(stats.turn, 1);
        assert_eq!(stats.prompt_tokens, Some(10));
        assert_eq!(stats.completion_tokens, None);
        assert_eq!(stats.cached_input_tokens, Some(4));
        assert_eq!(stats.cache_creation_input_tokens, None);
        assert_eq!(stats.reasoning_tokens, Some(3));
    }

    #[test]
    fn turn_stats_none_when_usage_block_is_entirely_absent() {
        let usage = Usage::default();

        assert!(turn_stats(0, Some(&usage)).is_none());
        assert!(turn_stats(3, None).is_none());
    }

    #[test]
    fn default_classifier() {
        for err in [
            ProviderError::from_http_response(StatusCode::SERVICE_UNAVAILABLE, "boom"),
            ProviderError::from_http_response(StatusCode::TOO_MANY_REQUESTS, "slow down"),
            ProviderError::Provider("something broke".into()),
        ] {
            assert!(matches!(
                default_classify(err),
                ClientError::ApiServerError { .. }
            ));
        }
        for (status, message) in [
            (StatusCode::BAD_REQUEST, "bad prompt"),
            (StatusCode::UNAUTHORIZED, "bad key"),
        ] {
            let err = ProviderError::from_http_response(status, message);
            assert!(matches!(default_classify(err), ClientError::Runtime { .. }));
        }
    }

    #[test]
    fn event_shapes() {
        let text = assistant_text_event("hello");
        assert_eq!(text["type"], "assistant");
        assert_eq!(text["message"]["content"][0]["text"], "hello");

        let tool = tool_use_event("id42", "Bash", &serde_json::json!({"command": "ls"}));
        assert_equals(
            ["type", "name", "id"].map(|key| &tool["message"]["content"][0][key]),
            ["tool_use", "Bash", "id42"],
        );

        let result = tool_result_event("id42", "ok", None);
        assert_eq!(result["type"], "user");
        assert_eq!(result["message"]["content"][0]["tool_use_id"], "id42");
        assert_eq!(result["message"]["content"][0]["content"], "ok");
    }

    #[test]
    fn key_arg_picks_known_fields() {
        for (key, value) in [("file_path", "/tmp/x.py"), ("command", "echo hi")] {
            assert_eq!(key_arg(&serde_json::json!({key: value})), value);
        }
        assert_eq!(key_arg(&serde_json::json!({})), "");
    }

    use serde_json::{json, Value};

    fn formatting_args(tool: &str, mut args: serde_json::Value) -> serde_json::Value {
        let (key, value) = match tool {
            "Read" | "Write" | "Edit" => ("file_path", "src/main.rs"),
            "Grep" => ("pattern", "fn run"),
            "Glob" => ("pattern", "**/*.rs"),
            _ => return args,
        };
        let object = args.as_object_mut().unwrap();
        object.entry(key).or_insert(value.into());
        args
    }

    fn formatted_title(tool: &str, extras: serde_json::Value) -> String {
        format_tool_call_parts(tool, &formatting_args(tool, extras))
    }

    fn formatted_log(tool: &str, extras: serde_json::Value) -> String {
        enrich_log_line(tool, &formatting_args(tool, extras))
    }

    fn assert_title(extras: serde_json::Value, expected: &str) {
        let tool = expected.split('(').next().unwrap();
        assert_eq!(formatted_title(tool, extras), expected);
    }

    fn assert_substrings(text: &str, cases: &[(&str, bool)]) {
        for &(needle, present) in cases {
            assert_eq!(text.contains(needle), present, "{needle:?} in {text}");
        }
    }

    fn grep_with_secondaries(context_after: usize, format: fn(&str, Value) -> String) -> String {
        let text = format(
            "Grep",
            json!({"path": "src/", "glob": "*.rs", "max_matches": 50,
                "context_before": 2, "context_after": context_after}),
        );
        let needles = "path=\"src/\" glob=\"*.rs\" max_matches=50 context_before=2";
        for needle in needles.split_whitespace() {
            assert!(text.contains(needle), "{needle:?} in {text}");
        }
        text
    }

    fn capped_log(tool: &str, extras: serde_json::Value, cases: &[(&str, bool)]) -> String {
        let line = formatted_log(tool, extras);
        assert_substrings(&line, cases);
        assert!(line.len() <= 200, "exceeds 200-char cap: {line}");
        line
    }

    #[test]
    fn format_tool_call_parts_read_with_offset_limit() {
        let args = json!({"offset": 100, "limit": 50});
        assert_title(
            args,
            "Read(file_path=\"src/main.rs\", offset=100, limit=50)",
        );
    }

    #[test]
    fn format_tool_call_parts_read_bare_no_secondaries() {
        assert_title(json!({}), "Read(file_path=\"src/main.rs\")");
    }

    #[test]
    fn format_tool_call_parts_read_zero_secondaries_omitted() {
        let args = json!({"offset": 0, "limit": 0});
        assert_title(args, "Read(file_path=\"src/main.rs\")");
    }

    #[test]
    fn format_tool_call_parts_grep_bare_pattern_only() {
        assert_title(json!({}), "Grep(pattern=\"fn run\")");
    }

    #[test]
    fn format_tool_call_parts_grep_zero_secondaries_omitted() {
        let args = json!({"context_before": 0, "context_after": 0, "max_matches": 0});
        assert_title(args, "Grep(pattern=\"fn run\")");
    }

    #[test]
    fn format_tool_call_parts_grep_empty_string_secondaries_omitted() {
        assert_title(json!({"glob": "", "path": ""}), "Grep(pattern=\"fn run\")");
    }

    #[test]
    fn format_tool_call_parts_grep_with_all_secondaries() {
        let title = grep_with_secondaries(3, formatted_title);
        assert!(title.starts_with("Grep(pattern=\"fn run\""), "{title}");
        assert!(title.contains("context_after=3"), "{title}");
    }

    #[test]
    fn format_tool_call_parts_long_grep_glob_truncated() {
        let long_glob = format!("*{}.rs", "x".repeat(300));
        let title = formatted_title("Grep", json!({"glob": &long_glob}));
        assert!(title.starts_with("Grep(pattern=\"fn run\""), "{title}");
        // The glob value must be truncated; the full 300+ chars won't appear.
        assert_substrings(&title, &[("glob=\"", true), (&long_glob, false)]);
    }

    #[test]
    fn format_tool_call_parts_uses_file_path_key() {
        for tool in ["Read", "Write", "Edit"] {
            assert_title(json!({}), &format!("{tool}(file_path=\"src/main.rs\")"));
        }
    }

    #[test]
    fn format_tool_call_parts_landscape_and_done() {
        let cargo = json!({"file_path": "Cargo.toml"});
        let src = json!({"file_path": "src", "depth": 2});
        for (args, expected) in [
            (cargo, "Landscape(file_path=\"Cargo.toml\")"),
            (src, "Landscape(file_path=\"src\", depth=2)"),
            (json!({"summary": "Fixed it"}), "Done(summary=\"Fixed it\")"),
        ] {
            assert_title(args, expected);
        }
        // Long Done summary is truncated.
        let long = formatted_title("Done", serde_json::json!({"summary": "x".repeat(300)}));
        assert!(long.len() < 200, "long summary must be truncated: {long}");
        assert!(long.starts_with("Done(summary=\""));
    }

    #[test]
    fn format_tool_call_parts_no_vestigial_web_fetch() {
        // WebFetch no longer exists; unrecognized tools get bare name.
        assert_title(serde_json::json!({"url": "https://x.com"}), "WebFetch");
    }

    #[test]
    fn enrich_log_line_secondary_args() {
        let read = |offset, limit| json!({"file_path": "foo.rs", "offset": offset, "limit": limit});
        let bash = |timeout| json!({"command": "make test", "timeout": timeout});
        let cases: [(_, _, &[(&str, bool)]); 6] = [
            (
                "Read",
                read(100, 50),
                &[("offset=100", true), ("limit=50", true)],
            ),
            ("Read", read(0, 0), &[("offset", false), ("limit", false)]),
            (
                "Bash",
                bash(60),
                &[("timeout=60", true), ("\"make test\"", true)],
            ),
            ("Bash", bash(0), &[("timeout", false), ("\"", false)]),
            ("Glob", json!({"path": "src/"}), &[("path=\"src/\"", true)]),
            ("Glob", json!({}), &[("path=", false)]),
        ];
        for (tool, args, expected) in cases {
            assert_substrings(&formatted_log(tool, args), expected);
        }
        let line = grep_with_secondaries(0, formatted_log);
        assert_substrings(&line, &[("context_after", false)]);
    }

    #[test]
    fn enrich_log_line_truncates_long_primary_before_extras() {
        // A very long Bash command should be truncated so timeout fits.
        let long_cmd = "echo ".repeat(50).trim().to_string();
        capped_log(
            "Bash",
            json!({"command": long_cmd, "timeout": 30}),
            &[("timeout=30", true), ("...\"", true)],
        );
    }

    /// Fix 2 regression: a Grep whose secondary args alone exceed the cap must
    /// truncate the suffix and still fit the final 200-char log line, keeping
    /// the leading context values visible instead of losing them to the outer
    /// `trunc(..., 200)`.
    #[test]
    fn enrich_log_line_suffix_exceeds_cap() {
        let line = capped_log(
            "Grep",
            json!({"max_matches": 50, "glob": format!("*{}.rs", "x".repeat(300)),
                "path": "crates/gremlins/src/clients", "context_before": 2, "context_after": 2}),
            &[("max_matches=50", true), ("context_after=2", false)],
        );
        assert!(
            line.starts_with("\"...\" "),
            "expected quoted placeholder: {line}"
        );
    }

    fn assert_untruncated_secondary(tool: &str, key: &str, value: String, primary: &str) {
        let line = capped_log(tool, json!({key: value}), &[]);
        assert_eq!(line, format!("{primary:?} {key}={value:?}"));
    }

    #[test]
    fn enrich_log_line_keeps_long_grep_glob_untruncated() {
        // Values exceeding the title cap still fit the whole-line log budget.
        assert_untruncated_secondary("Grep", "glob", "y".repeat(150), "fn run");
    }

    #[test]
    fn enrich_log_line_keeps_long_glob_path_untruncated() {
        assert_untruncated_secondary("Glob", "path", "z".repeat(150), "**/*.rs");
    }

    #[test]
    fn key_arg_includes_summary() {
        // summary is lower priority than file_path, command, pattern.
        let summary = json!({"summary": "Completed task"});
        let file = json!({"file_path": "/tmp/x", "summary": "ignored"});
        for (args, expected) in [(summary, "Completed task"), (file, "/tmp/x")] {
            assert_eq!(key_arg(&args), expected);
        }
    }

    #[tokio::test]
    async fn cancel_token_wakes_all_waiters() {
        let token = CancelToken::new();
        let handles: Vec<_> = (0..16)
            .map(|_| {
                let t = token.clone();
                tokio::spawn(async move {
                    t.cancelled().await;
                })
            })
            .collect();
        token.cancel();
        for handle in handles {
            tokio::time::timeout(Duration::from_secs(1), handle)
                .await
                .unwrap()
                .unwrap();
        }
        assert!(token.is_cancelled());
    }

    #[tokio::test]
    async fn oversized_prompt_fails_hard_before_any_request() {
        let _env = crate::test_support::EnvGuard::lock();
        crate::config::set_test_max_prompt_bytes(16);
        let inner = Scripted::new([vec![MockStreamEvent::text("should not run")]]);
        let model = inner.clone().erase("oversized-prompt");
        let prompt = "x".repeat(10_000);

        let result = run_test_loop(model, &prompt, test_ctx(None, None)).await;

        match result {
            Err(ClientError::PromptTooLarge { limit, actual }) => {
                assert_eq!(limit, 16);
                assert!(actual > 16);
                assert!(actual as usize >= prompt.len());
            }
            other => panic!("expected PromptTooLarge, got {other:?}"),
        }
        assert!(
            inner.requests().is_empty(),
            "oversized agent-loop prompt must not reach the model"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn loop_idle_timeout_exhausts_timeout_retries() {
        let mut fixture = LoopFixture::new();
        set_idle_timeout(&mut fixture.ctx, 0.05);
        let model = rig_core::driver::Model::new(
            rig_core::test_utils::MockScript::default(),
            PendingTransport,
        )
        .erase();
        let handle = fixture.spawn_cancellable(model, "hi", CancelToken::new());
        // Four 0.05s timeouts plus backoffs (5 + 15 + 30s) exhaust the budget.
        assert_retry_exhausted(handle, 52, "timeout").await;
    }

    #[tokio::test]
    async fn loop_mid_tool_cancel_returns_runtime_without_waiting_for_tool() {
        let fixture = LoopFixture::new();
        let marker = fixture.path.join("started");
        let pidfile = fixture.path.join("pid");

        // Record the PID and signal startup, then hang until join_all is dropped.
        // Pure Bash avoids child processes leaking GNU Make jobserver pipes.
        let model = Scripted::new([scripted_turn([MockStreamEvent::tool_call(
            "c1",
            "Bash",
            serde_json::json!({
                "command": format!(
                    "echo $$ > {}; touch {}; while true; do :; done",
                    pidfile.display(),
                    marker.display()
                ),
                "timeout": 3600
            }),
        )])])
        .erase("mid-tool-cancel");
        let cancel = CancelToken::new();
        let handle = fixture.spawn_cancellable(model, "go", cancel.clone());

        // Wait until the Bash child has started so the loop is in Phase 2.
        tokio::time::timeout(Duration::from_secs(5), async {
            while !marker.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Bash tool should start");

        let pid: u32 = std::fs::read_to_string(&pidfile)
            .expect("pidfile should exist")
            .trim()
            .parse()
            .expect("pidfile should hold a valid pid");

        cancel.cancel();

        // Cancellation must not wait for the 3600s tool future.
        let result = within_deadline(handle, "cancel must unblock the agent loop promptly")
            .await
            .unwrap();
        assert!(
            matches!(result, Err(ClientError::Cancelled)),
            "expected Cancelled, got: {result:?}"
        );

        // Dropping join_all must kill and reap the Bash child.
        let reaped = tokio::time::timeout(Duration::from_secs(5), async {
            while process_alive(pid) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        if reaped.is_err() {
            // Best-effort cleanup on failure.
            let _ = std::process::Command::new("kill")
                .arg(pid.to_string())
                .status();
        }
        assert!(
            !process_alive(pid),
            "Bash child pid {pid} should have been killed by the dropped tool future"
        );
    }

    /// Returns true if a process with the given pid exists on this host.
    fn process_alive(pid: u32) -> bool {
        std::process::Command::new("kill")
            .arg("-0")
            .arg(pid.to_string())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    /// Keeps the workspace alive through execution and request inspection.
    struct LoopFixture {
        _sandbox: tempfile::TempDir,
        pub path: std::path::PathBuf,
        ctx: RunContext,
        model: ScriptedModel,
    }

    impl LoopFixture {
        fn new() -> Self {
            let sandbox = tempfile::tempdir().unwrap();
            let path = sandbox.path().to_path_buf();
            Self {
                ctx: run_context(Some(path.clone()), None),
                _sandbox: sandbox,
                path,
                model: named_mock("mock", []),
            }
        }

        fn file(&self, name: &str, content: &str) -> std::path::PathBuf {
            let path = self.path.join(name);
            std::fs::write(&path, content).unwrap();
            path
        }

        fn artifacts(&mut self, paths: Vec<std::path::PathBuf>, budget: usize) {
            self.ctx.expected_artifact_paths = paths;
            self.ctx.reminder_budget = budget;
            self.ctx.completion_nudge_budget = 0;
        }

        async fn finish_tools(
            &mut self,
            prompt: &str,
            calls: impl IntoIterator<Item = MockStreamEvent>,
            text: &str,
        ) -> CompletedRun {
            self.run(prompt, [scripted_turn(calls), reply_turn(text, "done")])
                .await
        }

        async fn finish(&self, prompt: &str) -> CompletedRun {
            self.run_with_opts(prompt, loop_opts(None)).await
        }

        async fn reply(&mut self, prompt: &str, text: &str, summary: &str) -> CompletedRun {
            self.run(prompt, [reply_turn(text, summary)]).await
        }

        fn script_tools(&mut self, calls: impl IntoIterator<Item = MockStreamEvent>, text: &str) {
            self.script([scripted_turn(calls), reply_turn(text, "done")]);
        }

        fn script(&mut self, turns: impl IntoIterator<Item = Vec<MockStreamEvent>>) {
            let turns = turns
                .into_iter()
                .map(|events| {
                    if events.is_empty() {
                        vec![Step::Wait {
                            started: Arc::new(tokio::sync::Notify::new()),
                            release: Arc::new(tokio::sync::Notify::new()),
                        }]
                    } else {
                        vec![Step::Events(events)]
                    }
                })
                .collect::<Vec<_>>();
            self.model = ScriptedModel::from_steps("mock", turns);
        }

        async fn run_with_opts(&self, prompt: &str, opts: LoopOpts<'_>) -> CompletedRun {
            run_agent_loop(
                self.model.clone().erase(),
                prompt,
                self.ctx.clone(),
                CancelToken::new(),
                opts,
                InteractiveSession::unattached(),
            )
            .await
            .unwrap()
        }

        async fn run(
            &mut self,
            prompt: &str,
            turns: impl IntoIterator<Item = Vec<MockStreamEvent>>,
        ) -> CompletedRun {
            self.script(turns);
            self.finish(prompt).await
        }

        fn spawn_cancellable(
            &self,
            model: DynModel<Completion>,
            prompt: &'static str,
            cancel: Arc<CancelToken>,
        ) -> tokio::task::JoinHandle<Result<CompletedRun, ClientError>> {
            tokio::spawn(run_agent_loop(
                model,
                prompt,
                self.ctx.clone(),
                cancel,
                loop_opts(None),
                InteractiveSession::unattached(),
            ))
        }

        fn spawn(
            &self,
            prompt: &'static str,
        ) -> tokio::task::JoinHandle<Result<CompletedRun, ClientError>> {
            self.spawn_cancellable(self.model.clone().erase(), prompt, CancelToken::new())
        }
    }

    #[tokio::test]
    async fn loop_tool_then_text() {
        let mut fixture = LoopFixture::new();
        let target = fixture.path.join("out.txt");
        let result = fixture
            .finish_tools("write", [write_call("c1", &target, "hello")], "wrote it")
            .await;
        assert_eq!(result.exit_code, 0);
        assert_text(&result, "wrote it");
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "hello");
        let events = result.events.unwrap();
        assert!(!captured_kind(&events, "tool_use").is_empty());
        assert!(!captured_kind(&events, "tool_result").is_empty());
    }

    fn reasoning_text(content: &AssistantContent) -> Option<&str> {
        match content {
            AssistantContent::Reasoning(r) => Some(&r.text),
            AssistantContent::Text(t) if t.text == "thinking" => Some(&t.text),
            _ => None,
        }
    }

    fn captured_id(event: &serde_json::Value) -> &serde_json::Value {
        &event["message"]["content"][0]["tool_use_id"]
    }

    macro_rules! first_matching {
        ($items:expr, $pattern:pat $(if $guard:expr)? => $value:expr, $reason:literal) => {
            $items.iter().find_map(|item| match item {
                $pattern $(if $guard)? => Some($value),
                _ => None,
            }).expect($reason)
        };
    }

    fn assert_turns(result: &CompletedRun, turns: usize, reason: &str) {
        let usage = result.token_usage.as_ref().unwrap();
        assert_eq!(usage.turns, turns, "{reason}");
    }

    fn reasoning_message(
        text: &str,
        thinking: &str,
        preserve: bool,
    ) -> rig_core::completion::message::AssistantMessage {
        let reasoning = Reasoning::new(thinking);
        let call = ToolCall::from_wire(
            "fc_item",
            ToolFunction::new(
                ToolName::new("Read").unwrap(),
                serde_json::json!({"file_path":"/tmp/x"}),
            ),
        );
        match assistant_tool_message(text, &[reasoning], &[call], preserve, None) {
            Message::Assistant(message) => message,
            _ => panic!("expected an assistant message"),
        }
    }

    /// Reconstructed history must retain reasoning beside its referencing tool call.
    #[test]
    fn assistant_tool_message_retains_reasoning_items() {
        let msg = reasoning_message("", "thinking hard", true);
        assert_eq!(msg.content.len(), 2);
        let reasoning = first_matching!(&msg.content[..1], AssistantContent::Reasoning(r) => r, "first item must be reasoning");
        assert_eq!(reasoning.text, "thinking hard");
        // The wire-form tool call must retain its provider id.
        let call = first_matching!(&msg.content[1..2], AssistantContent::ToolCall(c) => c, "second item must be the tool call");
        assert_equals(call.id.provider().map(|id| id.as_str()), ["fc_item"]);
    }

    #[test]
    fn assistant_tool_message_omits_reasoning_items_when_false() {
        let msg = reasoning_message("some text", "should be excluded", false);
        assert_eq!(msg.content.len(), 2, "text and tool call, no reasoning");
        let text = first_matching!(&msg.content[..1], AssistantContent::Text(t) => &t.text, "first item must be text");
        assert_eq!(text, "some text");
        first_matching!(&msg.content[1..2], AssistantContent::ToolCall(_) => (), "second item must be tool call");
    }

    async fn replayed_reasoning(preserve: bool, reasoning_id: &str) -> Vec<AssistantContent> {
        let mut fixture = LoopFixture::new();
        let file = fixture.file("x.txt", "content");
        fixture.script([
            scripted_turn([
                MockStreamEvent::reasoning("thinking").with_reasoning_id(reasoning_id),
                read_call("c1", &file),
            ]),
            finished_turn("done1", "done"),
        ]);
        let mut opts = loop_opts(None);
        opts.preserve_reasoning_in_history = preserve;
        let result = fixture.run_with_opts("read then finish", opts).await;
        assert_eq!(result.exit_code, 0);
        let requests = fixture.model.requests();
        assert_eq!(requests.len(), 2);
        first_matching!(requests[1].chat_history.iter().map(|m| m.as_ref()).collect::<Vec<_>>(),
            Message::Assistant(message) => message.content.clone().into_iter().collect(),
            "second request carries the prior assistant turn")
    }

    /// Replay reasoning before its referencing function call on the next request.
    #[tokio::test]
    async fn loop_replays_reasoning_item_beside_function_call() {
        let content = replayed_reasoning(true, "rs_1").await;
        // rig 0.46 may replay foreign reasoning as text; match the expected
        // text so unrelated text cannot mask dropped reasoning.
        let reasoning = content.first().and_then(reasoning_text);
        assert_eq!(
            reasoning,
            Some("thinking"),
            "reasoning text must survive into the replay: {content:#?}"
        );
        // Known reasoning must precede the call, not leave it orphaned.
        let reasoning_at = content.iter().position(|c| reasoning_text(c).is_some());
        let call_at = content
            .iter()
            .position(|c| matches!(c, AssistantContent::ToolCall(_)));
        assert!(
            reasoning_at.is_some() && call_at.is_some(),
            "replayed turn must carry both reasoning and the function call"
        );
        assert!(
            reasoning_at.unwrap() < call_at.unwrap(),
            "reasoning item must precede its referencing function_call"
        );
    }

    /// Disabling reasoning replay must retain tool calls but omit reasoning.
    #[tokio::test]
    async fn loop_omits_reasoning_item_from_replay_when_flag_false() {
        let content = replayed_reasoning(false, "rs_skip").await;

        assert!(
            !content
                .iter()
                .any(|c| matches!(c, AssistantContent::Reasoning(_))),
            "flag=false must omit reasoning items from replayed history"
        );
        first_matching!(content, AssistantContent::ToolCall(_) => (),
            "tool call must survive into the replay");
    }

    /// Retry 429s in place, preserving history and counting only completed turns.
    #[tokio::test(start_paused = true)]
    async fn loop_429_retries_same_turn_without_losing_history() {
        let fixture = retry_after_read(|dir| {
            vec![
                MockStreamEvent::text("partial"),
                write_call("w1", dir.join("side.txt"), "x"),
                MockStreamEvent::error("http://429: slow down"),
            ]
        })
        .await;
        // Discard partial text and tools from the aborted 429 turn.
        assert!(
            !fixture.path.join("side.txt").exists(),
            "aborted turn's Write must not have executed"
        );

        // The final retry must retain turn 0's Read result.
        fixture.assert_request_text(2, "x.txt");
    }

    /// Fail encode once with a retryable request error, then delegate to MockScript.
    #[derive(Clone)]
    struct FailingOnceWire {
        inner: rig_core::test_utils::MockScript,
        failed: Arc<AtomicBool>,
    }

    impl rig_core::wire::Wire for FailingOnceWire {
        type Op = Completion;
        type Payload = CompletionRequest;
        type Frame = rig_core::test_utils::MockFrame;
        type Event = rig_core::test_utils::MockFrame;
        type Reassembler = rig_core::test_utils::MockDocument;
        type Decoder<'id> = rig_core::test_utils::MockDecoder<'id>;

        fn describe(&self) -> rig_core::wire::Descriptor<'_> {
            self.inner.describe()
        }

        fn encode(
            &self,
            request: rig_core::wire::Request<Self>,
            mode: rig_core::wire::Mode,
        ) -> Result<Self::Payload, rig_core::error::EncodeError> {
            if !self.failed.swap(true, Ordering::SeqCst) {
                return Err(rig_core::error::EncodeError::request(
                    "transient encode failure",
                ));
            }
            self.inner.encode(request, mode)
        }

        fn decoder<'id>(&self) -> Self::Decoder<'id> {
            self.inner.decoder()
        }
    }

    /// Stream-open errors must retry in place, distinct from mid-stream failures.
    #[tokio::test(start_paused = true)]
    async fn loop_immediate_stream_error_retries_same_turn() {
        let fixture = LoopFixture::new();
        let transport = Scripted::new([finished_turn("done1", "done")]);
        let requests = transport.clone();
        let model = rig_core::driver::Model::new(
            FailingOnceWire {
                inner: rig_core::test_utils::MockScript::default(),
                failed: Arc::new(AtomicBool::new(false)),
            },
            transport,
        )
        .erase();

        let handle = fixture.spawn_cancellable(model, "finish", CancelToken::new());
        // Skip the first 2s backoff (schedule: 2, 5, 10, 60, 120).
        let result = advance_loop(handle, 3).await.unwrap();

        assert_text(&result, "done");

        // Only the retry reaches transport, carrying the original prompt.
        let recorded = requests.requests();
        assert_eq!(
            recorded.len(),
            1,
            "only the retried attempt reaches the transport"
        );
        assert_contains(format!("{:?}", recorded[0].chat_history), "finish");

        assert_turns(&result, 1, "turn_num must exclude the retried attempt");
    }

    #[tokio::test(start_paused = true)]
    async fn invocation_route_survives_stream_retry_and_target_change() {
        use rig_core::test_utils::MockStreamEvent as E;

        let run = format!("native-route-{}", uuid::Uuid::new_v4());
        let route = CorrId::new()
            .with_run(&run)
            .with_stage("implement")
            .with_attempt(2)
            .with_stage_run_id("invocation-execution");
        let (_subscription, mut rx) = subscribe_run(&run);
        let (mut sessions, _) = InteractiveSessionFactory::for_chat();
        let current_target = sessions.next_session();
        assert_ne!(
            current_target.snapshot().stage_run_id(),
            route.stage_run_id()
        );
        // Headless producers are independent of whichever interactive target is current.
        let mut fixture = LoopFixture::new();
        fixture.ctx = test_ctx(None, None);
        fixture.script([
            vec![E::text("before retry"), E::error("http://429: slow down")],
            scripted_turn([E::text("after retry"), done_call("done", "done")]),
        ]);
        fixture.ctx.params.gremlin_id = Some(run);
        fixture.ctx.params.output_corr_id = Some(route.clone());
        assert_eq!(
            fixture.ctx.params.clone().output_corr_id,
            Some(route.clone())
        );
        let handle = fixture.spawn("finish");
        let mut saw_retry = false;
        while !saw_retry {
            let Recv::Event(event) = rx.recv().await else {
                panic!("expected invocation output envelope");
            };
            assert_eq!(event.corr_id(), &route);
            saw_retry =
                matches!(event.kind(), EventKind::LogLine { line, .. } if line.contains("retry:"));
        }
        let successor = sessions.next_session();
        assert_ne!(successor.snapshot().stage_run_id(), route.stage_run_id());
        assert_text(&advance_loop(handle, 3).await.unwrap(), "after retry");
        assert_eq!(fixture.model.requests().len(), 2);
        let mut saw_usage = false;
        let mut saw_text = false;
        while let Ok(event) = rx.try_recv() {
            assert_eq!(event.corr_id(), &route);
            saw_usage |= matches!(event.kind(), EventKind::TokenUsage { .. });
            saw_text |= matches!(event.kind(), EventKind::LogLine { line, .. } if line.contains("after retry"));
        }
        assert!(saw_text, "retried text must retain the invocation route");
        assert!(saw_usage, "late usage must retain the invocation route");
    }

    fn usage_tokens(usage: &UsageStats) -> [Option<u64>; 5] {
        [
            usage.prompt_tokens,
            usage.completion_tokens,
            usage.cached_input_tokens,
            usage.cache_creation_input_tokens,
            usage.reasoning_tokens,
        ]
    }

    #[tokio::test]
    async fn native_chat_events_add_baseline_without_changing_local_accounting() {
        use rig_core::test_utils::MockStreamEvent as E;

        let run = format!("native-baseline-{}", uuid::Uuid::new_v4());
        let (_subscription, mut rx) = subscribe_run(&run);
        let mut fixture = LoopFixture::new();
        fixture.script([vec![
            E::text("final prose"),
            done_call("done", "separate summary"),
            E::final_response(
                Usage::new()
                    .input_tokens(100)
                    .output_tokens(20)
                    .cached_input_tokens(30)
                    .cache_creation_input_tokens(40)
                    .reasoning_tokens(5),
            ),
        ]]);
        fixture.ctx = test_ctx(None, None);
        fixture.ctx.params.gremlin_id = Some(run);
        fixture.ctx.params.usage_baseline = Some(UsageStats {
            prompt_tokens: Some(1000),
            completion_tokens: Some(2000),
            cached_input_tokens: Some(3000),
            cache_creation_input_tokens: Some(4000),
            reasoning_tokens: Some(5000),
            turns: 7,
        });
        assert_eq!(fixture.ctx.params.clone().usage_baseline.unwrap().turns, 7);
        let completed = fixture.finish("finish").await;
        assert_text(&completed, "final prose");
        assert_summary(&completed, "separate summary");
        let local = completed.token_usage.unwrap();
        assert_eq!(local.turns, 1);
        assert_equals(
            usage_tokens(&local),
            [Some(100), Some(20), Some(30), Some(40), Some(5)],
        );
        let mut seen = [false; 3];
        while let Ok(event) = rx.try_recv() {
            let usage = match event.kind() {
                EventKind::Done {
                    text,
                    summary,
                    usage,
                } => {
                    assert_eq!(text, "final prose");
                    assert_eq!(summary, "separate summary");
                    seen[0] = true;
                    usage.as_ref().unwrap()
                }
                EventKind::TurnComplete { totals, .. } => {
                    seen[1] = true;
                    totals.as_ref().unwrap()
                }
                EventKind::TokenUsage {
                    usage,
                    last_prompt_tokens,
                    last_cached_input_tokens,
                    ..
                } => {
                    assert_eq!(*last_prompt_tokens, local.prompt_tokens);
                    assert_eq!(*last_cached_input_tokens, local.cached_input_tokens);
                    seen[2] = true;
                    usage
                }
                _ => continue,
            };
            assert_eq!(usage.turns, 8);
            assert_equals(
                usage_tokens(usage),
                usage_tokens(&local)
                    .into_iter()
                    .zip([1000, 2000, 3000, 4000, 5000])
                    .map(|(local, baseline)| Some(baseline + local.unwrap_or(0))),
            );
        }
        assert!(seen.into_iter().all(|seen| seen));
    }

    async fn assert_retry_exhausted(
        handle: tokio::task::JoinHandle<Result<CompletedRun, ClientError>>,
        seconds: u64,
        kind: &str,
    ) {
        let err = advance_loop(handle, seconds).await.unwrap_err();
        assert!(
            matches!(err, ClientError::RetryExhausted { .. }),
            "expected ClientError::RetryExhausted after exhausted {kind} retries, got {err:?}"
        );
    }

    async fn advance_loop(
        handle: tokio::task::JoinHandle<Result<CompletedRun, ClientError>>,
        seconds: u64,
    ) -> Result<CompletedRun, ClientError> {
        tokio::time::advance(Duration::from_secs(seconds)).await;
        handle.await.unwrap()
    }

    async fn cancel_during_backoff(events: Vec<MockStreamEvent>, timeout: f64) {
        let mut fixture = LoopFixture::new();
        fixture.script([events]);
        set_idle_timeout(&mut fixture.ctx, timeout);
        let cancel = CancelToken::new();
        let handle =
            fixture.spawn_cancellable(fixture.model.clone().erase(), "boom", cancel.clone());
        tokio::time::advance(Duration::from_millis(500)).await;
        cancel.cancel();
        tokio::time::advance(Duration::from_millis(500)).await;
        let result = handle.await.unwrap();
        assert!(
            matches!(result, Err(ClientError::Cancelled)),
            "expected cancellation, got: {result:?}"
        );
    }

    /// Cancellation must interrupt the turn-level backoff.
    #[tokio::test(start_paused = true)]
    async fn loop_429_backoff_observes_cancellation() {
        cancel_during_backoff(vec![MockStreamEvent::error("http://429: slow down")], 5.0).await;
    }

    /// Exhausted 429 retries must surface as RetryExhausted, not a transient error.
    #[tokio::test(start_paused = true)]
    async fn loop_429_exhausted_retries_returns_retry_exhausted() {
        // Every attempt, including all five retries, returns 429.
        let mut fixture = LoopFixture::new();
        fixture.script((0..6).map(|_| vec![MockStreamEvent::error("http://429: slow down")]));
        let handle = fixture.spawn("boom");
        // Skip all five backoffs: 2 + 5 + 10 + 60 + 120 = 197s.
        assert_retry_exhausted(handle, 200, "turn").await;
    }

    async fn retry_after_read(
        error: impl FnOnce(&std::path::Path) -> Vec<MockStreamEvent>,
    ) -> LoopFixture {
        let mut fixture = LoopFixture::new();
        let file = fixture.file("x.txt", "content");
        let failed = error(&fixture.path);
        fixture.script([
            scripted_turn([read_call("c1", &file)]),
            failed,
            reply_turn("recovered", "done"),
        ]);
        set_idle_timeout(&mut fixture.ctx, 0.1);
        let handle = fixture.spawn("read then finish");
        let result = advance_loop(handle, 5).await.unwrap();
        assert_text(&result, "recovered");
        assert_eq!(fixture.model.requests().len(), 3);
        assert_turns(&result, 2, "turn_num must exclude the retried attempt");
        fixture
    }

    /// Timeout retries preserve history and count only completed turns.
    #[tokio::test(start_paused = true)]
    async fn loop_timeout_retries_same_turn_without_losing_history() {
        retry_after_read(|_| vec![]).await;
    }

    /// Cancellation must interrupt the timeout backoff.
    #[tokio::test(start_paused = true)]
    async fn loop_timeout_backoff_observes_cancellation() {
        cancel_during_backoff(vec![], 0.1).await;
    }

    #[tokio::test]
    async fn loop_done_summary_survives_alongside_streamed_text() {
        assert_done_response("here is my full answer", "answered the question").await;
    }

    /// When the model calls `Done(summary)` without streaming any text, the
    /// summary still becomes the response (existing fallback preserved), and
    /// is also carried as the distinct summary field.
    #[tokio::test]
    async fn loop_done_summary_fallback_when_no_streamed_text() {
        assert_done_response("", "did the thing").await;
    }

    async fn assert_done_response(text: &str, summary: &str) {
        let turn = if text.is_empty() {
            finished_turn("done1", summary)
        } else {
            reply_turn(text, summary)
        };
        let result = LoopFixture::new().run("hi", [turn]).await;
        assert_text(&result, if text.is_empty() { summary } else { text });
        assert_summary(&result, summary);
    }

    #[tokio::test]
    async fn loop_bash_tool_uses_cwd() {
        let mut fixture = LoopFixture::new();
        fixture.file("marker.txt", "in-worktree");

        let result = fixture
            .finish_tools("where am i", [bash_call("c1", "pwd; ls")], "saw it")
            .await;
        let events = result.events.unwrap();
        let content = first_tool_result(&events);
        assert_contains(content, fixture.path.to_str().unwrap());
        assert_contains(content, "marker.txt");
    }

    #[tokio::test]
    async fn loop_filtered_tool_refused() {
        let mut fixture = LoopFixture::new();
        let target = fixture.path.join("must-not-exist.txt");
        fixture.script_tools([write_call("c1", &target, "nope")], "blocked");
        let filter = ["Read".to_string()];
        let result = fixture
            .run_with_opts("write", loop_opts(Some(&filter)))
            .await;
        assert!(!target.exists());
        assert_contains(first_tool_result(&result.events.unwrap()), "unknown tool");
        // Denied calls appear in history as tool results.
        fixture.assert_request_text(1, "Write");
    }

    #[tokio::test]
    async fn loop_writes_audit_jsonl() {
        let mut fixture = LoopFixture::new();
        fixture.ctx = run_context(
            Some(fixture.path.clone()),
            Some(fixture.path.join("run.jsonl")),
        );
        let target = fixture.path.join("out.txt");
        fixture
            .finish_tools("write", [write_call("c1", &target, "x")], "ok")
            .await;
        let audit = fixture.path.join("run.audit.jsonl");
        assert!(audit.exists());
        let entry: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&audit).unwrap()).unwrap();
        assert_eq!(entry["tool"], "Write");
        assert_eq!(entry["status"], "ok");
    }

    #[tokio::test]
    async fn loop_concurrent_multi_tool_in_one_turn() {
        let mut fixture = LoopFixture::new();
        let calls = [
            read_call("c1", fixture.file("a.txt", "alpha")),
            read_call("c2", fixture.file("b.txt", "beta")),
        ];
        let result = fixture.finish_tools("read both", calls, "both read").await;
        assert_text(&result, "both read");
        let events = result.events.unwrap();
        assert_tool_fields(&events, "tool_use", "id", &["c1", "c2"]);
        assert_result_contents(&events, &["alpha", "beta"]);
    }

    #[tokio::test]
    async fn loop_concurrent_mixed_tools_with_failure() {
        let mut fixture = LoopFixture::new();
        let write_file = fixture.path.join("out.txt");
        let calls = [
            read_call("r1", fixture.file("readme.txt", "before")),
            write_call("w1", &write_file, "mixed"),
            bash_call("b1", "exit 1"),
        ];
        let result = fixture.finish_tools("mix", calls, "done").await;
        assert_text(&result, "done");
        let events = result.events.unwrap();
        assert_tool_fields(&events, "tool_use", "name", &["Read", "Write", "Bash"]);
        assert_result_contents(&events, &["before", "OK", "[exit 1]"]);
        assert_eq!(
            captured_content(captured_kind(&events, "tool_result")[1]),
            "OK"
        );
        assert_tool_fields(&events, "tool_result", "tool_use_id", &["r1", "w1", "b1"]);
        assert_eq!(std::fs::read_to_string(&write_file).unwrap(), "mixed");
    }

    fn assert_result_contents(events: &[serde_json::Value], expected: &[&str]) {
        let results = captured_kind(events, "tool_result");
        assert_eq!(results.len(), expected.len());
        for (result, text) in results.iter().zip(expected) {
            assert_contains(captured_content(result), text);
        }
    }

    #[tokio::test]
    async fn loop_system_prompt_injected_as_preamble() {
        let fixture = preamble_scenario(Some("you are a harness")).await;
        for req in fixture.model.requests() {
            assert_equals(
                req.chat_history.first().map(|message| message.as_ref()),
                [&Message::system("you are a harness")],
            );
        }
    }

    #[tokio::test]
    async fn loop_no_system_preamble_injected() {
        // With no system_prompt set, the harness must not inject a preamble.
        let fixture = preamble_scenario(None).await;
        for req in fixture.model.requests() {
            assert!(
                req.system_instructions().is_none(),
                "harness must not inject preamble"
            );
            for msg in req.chat_history.iter() {
                if let Message::System { content } = msg.as_ref() {
                    panic!("harness injected system message: {content}");
                }
            }
        }
    }

    async fn preamble_scenario(prompt: Option<&str>) -> LoopFixture {
        let mut fixture = LoopFixture::new();
        fixture.ctx.params.system_prompt = prompt.map(str::to_owned);
        assert_text(&fixture.reply("hi", "ok", "done").await, "ok");
        assert!(!fixture.model.requests().is_empty());
        fixture
    }

    #[tokio::test]
    async fn reminder_writes_missing_artifact_on_second_turn() {
        let mut fixture = LoopFixture::new();
        let target = fixture.path.join("expected.md");
        fixture.artifacts(vec![target.clone()], 1);

        let turns = [
            reply_turn("here is the content", "done"),
            scripted_turn([write_call("c1", &target, "written after reminder")]),
            reply_turn("done", "done"),
        ];
        let result = fixture.run("write", turns).await;
        assert_text(&result, "done");
        assert_eq!(
            std::fs::read_to_string(&target).unwrap(),
            "written after reminder"
        );
    }

    #[tokio::test]
    async fn reminder_exhausted_still_returns_when_missing() {
        let mut fixture = LoopFixture::new();
        let target = fixture.path.join("never-written.md");
        fixture.artifacts(vec![target.clone()], 1);

        let result = fixture
            .run("write", ["first try", "still no write"].map(text_turn))
            .await;
        // Returns normally — file is still missing (Python verify_produced catches it).
        assert_text(&result, "still no write");
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn completion_nudge_then_done() {
        let mut fixture = LoopFixture::new();
        fixture.ctx.completion_nudge_budget = 1;

        let result = fixture
            .run(
                "do it",
                [
                    text_turn("thinking..."),
                    reply_turn("all done", "completed task"),
                ],
            )
            .await;
        assert_text(&result, "all done");
        assert_eq!(fixture.model.requests().len(), 2);
        let events = result.events.unwrap();
        assert!(
            events.iter().any(|e| e["type"] == "reminder"
                && e["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("call the Done tool"))),
            "completion nudge must appear in captured events"
        );
    }

    #[tokio::test]
    async fn mixed_done_with_other_tools_is_rejected() {
        let _env = crate::test_support::EnvGuard::lock();
        let mut fixture = LoopFixture::new();
        let target = fixture.path.join("out.txt");

        let turns = [
            scripted_turn([
                write_call("c1", &target, "hello"),
                done_call("done1", "mixed"),
            ]),
            scripted_turn([write_call("c2", &target, "hello")]),
            reply_turn("done", "done after fix"),
        ];
        let result = fixture.run("write", turns).await;
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "hello");
        assert_text(&result, "done");
        let events = result.events.unwrap();
        assert!(
            !captured_kind(&events, "tool_result")
                .iter()
                .any(|e| captured_id(e) == "done1"),
            "mixed-turn Done does not produce a captured tool result — the rejection is in history only"
        );
        assert!(
            !events.iter().any(|e| captured_id(e) == "c1"),
            "mixed-turn Write must not appear in captured events"
        );
    }

    #[tokio::test]
    async fn reminder_not_triggered_when_no_expected_paths() {
        let mut fixture = LoopFixture::new();
        fixture.artifacts(vec![], 0);
        let result = fixture.reply("hi", "just text", "done").await;
        assert_text(&result, "just text");
        assert_eq!(fixture.model.requests().len(), 1);
    }

    // ── native Done assessment edge cases ────────────────────────────

    use crate::stage_spec::done_check::{DoneCheck, DoneOutput, DoneVerdict};
    use std::sync::atomic::AtomicUsize;

    impl LoopFixture {
        async fn check_stage_calls(
            &mut self,
            budget: usize,
            paths: Vec<std::path::PathBuf>,
            turns: impl IntoIterator<Item = Vec<MockStreamEvent>>,
            requests: Option<usize>,
            expected_calls: usize,
            reason: &str,
        ) {
            let (mut check, calls) =
                counting_check((0..expected_calls).map(|_| DoneVerdict::Accept).collect());
            check.outputs = paths.into_iter().map(native_output).collect();
            self.assess(budget, check);
            self.run("go", turns).await;
            if let Some(count) = requests {
                self.assert_request_count(count, reason);
            }
            assert_eq!(calls.load(Ordering::SeqCst), expected_calls, "{reason}");
        }
    }

    fn native_output(path: std::path::PathBuf) -> DoneOutput {
        DoneOutput {
            key: "k".into(),
            uri: "artifact://k".into(),
            path,
        }
    }

    async fn rejected_done(
        turns: impl IntoIterator<Item = Vec<MockStreamEvent>>,
        requests: Option<usize>,
        reason: &str,
    ) {
        LoopFixture::new()
            .check_stage_calls(0, vec![], turns, requests, 1, reason)
            .await;
    }

    #[tokio::test]
    async fn mixed_done_does_not_invoke_stage_check() {
        let _env = crate::test_support::EnvGuard::lock();
        let sandbox = tempfile::tempdir().unwrap();
        let target = sandbox.path().join("w.txt");
        rejected_done(
            [
                scripted_turn([write_call("c1", &target, "x"), done_call("d1", "all done")]),
                done_turn("d2"),
            ],
            None,
            "mixed Done is not assessed",
        )
        .await;
    }

    #[tokio::test]
    async fn duplicate_done_is_rejected_before_stage_check() {
        rejected_done(
            [
                scripted_turn([done_call("d1", "all done"), done_call("d2", "all done")]),
                done_turn("solo"),
            ],
            Some(2),
            "duplicate Done must retry",
        )
        .await;
    }

    #[tokio::test]
    async fn nested_task_done_does_not_invoke_stage_check() {
        rejected_done(
            [
                scripted_turn([task_call("t1", "Scout", "look")]),
                reply_turn("found", "all done"),
                done_turn("outer"),
            ],
            None,
            "only the outer Done is assessed",
        )
        .await;
    }

    #[tokio::test]
    async fn text_only_reminds_for_required_only_and_never_calls_check() {
        let mut fixture = LoopFixture::new();
        for (paths, texts, reason) in [
            (
                vec![fixture.path.join("required.md")],
                &["a", "b"][..],
                "one artifact reminder",
            ),
            (vec![], &["a"][..], "no reminder for optional-only"),
        ] {
            fixture
                .check_stage_calls(
                    1,
                    paths,
                    texts.iter().map(|text| text_turn(text)),
                    Some(texts.len()),
                    0,
                    reason,
                )
                .await;
        }
    }

    #[tokio::test]
    async fn sibling_same_named_file_does_not_satisfy_and_nothing_is_created() {
        let mut fixture = LoopFixture::new();
        let mine = fixture.path.join("mine");
        let sibling = fixture.path.join("sibling");
        std::fs::create_dir_all(&mine).unwrap();
        std::fs::create_dir_all(&sibling).unwrap();
        std::fs::write(sibling.join("out.txt"), "other").unwrap();
        fixture.ctx.params.cwd = Some(mine.clone());
        fixture
            .check_stage_calls(
                1,
                vec![mine.join("out.txt")],
                [done_turn("d1"), done_turn("d2")],
                Some(2),
                0,
                "first Done was sent back",
            )
            .await;
        assert!(
            !mine.join("out.txt").exists(),
            "presence check creates nothing"
        );
        assert_eq!(std::fs::read_dir(&mine).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn stage_without_outputs_or_function_completes_on_first_done() {
        let mut fixture = LoopFixture::assessed(3, assessment(None));
        fixture.run("go", [done_turn("d")]).await;
        fixture.assert_request_count(1, "stage completes on first Done");
    }

    /// A single message can request at most the Task fan-out cap; the excess
    /// short-circuit instead of spawning more child loops.
    #[tokio::test]
    async fn task_calls_are_capped_per_message() {
        let mut fixture = LoopFixture::new();

        let cap = tools::max_per_message("Task").expect("Task must be capped");
        let over = cap + 1;
        let turn = scripted_turn(
            (0..over).map(|i| task_call(&format!("c{i}"), "Scout", &format!("p{i}"))),
        );
        // Each permitted Task runs a nested loop, so script enough text turns
        // for all of them plus the outer loop's wrap-up turn.
        let mut turns = vec![turn];
        turns.extend((0..over + 1).map(|_| reply_turn("ok", "done")));
        fixture.run("fan out", turns).await;

        let reqs = fixture.model.requests();
        // The outer loop's second request carries every Task result.
        let results = request_tool_results(reqs.last().unwrap());
        assert_eq!(results.len(), over, "every call must get a result");
        let rejected = results.iter().filter(|r| r.contains("at most")).count();
        assert_eq!(rejected, 1, "only the call past the cap is rejected");
    }

    /// A `task-models` entry matching the task's `kind` must swap in the
    /// model the factory builds, and nothing else about the Task call changes.
    #[tokio::test]
    async fn task_models_override_selects_the_task_model() {
        let mut fixture = LoopFixture::new();
        // The overridden model is the one that actually answers the task.
        let child = scout_model();
        let selected = task_model(&child, None, None);
        let factory: super::super::task::TaskModelFactory =
            crate::clients::agent::task_models::sync_factory(move |spec: &str| {
                assert_eq!(spec, "openai/mini", "factory receives the matched spec");
                Ok(selected.clone())
            });

        fixture.ctx.params.task_models = Some(
            super::super::task::TaskModelSelector::new(
                HashMap::from([(crate::task_kind::TaskKind::Scout, "openai/mini".to_string())]),
                factory,
            )
            .expect("a configured task-models map yields a selector"),
        );
        fixture.script_task("look around");
        fixture.finish("go").await;

        // The overridden model ran the task and its reply came back verbatim.
        assert!(
            !child.requests().is_empty(),
            "the task-models model must be the one that ran the Task"
        );
        let reqs = fixture.model.requests();
        let results = request_tool_results(reqs.last().unwrap());
        let task_result = first_matching!(results, text if text.contains("scout result") => text,
            "task result must reach the parent history");
        assert_contains(task_result, "# Scout");
    }

    use super::super::{task::TaskModel, task_models::TaskModelSelector};
    use crate::clients::{backend::Backend, compaction::ResolvedRequestContext};

    // Observe the context consumed by real render_turn auto-compaction.
    struct ContextProbe {
        provider: &'static str,
        seen: Arc<std::sync::Mutex<Vec<ResolvedRequestContext>>>,
    }

    #[async_trait::async_trait]
    impl crate::clients::backend::Backend for ContextProbe {
        async fn run(
            &self,
            _: crate::clients::backend::RunParams,
            _: InteractiveSession,
        ) -> Result<crate::clients::protocol::CompletedRun, ClientError> {
            unreachable!("compaction observer must not run a model")
        }
        fn model(&self) -> &str {
            "mock"
        }
        fn name(&self) -> &'static str {
            self.provider
        }
        fn supports_compaction(&self) -> bool {
            true
        }
        async fn compact(
            &self,
            messages: &[Message],
            context: &ResolvedRequestContext,
            _: Option<&str>,
        ) -> Result<Option<crate::clients::protocol::CompactionResult>, ClientError> {
            assert!(!messages.is_empty());
            assert_eq!(context.provider, self.provider);
            // A phase may compact repeatedly as tool turns accumulate. Keep
            // its first observation, but never merge parent/child/parent phases.
            let mut seen = self.seen.lock().unwrap();
            let attribution = context.usage_attribution.as_ref().unwrap();
            if seen.last().is_none_or(|last| {
                last.usage_attribution.as_ref().unwrap().agent_id != attribution.agent_id
            }) {
                seen.push(context.clone());
            }
            Ok(Some(crate::clients::protocol::CompactionResult {
                block: Some(crate::clients::protocol::CompactionBlock {
                    content: "summary".into(),
                    signature: "test-signature".into(),
                    encrypted_content: None,
                    tool_changes: None,
                }),
                input_tokens: Some(1),
                output_tokens: Some(1),
            }))
        }
    }

    fn task_model(
        child: &ScriptedModel,
        backend: Option<Arc<dyn Backend>>,
        max_tokens: Option<u64>,
    ) -> TaskModel {
        TaskModel {
            model: child.clone().erase(),
            backend,
            temperature: None,
            max_tokens,
            extra: None,
            preserve_reasoning: None,
        }
    }

    fn task_selector(
        kind: crate::task_kind::TaskKind,
        child: &ScriptedModel,
        backend: Option<Arc<dyn Backend>>,
        max_tokens: Option<u64>,
    ) -> Option<TaskModelSelector> {
        use super::super::task_models::{sync_factory, TaskModelSelector};
        let selected = task_model(child, backend, max_tokens);
        TaskModelSelector::new(
            HashMap::from([(kind, "test/model".into())]),
            sync_factory(move |_| Ok(selected.clone())),
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn task_child_request_context_uses_selected_backend() {
        use crate::conversation::standard::StandardConversation;
        use crate::task_kind::TaskKind;
        use std::sync::{Arc, Mutex};

        let _env = crate::test_support::EnvGuard::lock();
        struct ResetThreshold(u64);
        impl Drop for ResetThreshold {
            fn drop(&mut self) {
                crate::config::set_test_compaction_threshold_tokens(self.0);
            }
        }
        let _reset = ResetThreshold(crate::config::compaction_threshold_tokens());
        // Fresh children read the thread-local default rather than inheriting
        // the parent's per-conversation threshold.
        crate::config::set_test_compaction_threshold_tokens(0);

        // Fork ignores even an explicit mapping; unmapped Implement inherits.
        for (kind, mapped, expected) in [
            (TaskKind::Scout, true, "child"),
            (TaskKind::Implement, true, "child"),
            (TaskKind::Fork, true, "parent"),
            (TaskKind::Implement, false, "parent"),
        ] {
            let mut fixture = LoopFixture::new();
            let usage = Usage::new().input_tokens(1).output_tokens(1);
            let turn = |event| vec![event, MockStreamEvent::final_response(usage)];
            let done = || turn(done_call("done", "ok"));
            // Fork and unmapped tasks use the parent's model. Fresh children
            // need >10 completed exchanges before render_turn can compact;
            // forked children can compact after their first read turn.
            let child_turns = || {
                (0..11)
                    .map(|i| turn(read_call(&format!("read-{i}"), "/dev/null")))
                    .chain([done()])
                    .collect::<Vec<_>>()
            };
            let call = task_call("task", &kind.to_string(), "work");
            let mut parent_turns = vec![turn(call)];
            if kind == TaskKind::Fork || !mapped {
                parent_turns.extend(child_turns());
            }
            parent_turns.push(done());
            fixture.script(parent_turns);
            let child = named_mock("child", child_turns());
            let seen = Arc::new(Mutex::new(Vec::new()));
            let backend = |provider| -> Arc<dyn Backend> {
                Arc::new(ContextProbe {
                    provider,
                    seen: seen.clone(),
                })
            };
            let history = (0..11)
                .flat_map(|_| [Message::user("seed"), Message::assistant("reply")])
                .collect();
            let mut conv =
                StandardConversation::new("go", false, Some(history), Some(backend("parent")));
            conv.set_compaction_threshold_tokens(0);
            // Seed positive usage too: history alone does not trigger compaction.
            conv.record_turn("seed reply", &[], &[], Some(1), None);
            conv.set_next_prompt("go");
            fixture.ctx.params.task_models = task_selector(
                if mapped { kind } else { TaskKind::Scout },
                &child,
                Some(backend("child")),
                None,
            );
            fixture.ctx.params.prepopulated_conversation = conv.clone_box();
            fixture.ctx.prepopulated_conversation = Box::new(conv);
            fixture.run_with_opts("go", loop_opts(None)).await;
            let contexts = seen.lock().unwrap();
            assert_eq!(contexts.len(), 3, "parent, child, parent for {kind}");
            assert_eq!(contexts[0].provider, "parent");
            assert_eq!(contexts[1].provider, expected, "child context for {kind}");
            assert_eq!(contexts[2].provider, "parent");
        }
    }

    // ── max_tokens propagation tests ─────────────────────────────────

    #[tokio::test]
    async fn max_tokens_set_on_every_turn() {
        let mut fixture = LoopFixture::new();
        fixture.script_tools([read_call("c1", "/dev/null")], "done");
        fixture.run_with_opts("go", token_opts(Some(8192))).await;
        assert_request_field(&fixture.model, |r| r.max_tokens, Some(8192));
    }

    /// When `LoopOpts.max_tokens` is `None`, the `CompletionRequest`
    /// must leave `max_tokens` unset.
    #[tokio::test]
    async fn max_tokens_none_leaves_field_unset() {
        let mut fixture = LoopFixture::new();
        fixture.run("go", [reply_turn("ok", "done")]).await;
        assert_request_field(&fixture.model, |r| r.max_tokens, None);
    }

    fn scout_model() -> ScriptedModel {
        named_mock("scout", [reply_turn("scout result", "scout result")])
    }

    fn done_turn(id: &str) -> Vec<MockStreamEvent> {
        finished_turn(id, "all done")
    }

    fn assert_request_field<T: std::fmt::Debug + PartialEq>(
        model: &ScriptedModel,
        field: impl Fn(&CompletionRequest) -> T,
        expected: T,
    ) {
        for request in model.requests() {
            assert_eq!(field(&request), expected);
        }
    }

    fn token_opts(max_tokens: Option<u64>) -> LoopOpts<'static> {
        LoopOpts {
            max_tokens,
            ..loop_opts(None)
        }
    }

    async fn task_request_models(tokens: Option<u64>) -> [ScriptedModel; 2] {
        let mut fixture = LoopFixture::new();
        fixture.script_task("look");
        let child = fixture.select_scout(tokens);
        fixture.run_with_opts("go", token_opts(tokens)).await;
        [fixture.model, child]
    }

    /// When `max_tokens` is set, it propagates through the Task runner
    /// to every nested agent loop turn.
    #[tokio::test]
    async fn max_tokens_propagates_to_nested_task() {
        for model in task_request_models(Some(8192)).await {
            assert_request_field(&model, |r| r.max_tokens, Some(8192));
        }
    }

    /// Regression for nested `Task` output sharing the parent's event stream.
    ///
    /// Two independent tasks reuse raw provider call IDs (`call_0`, …), so
    /// nested loops must (a) inherit the parent's tool-output sender instead of
    /// owning a second forwarder — otherwise the two forwarders contend for a
    /// bounded stream slot — and (b) prefix their IDs with the task chain so a
    /// child result can't collide on the parent TUI's per-ID live slots.
    #[tokio::test]
    async fn nested_task_shares_stream_and_prefixes_ids() {
        crate::events::init_bus();
        let _env = crate::test_support::EnvGuard::lock();

        // Isolate the per-run subscription from parallel tests.
        let mut fixture = LoopFixture::new().identified("nested_task_shares_stream");

        let (_sub, mut bus_rx) = crate::events::subscribe_run("nested_task_shares_stream");

        // parent turn 1 delegates, child runs a Bash command (live output)
        // then finishes, parent turn 2 finishes.
        fixture.script([
            scripted_turn([task_call("t1", "Scout", "go")]),
            scripted_turn([bash_call("call_0", "echo hello-from-child")]),
            finished_turn("call_1", "child done"),
            finished_turn("t2", "parent done"),
        ]);

        tokio::time::timeout(Duration::from_secs(15), fixture.finish("go"))
            .await
            .expect("nested Task must not stall on a bounded stream");
        let events = drain_kinds(&mut bus_rx);

        // The child's live Bash output must reach the parent stream, carrying
        // the task-chain prefix rather than the raw provider id.
        let child_chunk_id = first_matching!(events, EventKind::ToolOutputChunk { id, .. } => id, "missing child output");
        assert_ne!(child_chunk_id, "call_0");
        assert!(child_chunk_id.ends_with(".call_0"), "{child_chunk_id}");

        // The matching ToolResult must use the same prefixed id so the live
        // slot and its committed block line up.
        let child_result_id = first_matching!(events,
            EventKind::ToolResult { id, name, .. } if name == "Bash" && id.ends_with("call_0") => id,
            "child Bash ToolResult must be forwarded");
        assert_eq!(child_result_id, child_chunk_id);

        // The parent's own Task result keeps its raw, unprefixed id.
        first_matching!(events, EventKind::ToolResult { id, .. } if id == "t1" => (),
            "parent ToolResult id must stay unprefixed");
    }

    /// Regression: the agent loop must never inject a `temperature` field on
    /// its own. No `LoopOpts` knob exists for it, so every request — parent
    /// loop and nested Task alike — must leave `temperature` unset.
    #[tokio::test]
    async fn temperature_is_never_set() {
        for model in task_request_models(None).await {
            assert_request_field(&model, |r| r.temperature, None);
        }
    }

    #[tokio::test]
    async fn session_chat_defers_done_but_returns_finalized_run() {
        let (_guard, mut rx) = subscribe_run("deferred-session-chat-done");
        let mut fixture = LoopFixture::new().identified("deferred-session-chat-done");
        fixture.ctx.params.defer_done = true;
        let result = fixture.reply("hello", "finished", "saved").await;
        assert_text(&result, "finished");
        assert_summary(&result, "saved");
        assert!(result.conversation.is_some());
        assert_turns(&result, 1, "single session turn");
        assert_no_done_event(&mut rx);
    }

    /// Fix 1 regression: a solo `Done` never flows through the normal
    /// tool-execution path, so the completion handler must itself emit the
    /// `tool: Done <summary>` log line and record the Done action-ledger entry
    /// in the returned history. Both are asserted here at the loop level.
    async fn run_history_loop(prefix: &str, conversation: Box<dyn Conversation>) -> CompletedRun {
        let mut fixture = LoopFixture::new().identified(prefix);
        fixture.ctx.prepopulated_conversation = conversation;
        fixture.reply("go", "finished", "implemented the fix").await
    }

    #[tokio::test]
    async fn loop_done_emits_log_and_ledger() {
        let (_log_subscription, mut log_rx) = subscribe_run("done_test");
        let result = run_history_loop("done_test", Box::new(ConversationStub::new("hi"))).await;

        // The Done summary must reach the `tool:` log line.
        let logs = drain_bus_log(&mut log_rx);
        assert_contains(logs.join("\n"), "tool: Done implemented the fix");

        // The Done action ledger must be persisted in the returned history.
        let messages = done_history(&result);
        let entries = messages.iter().filter_map(user_content).flatten();
        let ledger = entries.filter_map(ledger_text);
        let ledger = ledger.collect::<Vec<_>>().join("\n");
        assert_contains(ledger, "Done implemented the fix");
    }

    fn assert_text(run: &CompletedRun, expected: &str) {
        assert_eq!(run.text_result.as_deref(), Some(expected));
    }

    fn assert_summary(run: &CompletedRun, expected: &str) {
        assert_eq!(run.summary.as_deref(), Some(expected));
    }

    fn text_turn(text: &str) -> Vec<MockStreamEvent> {
        scripted_turn([MockStreamEvent::text(text)])
    }

    fn done_history(run: &CompletedRun) -> Vec<Message> {
        let messages = run
            .conversation
            .as_ref()
            .expect("Done run must return conversation")
            .messages();
        assert_alternating_users(&messages);
        messages
    }

    fn user_content(message: &Message) -> Option<&[UserContent]> {
        match message {
            Message::User { content } => Some(content.as_slice()),
            _ => None,
        }
    }

    fn ledger_text(content: &UserContent) -> Option<&str> {
        match content {
            UserContent::Text(text) if text.text.starts_with("[turn ") => Some(&text.text),
            _ => None,
        }
    }

    fn is_tool_result(content: &UserContent) -> bool {
        matches!(content, UserContent::ToolResult(_))
    }

    fn done_positions(messages: &[Message]) -> Vec<usize> {
        let positions: Vec<_> = messages.iter().enumerate().filter_map(|(index, message)| {
            matches!(message, Message::Assistant(msg) if msg.content.iter().any(
                |content| matches!(content, AssistantContent::ToolCall(call) if call.function.name == "Done")
            )).then_some(index)
        }).collect();
        assert!(!positions.is_empty(), "missing Done tool_use");
        positions
    }

    fn assert_alternating_users(messages: &[Message]) {
        let user = |m| user_content(m).is_some();
        assert!(!messages.windows(2).any(|p| user(&p[0]) && user(&p[1])));
    }

    /// The Done completion path must never produce two consecutive `Message::User`
    /// values in the persisted history. Anthropic and other providers reject
    /// consecutive user messages because they violate the required
    /// user/assistant alternation, and a `tool_use` must be immediately
    /// followed by a matching `tool_result` block rather than a plain text
    /// user message.
    #[tokio::test]
    async fn loop_done_persisted_history_has_no_consecutive_user_messages() {
        let conversation = crate::conversation::new_blank_conversation("hi", false, None);
        let result = run_history_loop("done_history", conversation).await;

        // Assert no consecutive user messages.
        let messages = done_history(&result);

        // The Done tool_use (assistant) must be immediately followed by a user
        // message containing a matching ToolResult.
        for index in done_positions(&messages) {
            let content = messages
                .get(index + 1)
                .and_then(user_content)
                .expect("Done tool_use needs a following User message");
            assert!(
                content.iter().any(is_tool_result),
                "missing result at {index}"
            );
        }

        // The Done tool_result and action ledger text must appear in the
        // same user message (ToolResult first, then Text — Anthropic
        // requires tool_result blocks to precede text blocks).
        let content = first_matching!(messages,
            Message::User { content } if content.iter().any(|item| ledger_text(item).is_some())
                && content.iter().any(is_tool_result) => content,
            "ledger text and Done tool_result must be merged into one user message");
        let is_text = |c: &UserContent| matches!(c, UserContent::Text(_));
        let ledger_pos = content.iter().position(is_text);
        let result_pos = content.iter().position(is_tool_result);
        assert!(result_pos < ledger_pos, "tool_result must precede ledger");
    }

    /// When the artifact-reminder budget is exhausted (zero), Done is
    /// accepted immediately even with missing artifacts. The persisted
    /// history must also avoid consecutive User messages.
    #[tokio::test]
    async fn loop_done_artifact_reminder_exhausted_no_consecutive_user_messages() {
        let mut fixture = LoopFixture::new();
        fixture.artifacts(vec![fixture.path.join("missing")], 0);
        // Guard the shipped prompt-commit invariant, not the test stub.
        fixture.ctx.prepopulated_conversation =
            crate::conversation::new_blank_conversation("hi", false, None);
        let result = fixture.reply("write", "no write", "no artifact").await;

        // No consecutive User messages.
        let messages = done_history(&result);

        // The artifact-exhausted path must not duplicate the user prompt /
        // assistant message pair in the persisted history.
        // Count how many times the Done tool_use appears.
        let done_count = done_positions(&messages).len();
        assert_eq!(done_count, 1, "artifact-exhausted Done must appear once");
    }

    // ── native done assessment ────────────────────────────────────────────

    impl LoopFixture {
        fn identified(mut self, id: &str) -> Self {
            self.ctx.params.gremlin_id = Some(id.into());
            self
        }

        fn assert_request_count(&self, expected: usize, reason: &str) {
            assert_eq!(self.model.requests().len(), expected, "{reason}");
        }

        fn assert_request_text(&self, index: usize, text: &str) {
            assert_contains(
                format!("{:?}", self.model.requests()[index].chat_history),
                text,
            );
        }

        fn script_task(&mut self, prompt: &str) {
            self.script([
                scripted_turn([task_call("t1", "Scout", prompt)]),
                finished_turn("d1", "outer done"),
            ]);
        }

        fn select_scout(&mut self, max_tokens: Option<u64>) -> ScriptedModel {
            let child = scout_model();
            self.ctx.params.task_models =
                task_selector(crate::task_kind::TaskKind::Scout, &child, None, max_tokens);
            child
        }

        fn assessed(reminder_budget: usize, check: DoneAssessment) -> Self {
            let mut fixture = Self::new();
            fixture.assess(reminder_budget, check);
            fixture
        }

        fn assess(&mut self, reminder_budget: usize, check: DoneAssessment) {
            self.ctx.params.done = Some(check);
            self.ctx.reminder_budget = reminder_budget;
            self.ctx.completion_nudge_budget = 0;
        }
    }

    fn assessment(check: Option<DoneCheck>) -> DoneAssessment {
        DoneAssessment {
            outputs: vec![],
            check,
            artifact: None,
        }
    }

    fn counting_check(verdicts: Vec<DoneVerdict>) -> (DoneAssessment, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let verdicts = std::sync::Mutex::new(verdicts.into_iter());
        let check = DoneCheck::new(move |ctx| {
            counter.fetch_add(1, Ordering::SeqCst);
            assert_eq!(ctx.summary, "all done");
            let verdict = verdicts.lock().unwrap().next().expect("verdict scripted");
            async move { verdict }
        });
        (assessment(Some(check)), calls)
    }

    async fn assessed_run(budget: usize, diagnostic: &str) -> LoopFixture {
        let mut verdicts = vec![DoneVerdict::Retry(diagnostic.into())];
        verdicts.extend((0..budget).map(|_| DoneVerdict::Accept));
        let count = verdicts.len();
        let (check, calls) = counting_check(verdicts);
        let mut fixture = LoopFixture::assessed(budget, check);
        let turns = (0..count).map(|i| done_turn(&format!("d{i}")));
        let run = fixture.run("go", turns).await;
        assert_eq!(calls.load(Ordering::SeqCst), count);
        assert_summary(&run, "all done");
        fixture
    }

    #[tokio::test]
    async fn done_check_retry_reaches_same_conversation_then_accepts() {
        let fixture = assessed_run(1, "DISTINCTIVE-DIAGNOSTIC").await;
        fixture.assert_request_count(2, "assessment retries once");
        fixture.assert_request_text(1, "DISTINCTIVE-DIAGNOSTIC");
    }

    #[tokio::test]
    async fn done_check_retry_at_zero_budget_falls_through() {
        assessed_run(0, "nope").await;
    }

    fn drain_kinds(rx: &mut ReceiverHalf<EventKind>) -> Vec<EventKind> {
        crate::test_support::drain_events(rx)
            .into_iter()
            .map(|event| event.into_kind())
            .collect()
    }

    fn assert_no_done_event(rx: &mut ReceiverHalf<EventKind>) {
        let events = drain_kinds(rx);
        assert!(events.iter().all(|e| !matches!(e, EventKind::Done { .. })));
        assert!(events
            .iter()
            .any(|e| matches!(e, EventKind::PromptRequest { .. })));
    }

    #[tokio::test]
    async fn done_check_error_fails_run_even_at_zero_budget() {
        let (check, _) = counting_check(vec![DoneVerdict::Error("boom".into())]);
        let (_subscription, mut rx) = subscribe_run("done-error-at-zero");
        let mut fixture = LoopFixture::assessed(0, check).identified("done-error-at-zero");
        fixture.script([done_turn("d1")]);
        let err = fixture.spawn("go").await.unwrap().unwrap_err();
        assert_contains(err, "boom");
        fixture.assert_request_count(1, "assessment errors stop the run");
        assert_no_done_event(&mut rx);
    }

    async fn within_deadline<T>(future: impl std::future::Future<Output = T>, reason: &str) -> T {
        tokio::time::timeout(Duration::from_secs(5), future)
            .await
            .expect(reason)
    }

    #[tokio::test]
    async fn done_check_cancellation_wins_over_pending_assessor() {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let entered = std::sync::Mutex::new(Some(entered_tx));
        let dropped = std::sync::Mutex::new(Some(dropped_tx));
        let check = DoneCheck::new(move |ctx| {
            if let Some(tx) = entered.lock().unwrap().take() {
                let _ = tx.send(ctx.cancel);
            }
            let guard = dropped.lock().unwrap().take();
            async move {
                let _guard = guard;
                std::future::pending::<DoneVerdict>().await
            }
        });
        let (_subscription, mut rx) = subscribe_run("done-cancel-while-pending");
        let mut fixture = LoopFixture::assessed(1, assessment(Some(check)))
            .identified("done-cancel-while-pending");
        fixture.script([done_turn("d1"), done_turn("d2")]);
        let cancel = CancelToken::new();
        let run = fixture.spawn_cancellable(fixture.model.clone().erase(), "go", cancel.clone());
        let signal = within_deadline(entered_rx, "assessor never entered")
            .await
            .unwrap();
        cancel.cancel();
        let result = within_deadline(run, "agent did not stop after cancellation")
            .await
            .unwrap();
        assert!(matches!(result, Err(ClientError::Cancelled)));
        assert!(signal.is_cancelled());
        assert!(within_deadline(dropped_rx, "assessor future not dropped")
            .await
            .is_err());
        assert_no_done_event(&mut rx);
        fixture.assert_request_count(1, "cancellation stops the run");
    }

    #[tokio::test]
    async fn text_only_turn_never_calls_done_check() {
        let mut fixture = LoopFixture::new();
        let required = fixture.path.join("required.md");
        let (mut check, calls) = counting_check(vec![DoneVerdict::Accept]);
        check.outputs = vec![native_output(required.clone())];
        fixture.assess(1, check);
        let run = fixture
            .run("go", ["no tools", "still no tools"].map(text_turn))
            .await;
        assert_text(&run, "still no tools");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        fixture.assert_request_text(1, "required.md");
        assert!(!required.exists());
    }
}

#[cfg(test)]
mod input_tests;
