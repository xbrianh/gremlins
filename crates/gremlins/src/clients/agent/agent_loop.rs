use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::FuturesUnordered;
use futures::StreamExt;
use rig_core::completion::message::{CallId, Origin, Reasoning, ToolCall, ToolName};
use rig_core::completion::{CompletionRequest, Message, ToolDefinition, Usage};
use rig_core::driver::DynModel;
use rig_core::error::ProviderError;
use rig_core::operation::Completion;
use tokio::sync::Semaphore;

use crate::clients::interactive::InteractiveSession;

use super::done_assess::DoneAssessment;
use super::interactive::inbox_boundary;
use super::turn_flow::{self, CompletedTurn, RunResolution};
use super::usage_fold::RequestFold;
use crate::clients::cancel::{default_classify, is_retryable, CancelToken};
use crate::clients::conversation::{Conversation, TurnRender, TurnScriptError};
use crate::clients::error::ClientError;
use crate::clients::format::{format_tool_call_parts, trunc};
#[cfg(test)]
use crate::clients::path_context::PathContext;
use crate::clients::protocol::{CompletedRun, TurnStats, UsageStats};
#[cfg(test)]
use crate::clients::tools::ToolMode;
use crate::clients::tools::{self, AgentLoopRuntime, ToolOutcome};
#[cfg(test)]
use crate::events::CorrId;
use crate::events::{EventContext, EventKind, EventRoute, ToolStatus};

pub(crate) use super::run_context::{LoopOpts, RunContext};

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

#[derive(Clone, Copy)]
struct RunEmitter {
    usage: fn(&LoopState, &CompletedTurn),
    finish: fn(&LoopState, &str, Instant),
    route: fn(&EventRoute) -> Option<&EventRoute>,
}

impl RunEmitter {
    fn publishing() -> Self {
        Self {
            usage: publish_usage,
            finish: publish_finish,
            route: |route| Some(route),
        }
    }

    fn silent() -> Self {
        Self {
            usage: |_, _| {},
            finish: |_, _, _| {},
            route: |_| None,
        }
    }

    async fn reset(self, route: &EventRoute, cancel: &CancelToken) -> Result<(), ClientError> {
        if let Some(route) = (self.route)(route) {
            super::stream_consume::emit_stream_reset(route, cancel).await?;
        }
        Ok(())
    }
}

fn publish_usage(state: &LoopState, turn: &CompletedTurn) {
    let (last_prompt_tokens, last_cached_input_tokens) = turn
        .turn_stats
        .as_ref()
        .map(|stats| (stats.prompt_tokens, stats.cached_input_tokens))
        .unwrap_or((None, None));
    state.route.emit(EventKind::TokenUsage {
        last_prompt_tokens,
        last_cached_input_tokens,
    });
}

fn publish_finish(state: &LoopState, suffix: &str, start: Instant) {
    state.emit_final(suffix);
    let usage = state.usage.local();
    state.emit_summary(
        start,
        usage.prompt_tokens,
        usage.completion_tokens,
        usage.cached_input_tokens,
        usage.cache_creation_input_tokens,
        usage.reasoning_tokens,
    );
}

/// Mutable state threaded through one agent-loop run.
pub(super) struct LoopState {
    pub(super) system_prompt: Option<String>,
    pub(super) conv: Box<dyn Conversation>,
    pub(super) transcript_start: usize,
    pub(super) transcript: Vec<Message>,
    pub(super) evidence: String,
    pub(super) turn_num: usize,
    pub(super) turn_retries: usize,
    pub(super) timeout_retries: usize,
    pub(super) timed_out: bool,
    pub(super) exhausted_turn_retries: bool,
    pub(super) stream_error: Option<ProviderError>,
    defer_done: bool,
    emitter: RunEmitter,
    pub(super) usage: RequestFold,
    pending_inbox_step: bool,
    pub(super) interactive: InteractiveSession,
    pub(super) remaining_turns: usize,
    pub(super) reminder_budget: usize,
    pub(super) completion_nudge_budget: usize,
    saved_answer: Option<String>,
    pub(super) single_turn: bool,
    /// Structured event payload id, independent of `route.corr_id` routing.
    /// A nonempty value also enables live output.
    event_payload_id: String,
    pub(super) route: EventRoute,
}

/// Result of streaming one turn's request: the accumulated assistant content
/// plus the timestamps needed for metric emission by the caller.
pub(super) struct StreamTurnOutput {
    pub(super) finish_reason: Option<rig_core::completion::FinishReason>,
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
    fn new(
        system_prompt: Option<String>,
        prompt: &str,
        compaction_task_prompt: Option<&str>,
        prepopulated_conversation: Box<dyn Conversation>,
        reminder_budget: usize,
        completion_nudge_budget: usize,
        single_turn: bool,
        interactive: InteractiveSession,
        max_turns: usize,
        preserve_reasoning_in_history: bool,
        event_payload_id: &str,
        route: EventRoute,
        emitter: RunEmitter,
    ) -> Self {
        let mut conv = prepopulated_conversation;
        // Exclude prior history and replace any previous pending prompt; the
        // current run's transcript begins with the prompt installed below.
        let transcript_start = conv.history_len();
        // Always apply the stage prompt so chat continuations (built by
        // run.rs with an empty "" initial prompt) receive the stage
        // instructions in their first user message.
        conv.install_task_prompt(compaction_task_prompt.unwrap_or(prompt));
        if compaction_task_prompt.is_some() {
            conv.set_next_prompt(prompt);
        }
        // Chat continuations are built with preserve_reasoning=false
        // hardcoded. Apply the run's actual setting here.
        conv.set_preserve_reasoning(preserve_reasoning_in_history);

        Self {
            system_prompt,
            conv,
            transcript_start,
            transcript: Vec::new(),
            evidence: String::new(),
            turn_num: 0,
            turn_retries: 0,
            timeout_retries: 0,
            timed_out: false,
            exhausted_turn_retries: false,
            stream_error: None,
            defer_done: false,
            emitter,
            usage: RequestFold::default(),
            pending_inbox_step: false,
            interactive,
            remaining_turns: max_turns,
            reminder_budget,
            completion_nudge_budget,
            saved_answer: None,
            single_turn,
            event_payload_id: event_payload_id.to_string(),
            route,
        }
    }

    pub(super) fn finish(&self, suffix: &str, start: Instant) {
        (self.emitter.finish)(self, suffix, start);
    }

    pub(super) fn done_route(&self) -> Option<&EventRoute> {
        (self.emitter.route)(&self.route).filter(|_| !self.defer_done)
    }

    pub(super) fn save_nudged_answer(&mut self, text: &str) {
        self.saved_answer = Some(text.to_owned());
    }

    pub(super) fn discard_saved_answer(&mut self) {
        self.saved_answer = None;
    }

    pub(super) fn confirms_saved_answer(&self, text: &str, calls: &[ToolCall]) -> bool {
        self.saved_answer.is_some()
            && text.trim().is_empty()
            && calls.len() == 1
            && tools::is_completion(calls[0].function.name.as_str())
    }

    pub(super) fn take_confirmable_answer(
        &mut self,
        text: &str,
        calls: &[ToolCall],
    ) -> Option<String> {
        let eligible = self.confirms_saved_answer(text, calls);
        self.saved_answer.take().filter(|_| eligible)
    }

    pub(super) fn events_enabled(&self) -> bool {
        !self.event_payload_id.is_empty()
    }

    fn hook_emit(&self, level: crate::events::LogLevel, msg: &str) {
        if self.events_enabled() {
            self.route.emit(EventKind::log_line(level, msg));
        } else {
            log::log!(log::Level::from(level), "{msg}");
        }
    }

    /// Emit an Info line to the event bus, or the logger when no payload id is set.
    pub(super) fn hook_log(&self, msg: &str) {
        self.hook_emit(crate::events::LogLevel::Info, msg);
    }

    /// Match the destination's effective level before building expensive diagnostics.
    pub(super) fn hook_debug_enabled(&self) -> bool {
        if !self.events_enabled() {
            log::log_enabled!(log::Level::Debug)
        } else {
            self.route.corr_id.run().is_none_or(|run| {
                crate::events::run_log_level(run).allows(crate::events::LogLevel::Debug)
            })
        }
    }

    /// Emit a Debug line to the event bus, or the logger when no payload id is set.
    pub(super) fn hook_debug(&self, msg: &str) {
        self.hook_emit(crate::events::LogLevel::Debug, msg);
    }

    /// Emit a visible warning, including for checks whose retry budget is exhausted.
    pub(super) fn hook_warn(&self, msg: &str) {
        self.hook_emit(crate::events::LogLevel::Warn, msg);
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn stream_turn(
        &mut self,
        model: &DynModel<Completion>,
        tool_defs: &[ToolDefinition],
        cancel: &CancelToken,
        opts: &LoopOpts<'_>,
        idle_timeout: f64,
        render: TurnRender,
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
                return Err(ClientError::Cancelled);
            }
            b = self.prepare_stream_request(model, tool_defs, opts, render, chain) => b?,
        };

        // Phase 2: launch the model stream, handling pre-stream errors and
        // retry inline (each path returns early).
        let mut usage = crate::clients::request_usage::RequestUsage::new(
            &self.route,
            self.conv.request_provider().unwrap_or_default(),
            model.id().unwrap_or_default(),
            chain,
        );
        if opts.compaction {
            usage.mark_compaction();
        }
        let response = match model.stream(builder) {
            Ok(s) => s,
            Err(e) => {
                if let Some(record) = usage.record_opt() {
                    self.usage.insert_if_absent(record);
                }
                drop(usage);
                return self
                    .handle_stream_error(e, None, cancel, opts, turn_retry_backoff)
                    .await;
            }
        };

        let response = crate::clients::request_usage::UsageStream::new(response, usage);
        let final_usage = response.observation();
        let outcome = super::stream_consume::consume_stream_events(
            self,
            response,
            cancel,
            opts,
            idle_timeout,
            timeout_retry_backoff,
            turn_retry_backoff,
        )
        .await;
        if let Some(record) = final_usage.take() {
            self.usage.insert_if_absent(record);
        }
        outcome
    }

    pub(super) async fn handle_idle_timeout(
        &mut self,
        cancel: &CancelToken,
        timeout_retry_backoff: &[f64],
    ) -> Result<StreamTurnOutcome, ClientError> {
        if self.timeout_retries < timeout_retry_backoff.len() {
            let wait = timeout_retry_backoff[self.timeout_retries];
            self.timeout_retries += 1;
            self.hook_log(&format!(
                "agent_loop: idle timeout on turn {} (attempt {}), backing off {wait}s",
                self.turn_num, self.timeout_retries
            ));
            self.hook_log(&format!("retry: idle timeout, backing off {wait}s"));
            if retry_backoff(cancel, wait).await {
                self.hook_log("agent_loop: cancelled during timeout backoff");
                self.hook_log("exit: cancelled during timeout backoff");
                return Err(ClientError::Cancelled);
            }
            return Ok(StreamTurnOutcome::RetryTimeout);
        }
        self.timed_out = true;
        Ok(StreamTurnOutcome::Break)
    }

    pub(super) async fn handle_stream_error(
        &mut self,
        error: ProviderError,
        first_token: Option<Instant>,
        cancel: &CancelToken,
        opts: &LoopOpts<'_>,
        turn_retry_backoff: &[f64],
    ) -> Result<StreamTurnOutcome, ClientError> {
        if first_token.is_some() {
            self.discard_saved_answer();
        }
        let retryable = is_retryable(&error, opts.classify_error);
        if retryable && self.turn_retries < turn_retry_backoff.len() {
            let wait = turn_retry_backoff[self.turn_retries];
            self.turn_retries += 1;
            self.hook_log(&format!(
                "agent_loop: retryable stream error on turn {} (attempt {}), backing off {wait}s: {error}",
                self.turn_num, self.turn_retries
            ));
            self.hook_log(&format!("retry: transient error, backing off {wait}s"));
            if retry_backoff(cancel, wait).await {
                self.hook_log("exit: cancelled during retry backoff");
                return Err(ClientError::Cancelled);
            }
            self.emitter.reset(&self.route, cancel).await?;
            return Ok(StreamTurnOutcome::RetryModelError);
        }
        self.exhausted_turn_retries = retryable;
        self.stream_error = Some(error);
        Ok(StreamTurnOutcome::Break)
    }

    /// Build the [`CompletionRequest`] for one model turn: assemble the request
    /// messages,
    /// and apply the caller's generation parameters.
    pub(super) async fn prepare_stream_request(
        &mut self,
        model: &DynModel<Completion>,
        tool_defs: &[ToolDefinition],
        opts: &LoopOpts<'_>,
        render: TurnRender,
        chain: &str,
    ) -> Result<CompletionRequest, ClientError> {
        let effective_system = self.system_prompt.clone().or_else(|| opts.preamble.clone());
        let mut context = crate::clients::compaction::ResolvedRequestContext {
            usage_attribution: Some(crate::clients::compaction::UsageAttribution {
                route: self.route.clone(),
                agent_id: chain.to_owned(),
            }),
            provider: self
                .conv
                .request_provider()
                .unwrap_or(opts.provider)
                .to_owned(),
            prompt_cache_key: None,
            model: model.id().unwrap_or_default().to_string(),
            system: effective_system.clone(),
            tools: tool_defs.to_vec(),
            extra: opts.extra.clone(),
            temperature: opts.temperature,
            max_tokens: opts.max_tokens,
        };
        context.resolve_prompt_cache_key(self.conv.prompt_cache_key());
        self.conv.set_request_context(context.clone());
        // Archive committed run messages before render_turn can compact them.
        // Leave the pending prompt live so operator edits are captured on commit.
        let committed = self.conv.history_len();
        self.transcript.extend(
            self.conv
                .messages_from(self.transcript_start)
                .into_iter()
                .take(committed - self.transcript_start),
        );
        self.transcript_start = committed;
        let script = self
            .conv
            .render_turn(render, effective_system)
            .await
            .map_err(|e| match e {
                TurnScriptError::TooLarge { limit, actual } => {
                    ClientError::PromptTooLarge { limit, actual }
                }
            })?;

        self.transcript.extend(script.absorbed_tool_results);
        self.transcript_start = self.conv.history_len();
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
        cancel: &CancelToken,
    ) -> Result<(), ClientError> {
        // Phase 1: collect + validate tool calls into owned jobs.
        let jobs = self.collect_tool_jobs(tool_calls);

        // Phase 2: publish each start/completion live; collect in request order.
        let outcomes = self.dispatch_tool_jobs(&jobs, tool_ctx, cancel).await?;

        // Phase 3: fold the ordered batch before incorporating queued input.
        self.record_tool_results(jobs, outcomes);

        Ok(())
    }

    /// Validate the turn's tool calls and build the owned [`ToolJob`] list.
    /// Logs each tool call and enforces the per-message Task cap by marking
    /// over-cap jobs for rejection.
    pub(super) fn collect_tool_jobs(&mut self, tool_calls: &[ToolCall]) -> Vec<ToolJob> {
        let mut jobs: Vec<ToolJob> = Vec::new();
        let mut task_count: usize = 0;
        for tc in tool_calls {
            let args_json =
                serde_json::to_string(&tc.function.arguments).unwrap_or_else(|_| "{}".into());
            let call = format_tool_call_parts(&tc.function.name, &tc.function.arguments_value());
            if !self.events_enabled() {
                self.hook_log(&format!("tool: {call}"));
            }
            jobs.push(ToolJob {
                id: tc.id.to_string(),
                name: tc.function.name.to_string(),
                args: args_json,
                call,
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

    /// Execute concurrently behind a semaphore, publishing each admitted start
    /// and individual completion. Observe failures in completion order, dropping
    /// sibling jobs immediately; restore request order only after all succeed.
    /// Cancellation and execution retirement interrupt execution and delivery.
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
        cancel: &CancelToken,
    ) -> Result<Vec<ToolOutcome>, ClientError> {
        let mut ctx = tool_ctx.clone();
        ctx.turn = self.turn_num;
        let sem = Arc::new(Semaphore::new(tools::MAX_CONCURRENT_TOOLS));
        // Borrow self.conv as &dyn Conversation so concurrent async blocks
        // can seed child task loops without needing a mutable borrow.
        let conv: &dyn Conversation = &*self.conv;
        let route = &self.route;
        let pending: FuturesUnordered<_> = jobs
            .iter()
            .enumerate()
            .map(|(index, j)| {
                let ctx = &ctx;
                let sem = sem.clone();
                async move {
                    let outcome = if let Some(msg) = &j.over_cap {
                        ToolOutcome {
                            text: msg.clone(),
                            status: ToolStatus::Rejected,
                            retained_content: None,
                        }
                    } else {
                        let _permit = sem.acquire_owned().await;
                        ctx.emit_output(&j.id, &j.name, &j.call, "").await;
                        tools::invoke_with_conversation(&j.id, &j.name, ctx, &j.args, conv).await?
                    };
                    route
                        .emit_started(EventKind::ToolResult {
                            id: format!("{}{}", ctx.id_prefix, j.id),
                            name: j.name.clone(),
                            call: j.call.clone(),
                            output: trunc(&outcome.text, tools::display_truncation(&j.name)),
                            status: outcome.status,
                        })
                        .await;
                    Ok::<_, ClientError>((index, outcome))
                }
            })
            .collect();
        let exec_fut = async move {
            let mut pending = pending;
            let mut outcomes = Vec::with_capacity(jobs.len());
            while let Some(outcome) = pending.next().await {
                outcomes.push(outcome?);
            }
            outcomes.sort_unstable_by_key(|(index, _)| *index);
            Ok::<_, ClientError>(outcomes.into_iter().map(|(_, outcome)| outcome).collect())
        };

        let outcomes = tokio::select! {
            outcomes = exec_fut => {
                outcomes?
            }
            _ = cancel.cancelled() => {
                // Esc / cancel_chat during a tool batch: drop the aggregate
                // future (cancelling pending tool futures) and unwind the
                // turn immediately. This is what lets run_chat_turn::finish
                // re-insert the chat gremlin without waiting for every tool
                // to complete.
                self.hook_log("agent_loop: cancelled mid-tool");
                self.hook_log("exit: cancelled mid-tool");
                return Err(ClientError::Cancelled);
            }
            _ = self.interactive.wait_execution_end() => {
                self.hook_log("agent_loop: execution revoked mid-tool");
                self.hook_log("exit: interactive execution revoked mid-tool");
                return Err(ClientError::Cancelled);
            }
        };

        Ok(outcomes)
    }

    /// Fold full tool results into history in request order, independent of
    /// live completion order, and roll the prompt forward.
    pub(super) fn record_tool_results(&mut self, jobs: Vec<ToolJob>, outcomes: Vec<ToolOutcome>) {
        let mut result_msgs = Vec::new();
        for (job, outcome) in jobs.into_iter().zip(outcomes) {
            self.record_evidence(&job, &outcome);
            if let Some(item) = outcome.retained_content {
                self.conv.retain_content(item);
            }
            let output = outcome.text;
            if !self.events_enabled() {
                self.hook_log(&format!("result: {}", trunc(&output, 200)));
            }
            result_msgs.push(Message::tool_result(
                CallId::from_wire(job.id.clone()),
                ToolName::new(job.name.clone()).expect("tool name must not be empty"),
                output,
            ));
        }
        // Every tool result lands in history so the results stay adjacent to
        // the assistant tool_calls message.
        self.conv.finish_turn(result_msgs);
    }

    fn record_evidence(&mut self, job: &ToolJob, outcome: &ToolOutcome) {
        if outcome.status != ToolStatus::Succeeded || outcome.text.is_empty() {
            return;
        }
        let Some(target) = tools::evidence_target(&job.name, &job.args) else {
            return;
        };
        let separator = if self.evidence.is_empty() { "" } else { "\n\n" };
        let parts = [separator, &job.name, ": ", &target, "\n", &outcome.text];
        let bytes: usize = parts.iter().map(|part| part.len()).sum();
        if bytes <= 8_000 - self.evidence.len() {
            for part in parts {
                self.evidence.push_str(part);
            }
        }
    }

    /// A step granted mid-stream runs once before stopping here again.
    async fn await_interactive_turn(&mut self, cancel: &CancelToken) -> Result<(), ClientError> {
        // Preserve a step granted while incorporating interrupted input.
        if self.interactive.input_pending() || self.interactive.inbox_paused() {
            self.discard_saved_answer();
            let step = std::mem::take(&mut self.pending_inbox_step);
            self.pending_inbox_step = inbox_boundary(
                cancel,
                &mut *self.conv,
                &mut self.interactive,
                &self.route,
                step,
            )
            .await?;
        }
        self.pending_inbox_step = false;
        Ok(())
    }

    /// Partial stream history has already been committed.
    /// Only now acknowledge the pause and accept the next operator command.
    async fn pause_interrupted_turn(&mut self, cancel: &CancelToken) -> Result<(), ClientError> {
        if self.interactive.input_pending() || self.interactive.inbox_paused() {
            self.pending_inbox_step = inbox_boundary(
                cancel,
                &mut *self.conv,
                &mut self.interactive,
                &self.route,
                std::mem::take(&mut self.pending_inbox_step),
            )
            .await?;
        }
        Ok(())
    }

    // ── summary / final helpers ───────────────────────────────

    /// Emit stage-end telemetry summary (always emitted, not gated by GREMLINS_TELEMETRY).
    pub(super) fn emit_summary(
        &self,
        loop_start: Instant,
        total_prompt: Option<u64>,
        total_completion: Option<u64>,
        total_cached: Option<u64>,
        total_cache_creation: Option<u64>,
        total_reasoning: Option<u64>,
    ) {
        let turns = self.turn_num;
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
        self.hook_log(&msg);
    }

    pub(super) fn emit_final(&self, suffix: &str) {
        let msg = format!("final: turns={} cost=not-reported{suffix}", self.turn_num);
        self.hook_log(&msg);
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn emit_turn_metrics(
        &self,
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
        self.hook_log(&msg);
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_agent_loop(
    model: DynModel<Completion>,
    prompt: &str,
    mut ctx: RunContext,
    cancel: Arc<CancelToken>,
    opts: LoopOpts<'_>,
    interactive: InteractiveSession,
) -> Result<CompletedRun, ClientError> {
    let idle_timeout = ctx.idle_timeout;
    let max_turns = crate::config::max_agent_turns();
    let mut tool_ctx = assemble_runtime(&model, &ctx, &opts);
    let tool_defs = tools::definitions_for_policy(
        &tool_ctx.policy,
        tool_ctx.command_context.background_commands.is_some(),
    );

    let done = ctx
        .params
        .done
        .clone()
        .or_else(|| DoneAssessment::from_paths(&ctx.expected_artifact_paths));
    let assess_text = done.as_ref().is_some_and(DoneAssessment::assess_text_turn);
    install_task_runner(
        &model,
        &ctx,
        &opts,
        &cancel,
        &mut tool_ctx,
        done.as_ref(),
        max_turns,
    );

    run_agent_loop_core(LoopRun {
        state: assemble_loop_state(
            prompt,
            &mut ctx,
            &opts,
            interactive,
            max_turns,
            &tool_ctx,
            RunEmitter::publishing(),
        ),
        max_turns,
        model: &model,
        tool_ctx: &tool_ctx,
        tool_defs: &tool_defs,
        cancel: &cancel,
        opts: &opts,
        idle_timeout,
        render: TurnRender::Conversation,
        stop_hooks: Some(turn_flow::run_stop_hook),
        done: done.as_ref(),
        assess_text,

        chain: "",
    })
    .await
}

#[allow(clippy::too_many_arguments)]
fn assemble_loop_state(
    prompt: &str,
    ctx: &mut RunContext,
    opts: &LoopOpts<'_>,
    interactive: InteractiveSession,
    max_turns: usize,
    tool_ctx: &AgentLoopRuntime,
    emitter: RunEmitter,
) -> LoopState {
    let mut state = LoopState::new(
        ctx.params.system_prompt.clone(),
        prompt,
        ctx.params.compaction_task_prompt.as_deref(),
        ctx.prepopulated_conversation.clone(),
        ctx.reminder_budget,
        ctx.completion_nudge_budget,
        opts.single_turn,
        interactive,
        max_turns,
        opts.preserve_reasoning_in_history,
        &tool_ctx.event_payload_id,
        tool_ctx.route.clone(),
        emitter,
    );
    state.defer_done = ctx.params.defer_done;
    state.usage = RequestFold::new(std::mem::take(&mut ctx.params.usage_history));
    state
}

#[allow(clippy::too_many_arguments)]
fn install_task_runner(
    model: &DynModel<Completion>,
    ctx: &RunContext,
    opts: &LoopOpts<'_>,
    cancel: &Arc<CancelToken>,
    tool_ctx: &mut AgentLoopRuntime,
    done: Option<&DoneAssessment>,
    max_turns: usize,
) {
    let idle_timeout = ctx.idle_timeout;
    // Keep ordinary tool events on their existing backend context. Only the Task
    // launch context needs the launcher's full URI for recursive inheritance;
    // backend event metadata may contain just a bare request-model ID.
    let mut task_ctx = tool_ctx.clone();
    task_ctx.route.context.model = ctx.params.event_model.clone();
    tool_ctx.task_fn = Some(super::task::make_task_runner(
        model.clone(),
        ctx.prepopulated_conversation
            .request_provider()
            .unwrap_or(opts.provider)
            .to_owned(),
        ctx.params.task_models.clone(),
        cancel.clone(),
        task_ctx,
        idle_timeout,
        max_turns,
        ctx.completion_nudge_budget,
        opts.temperature,
        opts.max_tokens,
        opts.extra.clone(),
        opts.preserve_reasoning_in_history,
        done.map(DoneAssessment::child),
    ));
}

fn assemble_runtime(
    model: &DynModel<Completion>,
    ctx: &RunContext,
    opts: &LoopOpts<'_>,
) -> AgentLoopRuntime {
    let cwd = ctx
        .params
        .command_context
        .as_ref()
        .and_then(|command| command.cwd.clone())
        .or_else(|| ctx.params.cwd.clone());
    let extra_env = ctx.params.extra_env.clone();
    log_runtime(cwd.as_deref(), opts);
    let sandbox = assemble_sandbox(cwd.as_deref(), ctx);
    // Payload identity also enables live output; routing uses the event route.
    let event_payload_id = ctx.params.gremlin_id.clone().unwrap_or_default();
    AgentLoopRuntime {
        max_read_tokens: ctx.prepopulated_conversation.limits().max_read_tokens,
        max_landscape_tool_tokens: ctx
            .prepopulated_conversation
            .limits()
            .max_landscape_tool_tokens,
        command_context: {
            let mut command =
                ctx.params
                    .command_context
                    .clone()
                    .unwrap_or_else(|| tools::CommandContext {
                        cwd: cwd.clone(),
                        command_streams: None,
                        background_commands: None,
                        extra_env,
                        base_env: ctx.params.base_env.clone(),
                        max_tool_output_bytes: ctx
                            .prepopulated_conversation
                            .limits()
                            .max_tool_output_bytes,
                    });
            command.max_tool_output_bytes =
                ctx.prepopulated_conversation.limits().max_tool_output_bytes;
            command
        },
        tool_hooks: ctx.params.tool_hooks.clone(),
        sandbox,
        policy: tools::ToolPolicy {
            session: ctx.params.session_access.clone(),
            mode: opts.tool_mode,
            allowed_tools: opts.tool_filter.map(<[String]>::to_vec),
        },
        task_fn: None,
        turn: 0,
        id_prefix: String::new(),
        event_payload_id: event_payload_id.clone(),
        route: EventRoute::new(
            ctx.params.output_corr_id.clone(),
            EventContext {
                model: model.id().map(str::to_owned),
                task_kind: None,
            },
        ),
        path_context: ctx.params.path_context.clone(),
    }
}

fn log_runtime(cwd: Option<&std::path::Path>, opts: &LoopOpts<'_>) {
    let cwd_display = cwd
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
    log::info!("{log_line}");

    if cwd.is_none() {
        log::info!("warning: no cwd set for worktree enforcement");
    }
}

fn assemble_sandbox(cwd: Option<&std::path::Path>, ctx: &RunContext) -> tools::SandboxMode {
    let worktree = crate::core::paths::worktree_root(cwd);
    // When the run requests allow-all, skip building the roots list entirely;
    // otherwise assemble [worktree, artifact_dir, extra_sandbox_roots…].
    if ctx.params.allow_all {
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
    }
}

/// Nested agent loop — same logic as the parent loop without final/summary
/// emissions. Stream events and turn metrics retain the Task route.
/// Used by the Task tool.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_agent_loop_nested(
    model: DynModel<Completion>,
    provider: &str,
    prompt: &str,
    system_prompt: Option<String>,
    tool_ctx: &AgentLoopRuntime,
    cancel: &CancelToken,
    task_id: &str,
    idle_timeout: f64,
    max_turns: usize,
    completion_nudge_budget: usize,
    temperature: Option<f64>,
    max_tokens: Option<u64>,
    extra: Option<serde_json::Value>,
    preserve_reasoning_in_history: bool,
    prepopulated_conversation: Box<dyn Conversation>,
    done: Option<DoneAssessment>,
) -> Result<CompletedRun, ClientError> {
    struct TaskTerminal<'a> {
        route: Option<crate::events::EventRoute>,
        cancel: &'a CancelToken,
    }
    impl TaskTerminal<'_> {
        fn finish(&mut self, outcome: crate::events::TaskOutcome) {
            if let Some(route) = self.route.take() {
                route.emit(EventKind::TaskFinished { outcome });
            }
        }
    }
    impl Drop for TaskTerminal<'_> {
        fn drop(&mut self) {
            self.finish(if self.cancel.is_cancelled() {
                crate::events::TaskOutcome::Cancelled
            } else {
                crate::events::TaskOutcome::Failed
            });
        }
    }
    let mut terminal = TaskTerminal {
        route: Some(tool_ctx.route.clone()),
        cancel,
    };
    let opts = LoopOpts {
        provider,
        extra,
        tool_filter: tool_ctx.policy.allowed_tools.as_deref(),
        tool_mode: tool_ctx.policy.mode,
        classify_error: None,
        temperature,
        max_tokens,
        preserve_reasoning_in_history,
        preamble: None,
        single_turn: false,
        compaction: false,
    };
    // child_runtime has already restricted the policy for both admission and schemas.
    let tool_defs = tools::definitions_for_policy(&tool_ctx.policy, false);
    let mut nested_tool_ctx = tool_ctx.clone();
    // Prefix tool call IDs with the task id so two tasks that reuse a
    // raw provider ID (e.g. `call_0`) don't collide on the parent TUI's per-ID
    // live slots. Model history keeps the original IDs.
    nested_tool_ctx.id_prefix = format!("{task_id}.");
    if !nested_tool_ctx.event_payload_id.is_empty() {
        nested_tool_ctx.route.emit(EventKind::info(format!(
            "task: begin (max_turns={max_turns})"
        )));
    } else {
        log::info!("task: begin (max_turns={max_turns})");
    }
    let result = run_agent_loop_core(LoopRun {
        state: LoopState::new(
            system_prompt,
            prompt,
            None,
            prepopulated_conversation,
            0,
            completion_nudge_budget,
            opts.single_turn,
            InteractiveSession::unattached(),
            max_turns,
            opts.preserve_reasoning_in_history,
            &nested_tool_ctx.event_payload_id,
            nested_tool_ctx.route.clone(),
            RunEmitter::silent(),
        ),
        max_turns,
        model: &model,
        tool_ctx: &nested_tool_ctx,
        tool_defs: &tool_defs,
        cancel,
        opts: &opts,
        idle_timeout,
        render: TurnRender::Task,
        stop_hooks: None,
        done: None,
        assess_text: done.as_ref().is_some_and(DoneAssessment::assess_text_turn),

        chain: task_id,
    })
    .await;
    if !nested_tool_ctx.event_payload_id.is_empty() {
        nested_tool_ctx.route.emit(EventKind::info("task: end"));
    } else {
        log::info!("task: end");
    }
    terminal.finish(match &result {
        Ok(_) => crate::events::TaskOutcome::Succeeded,
        Err(ClientError::Cancelled) => crate::events::TaskOutcome::Cancelled,
        _ => crate::events::TaskOutcome::Failed,
    });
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

struct LoopRun<'a, 'o> {
    state: LoopState,
    model: &'a DynModel<Completion>,
    tool_ctx: &'a AgentLoopRuntime,
    tool_defs: &'a [ToolDefinition],
    cancel: &'a CancelToken,
    opts: &'a LoopOpts<'o>,
    max_turns: usize,
    idle_timeout: f64,
    render: TurnRender,
    stop_hooks: Option<turn_flow::StopHook>,
    done: Option<&'a DoneAssessment>,
    assess_text: bool,
    chain: &'a str,
}

async fn run_agent_loop_core(run: LoopRun<'_, '_>) -> Result<CompletedRun, ClientError> {
    let LoopRun {
        mut state,
        model,
        tool_ctx,
        tool_defs,
        cancel,
        opts,
        max_turns,
        idle_timeout,
        render,
        stop_hooks,
        done,
        assess_text,
        chain,
    } = run;
    let turn_retry_backoff = state.conv.limits().turn_retry_backoff.clone();
    let timeout_retry_backoff = state.conv.limits().timeout_retry_backoff.clone();
    let loop_start = Instant::now();
    let resolution = RunResolution {
        tool_ctx,
        cancel,
        stop_hooks,
        done,
        assess_text,
        loop_start,
    };
    if let Some(run) = drive_turns(
        &mut state,
        TurnDriver {
            model,
            tool_defs,
            opts,
            idle_timeout,
            render,
            chain,
            turn_retry_backoff: &turn_retry_backoff,
            timeout_retry_backoff: &timeout_retry_backoff,
        },
        &resolution,
    )
    .await?
    {
        return Ok(run);
    }

    let suffix = if state.timed_out {
        " (timeout)"
    } else if state.stream_error.is_some() {
        " (stream-error)"
    } else {
        ""
    };
    state.finish(suffix, loop_start);

    classify_exit(&mut state, opts, max_turns, turn_retry_backoff.len())
}

struct TurnDriver<'a, 'o> {
    model: &'a DynModel<Completion>,
    tool_defs: &'a [ToolDefinition],
    opts: &'a LoopOpts<'o>,
    idle_timeout: f64,
    render: TurnRender,
    chain: &'a str,
    turn_retry_backoff: &'a [f64],
    timeout_retry_backoff: &'a [f64],
}

async fn drive_turns(
    state: &mut LoopState,
    driver: TurnDriver<'_, '_>,
    resolution: &RunResolution<'_>,
) -> Result<Option<CompletedRun>, ClientError> {
    let cancel = resolution.cancel;
    while state.remaining_turns > 0 {
        if cancel.is_cancelled() {
            log::info!("agent_loop: cancelled before turn");
            state.hook_log("exit: cancelled before turn");
            return Err(ClientError::Cancelled);
        }

        state.await_interactive_turn(cancel).await?;

        // Snapshot before request construction so TTFT includes connection /
        // queue latency, not just server-side time-to-first-token.
        let turn_start = Instant::now();

        let outcome = driver.stream_attempt(state, cancel).await?;
        let out = match outcome {
            StreamTurnOutcome::Interrupted {
                text,
                reasoning_items,
            } => {
                handle_interrupted_stream(state, text, &reasoning_items, cancel).await?;
                continue;
            }
            StreamTurnOutcome::RetryModelError => continue,
            StreamTurnOutcome::RetryTimeout => continue,
            StreamTurnOutcome::Break => break,
            StreamTurnOutcome::Output(out) => *out,
        };
        if let Some(run) = complete_turn(state, out, turn_start, resolution).await? {
            return Ok(Some(run));
        }
    }

    Ok(None)
}

impl TurnDriver<'_, '_> {
    async fn stream_attempt(
        &self,
        state: &mut LoopState,
        cancel: &CancelToken,
    ) -> Result<StreamTurnOutcome, ClientError> {
        state
            .stream_turn(
                self.model,
                self.tool_defs,
                cancel,
                self.opts,
                self.idle_timeout,
                self.render,
                self.chain,
                self.turn_retry_backoff,
                self.timeout_retry_backoff,
            )
            .await
    }
}

async fn handle_interrupted_stream(
    state: &mut LoopState,
    text: String,
    reasoning_items: &[Reasoning],
    cancel: &CancelToken,
) -> Result<(), ClientError> {
    state.discard_saved_answer();
    state.hook_log("agent_loop: paused mid-stream");
    state.hook_log("pause: entering interactive mode (mid-stream)");
    state
        .conv
        .record_interrupted_response(text, reasoning_items);
    state.pause_interrupted_turn(cancel).await
}

fn classify_exit(
    state: &mut LoopState,
    opts: &LoopOpts<'_>,
    max_turns: usize,
    turn_retry_attempts: usize,
) -> Result<CompletedRun, ClientError> {
    if state.timed_out {
        state.hook_log("agent_loop: exit (stream idle timeout)");
        state.hook_log("exit: stream idle timeout");
        if state.timeout_retries > 0 {
            state.hook_warn("agent_loop: exhausted turn-level timeout retries, giving up");
            state.hook_log("exit: exhausted turn-level timeout retries");
            return Err(ClientError::RetryExhausted {
                message: "exhausted turn-level timeout retries".into(),
            });
        }
        return Err(ClientError::Timeout {
            message: "stream idle timeout".into(),
        });
    }
    if let Some(err) = state.stream_error.take() {
        state.hook_log("agent_loop: exit (stream error)");
        state.hook_log("exit: stream error");
        if state.exhausted_turn_retries {
            state.hook_warn(&format!(
                "agent_loop: exhausted turn-level retries ({} attempts), giving up: {err}",
                turn_retry_attempts + 1,
            ));
            state.hook_log("exit: exhausted turn-level retries");
            return Err(ClientError::RetryExhausted {
                message: format!(
                    "exhausted turn-level retries ({} attempts): {err}",
                    turn_retry_attempts + 1,
                ),
            });
        }
        let classify = opts.classify_error.unwrap_or(default_classify);
        return Err(classify(err));
    }
    log::info!("agent_loop: exit (exceeded max turns)");
    state.hook_log(&format!("exit: exceeded max turns ({max_turns})"));
    Err(ClientError::Runtime {
        message: format!("exceeded max turns ({max_turns})"),
    })
}

fn completed_turn(out: StreamTurnOutput, turn_num: usize, turn_start: Instant) -> CompletedTurn {
    let StreamTurnOutput {
        finish_reason,
        text,
        reasoning,
        reasoning_items,
        tool_calls,
        turn_usage,
        first_token,
        last_token,
        origin: _,
    } = out;

    log::debug!(
        "turn complete: turn={} text_len={} reasoning_len={} tool_calls={}",
        turn_num,
        text.len(),
        reasoning.len(),
        tool_calls.len(),
    );

    CompletedTurn {
        finish_reason,
        turn_stats: turn_stats(turn_num, turn_usage.as_ref()),
        text,
        reasoning,
        reasoning_items,
        tool_calls,
        first_token,
        last_token,
        turn_start,
        turn_usage,
    }
}

async fn complete_turn(
    state: &mut LoopState,
    out: StreamTurnOutput,
    turn_start: Instant,
    resolution: &RunResolution<'_>,
) -> Result<Option<CompletedRun>, ClientError> {
    let RunResolution {
        tool_ctx, cancel, ..
    } = *resolution;
    let origin = out.origin.clone();
    let mut turn = completed_turn(out, state.turn_num, turn_start);
    state.conv.observe_prompt_tokens(
        turn.turn_usage
            .as_ref()
            .and_then(|usage| usage.input_tokens),
    );
    let totals = state.usage.local();

    (state.emitter.usage)(state, &turn);

    emit_turn_stats(state.turn_num, turn.turn_stats.as_ref(), &totals);

    turn_flow::emit_turn_artifacts(state, &turn, cancel).await?;

    state.turn_num += 1;
    state.remaining_turns -= 1;
    state.turn_retries = 0;
    state.timeout_retries = 0;

    match turn_flow::handle_done_decision(state, &turn, resolution).await? {
        DoneDecision::Accepted(run) => return Ok(Some(*run)),
        DoneDecision::RetryNeeded => return Ok(None),
        DoneDecision::NotDone => {}
    }

    // Done handled — filter it out before execution.
    turn.tool_calls
        .retain(|tc| !tools::is_completion(tc.function.name.as_str()));

    if turn.tool_calls.is_empty() {
        match turn_flow::handle_empty_turn(state, &turn, resolution).await? {
            EmptyTurnAction::ContinueLoop => return Ok(None),
            EmptyTurnAction::ReturnRun(run) => return Ok(Some(*run)),
        }
    }

    turn_flow::commit_turn_to_history(
        state,
        &turn.text,
        &turn.reasoning_items,
        &turn.tool_calls,
        turn.turn_usage.as_ref().and_then(|u| u.input_tokens),
        origin,
    );

    state
        .execute_tools(&turn.tool_calls, tool_ctx, cancel)
        .await?;
    Ok(None)
}

/// Emit a structured per-turn token/cache log line for every completed turn.
///
/// This is always logged regardless of the telemetry gate; timing and output
/// byte-ratio extras live in [`LoopState::emit_turn_metrics`] in this module.
fn emit_turn_stats(turn: usize, stats: Option<&TurnStats>, totals: &UsageStats) {
    let payload = serde_json::json!({
        "type": "turn_stats",
        "turn": turn,
        "stats": stats,
        "totals": totals,
    });
    log::info!("{payload}");
}

#[cfg(test)]
pub(crate) fn loop_opts(filter: Option<&[String]>) -> LoopOpts<'_> {
    LoopOpts {
        provider: "",
        extra: None,
        tool_filter: filter,
        tool_mode: ToolMode::Full,
        classify_error: None,
        temperature: None,
        max_tokens: None,
        preserve_reasoning_in_history: false,
        preamble: None,
        single_turn: false,
        compaction: false,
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
pub(crate) fn test_ctx(cwd: Option<std::path::PathBuf>) -> RunContext {
    use crate::clients::tools::CommandStreams;
    use crate::executor::state::temporary_tool_streams;

    let conv: Box<dyn crate::clients::conversation::Conversation> =
        Box::new(crate::clients::conversation::ConversationStub::new("hi"));
    RunContext {
        params: crate::clients::backend::RunParams {
            prompt: "hi".into(),
            label: "t".into(),
            model: Some("mock".into()),
            cwd: cwd.clone(),
            idle_timeout: Some(0.05),
            command_context: Some(tools::CommandContext {
                cwd,
                base_env: None,
                extra_env: None,
                command_streams: Some(CommandStreams::new(temporary_tool_streams())),
                background_commands: None,
                max_tool_output_bytes: 0,
            }),
            prepopulated_conversation: conv.clone(),
            ..crate::clients::backend::RunParams::empty(CorrId::new().with_run("agent-loop-test"))
        },
        idle_timeout: 0.05,
        expected_artifact_paths: vec![],
        reminder_budget: 0,
        completion_nudge_budget: 0,
        prepopulated_conversation: conv,
    }
}

#[cfg(test)]
pub(crate) fn test_tool_ctx() -> crate::clients::tools::AgentLoopRuntime {
    use crate::clients::tools::CommandStreams;
    use crate::executor::state::temporary_tool_streams;

    crate::clients::tools::AgentLoopRuntime {
        max_read_tokens: crate::config::RunLimits::default().max_read_tokens,
        max_landscape_tool_tokens: crate::config::RunLimits::default().max_landscape_tool_tokens,
        command_context: tools::CommandContext {
            cwd: None,
            command_streams: Some(CommandStreams::new(temporary_tool_streams())),
            background_commands: None,
            extra_env: None,
            base_env: None,
            max_tool_output_bytes: crate::config::RunLimits::default().max_tool_output_bytes,
        },
        tool_hooks: None,
        sandbox: crate::clients::tools::SandboxMode::Roots(vec![]),
        policy: crate::clients::tools::ToolPolicy {
            allowed_tools: None,
            ..Default::default()
        },
        task_fn: None,
        turn: 0,
        id_prefix: String::new(),
        event_payload_id: String::new(),
        route: EventRoute::new(
            CorrId::new().with_run("agent-loop-tool-test"),
            EventContext::default(),
        ),
        path_context: PathContext::default(),
    }
}

#[cfg(test)]
mod accounting_tests;

#[cfg(test)]
mod interrupted_tests;

#[cfg(test)]
mod stream_log_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clients::agent::scripted::{
        bash_call, done_call, finished_turn, named_mock, read_call, reply_turn,
        request_tool_results, scripted_turn, task_call, task_selector, write_call, ContextProbe,
        LoopFixture, PendingTransport, Scripted, ScriptedModel,
    };
    use crate::clients::conversation::ConversationStub;
    use crate::clients::format::{assistant_tool_message, key_arg};
    use crate::clients::interactive::InteractiveSessionFactory;
    use crate::conversation::new_blank_conversation;
    use http::StatusCode;
    use rig_core::completion::message::AssistantContent;
    use rig_core::completion::message::{Reasoning, ToolFunction, UserContent};
    use rig_core::operation::Completion;
    use rig_core::test_utils::MockStreamEvent;
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::events::{subscribe_run, ReceiverHalf, Recv};

    use crate::test_support::{assert_contains, drain_events, within, ToolProcess};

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

    fn tool_results(events: &[EventKind]) -> Vec<(&str, &str, &str)> {
        events
            .iter()
            .filter_map(|event| match event {
                EventKind::ToolResult {
                    id, name, output, ..
                } => Some((id.as_str(), name.as_str(), output.as_str())),
                _ => None,
            })
            .collect()
    }

    fn first_tool_result(events: &[EventKind]) -> &str {
        tool_results(events)[0].2
    }

    pub(super) use crate::clients::agent::scripted::run_test_loop;

    use crate::test_support::drain_log_lines as drain_bus_log;

    #[tokio::test]
    async fn normal_builder_installs_resolved_context_and_appends_prompt_once() {
        use crate::conversation::standard::StandardConversation;
        let model: DynModel<Completion> = rig_core::providers::anthropic::Anthropic::new("offline")
            .completion("effective-model")
            .into();
        let conv = StandardConversation::new(
            "stale",
            false,
            Some(vec![Message::user("history")]),
            None,
            crate::config::RunLimits::default(),
        );
        let mut state = LoopState::new(
            Some("system".into()),
            "pending",
            None,
            Box::new(conv),
            0,
            0,
            false,
            InteractiveSession::unattached(),
            1,
            false,
            "context-test",
            EventRoute::new(
                CorrId::new().with_run("context-test"),
                EventContext::default(),
            ),
            RunEmitter::silent(),
        );
        assert_eq!(state.transcript_start, 1);
        assert_eq!(
            state.conv.messages_from(state.transcript_start),
            vec![Message::user("pending")]
        );
        state.route.context = EventContext {
            model: Some("effective-model".into()),
            task_kind: Some("Implement".into()),
        };
        let mut opts = loop_opts(None);
        opts.extra = Some(serde_json::json!({"thinking": {"type": "adaptive"}}));
        opts.temperature = Some(0.5);
        opts.max_tokens = Some(1024);
        let request = state
            .prepare_stream_request(&model, &[], &opts, TurnRender::Conversation, "context-test")
            .await
            .unwrap();
        let context = state.conv.request_context().expect("resolved context");
        let attribution = context.usage_attribution.as_ref().unwrap();
        assert_eq!(attribution.route.corr_id, state.route.corr_id);
        // Validate compaction attribution plumbing here, not the event-emission path.
        assert_eq!(attribution.route.context, state.route.context);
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
    fn key_arg_picks_known_fields() {
        for (key, value) in [("file_path", "/tmp/x.py"), ("command", "echo hi")] {
            assert_eq!(
                key_arg(&serde_json::json!({key: value})),
                Some((key, value))
            );
        }
        assert_eq!(key_arg(&serde_json::json!({})), None);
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

    fn assert_title(extras: serde_json::Value, expected: &str) {
        let tool = expected.split('(').next().unwrap();
        assert_eq!(formatted_title(tool, extras), expected);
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

    #[test]
    fn format_tool_call_parts_read_with_offset_limit() {
        let args = json!({"offset": 100, "limit": 50});
        assert_title(
            args,
            "Read(file_path=\"src/main.rs\", offset=100, limit=50)",
        );
    }

    #[test]
    fn format_tool_call_parts_read_zero_secondaries_omitted() {
        let args = json!({"offset": 0, "limit": 0});
        assert_title(args, "Read(file_path=\"src/main.rs\")");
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
        for (length, expected_summary) in [
            (150, "x".repeat(150)),
            (300, format!("{}...", "x".repeat(200))),
        ] {
            assert_title(
                json!({"summary": "x".repeat(length)}),
                &format!("Done(summary={expected_summary:?})"),
            );
        }
    }

    #[test]
    fn format_tool_call_parts_exact_formatting() {
        let long_glob = "y".repeat(150);
        for (args, expected) in [
            (
                json!({"command": "make test", "timeout": 60}),
                "Bash(command=\"make test\", timeout=60)".to_string(),
            ),
            (
                json!({"path": "src/"}),
                "Glob(pattern=\"**/*.rs\", path=\"src/\")".to_string(),
            ),
            (
                json!({"url": "https://x.com", "timeout": 60}),
                "WebSearch(url=\"https://x.com\", timeout=60)".to_string(),
            ),
            (
                json!({"glob": &long_glob}),
                format!("Grep(pattern=\"fn run\", glob={long_glob:?})"),
            ),
            (
                json!({"url": "https://x.com"}),
                "UnknownTool(url=\"https://x.com\")".to_string(),
            ),
        ] {
            assert_title(args, &expected);
        }
    }

    #[test]
    fn key_arg_includes_summary() {
        // summary is lower priority than file_path, command, pattern.
        let summary = json!({"summary": "Completed task"});
        let file = json!({"file_path": "/tmp/x", "summary": "ignored"});
        for (args, expected) in [
            (summary, Some(("summary", "Completed task"))),
            (file, Some(("file_path", "/tmp/x"))),
        ] {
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
            within(1, "cancelled waiter must wake", handle)
                .await
                .unwrap();
        }
        assert!(token.is_cancelled());
    }

    #[tokio::test]
    async fn oversized_prompt_fails_hard_before_any_request() {
        let mut ctx = test_ctx(None);
        ctx.prepopulated_conversation =
            Box::new(crate::conversation::standard::StandardConversation::new(
                "",
                false,
                None,
                None,
                crate::config::RunLimits {
                    max_prompt_bytes: 16,
                    ..crate::config::RunLimits::default()
                },
            ));
        let inner = Scripted::new([vec![MockStreamEvent::text("should not run")]]);
        let model = inner.clone().erase("oversized-prompt");
        let prompt = "x".repeat(10_000);

        let result = run_test_loop(model, &prompt, ctx).await;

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

    #[tokio::test]
    async fn completed_turns_exhaust_max_turns_without_tool_execution() {
        let mut env = crate::test_support::EnvGuard::lock();
        env.set("GREMLINS_AGENT_MAX_TURNS", "3");
        for (name, events) in [
            (
                "mixed-done",
                scripted_turn([
                    write_call("write", "output.txt", "content"),
                    done_call("done", "finished"),
                ]),
            ),
            (
                "reasoning-only",
                scripted_turn([MockStreamEvent::reasoning("still thinking")]),
            ),
        ] {
            let script = Scripted::new([events.clone(), events.clone(), events]);
            let model = script.clone().erase(name);
            let mut fixture = LoopFixture::new();
            fixture.conversation(new_blank_conversation("go", false, None));
            let result = fixture
                .execute(model, "go", CancelToken::new(), loop_opts(None))
                .await;
            assert!(
                matches!(result, Err(ClientError::Runtime { ref message }) if message == "exceeded max turns (3)"),
                "{name}: {result:?}"
            );
            assert_eq!(script.requests().len(), 3, "{name}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn loop_idle_timeout_without_retries_returns_timeout() {
        let mut fixture = LoopFixture::new();
        fixture.idle_timeout(0.05);
        fixture.conversation(Box::new(ConversationStub::new("hi").with_limits(
            crate::config::RunLimits {
                timeout_retry_backoff: vec![],
                ..Default::default()
            },
        )));
        let model = rig_core::driver::Model::new(
            rig_core::test_utils::MockScript::default(),
            PendingTransport,
        )
        .erase();
        let result = fixture
            .execute(model, "hi", CancelToken::new(), loop_opts(None))
            .await;
        assert!(
            matches!(result, Err(ClientError::Timeout { .. })),
            "{result:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn loop_idle_timeout_exhausts_timeout_retries() {
        let mut fixture = LoopFixture::new();
        fixture.idle_timeout(0.05);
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
    async fn loop_mid_tool_cancel_returns_cancelled_without_waiting_for_tool() {
        let fixture = LoopFixture::new();
        let process = ToolProcess::new(&fixture.path);

        let model = Scripted::new([scripted_turn([MockStreamEvent::tool_call(
            "c1",
            "Bash",
            serde_json::json!({
                "command": process.command(),
                "timeout": 3600
            }),
        )])])
        .erase("mid-tool-cancel");
        let cancel = CancelToken::new();
        let handle = fixture.spawn_cancellable(model, "go", cancel.clone());

        // Wait until the Bash child has started so the loop is in Phase 2.
        let pid = process.started().await;

        cancel.cancel();

        // Cancellation must not wait for the 3600s tool future.
        let result = within(5, "cancel must unblock the agent loop promptly", handle)
            .await
            .unwrap();
        assert_cancelled(result, "expected Cancelled");

        // Dropping the pending tool futures must kill and reap the Bash child.
        process.assert_reaped(pid).await;
    }

    #[track_caller]
    fn assert_file(path: &std::path::Path, expected: &str) {
        assert_eq!(std::fs::read_to_string(path).unwrap(), expected);
    }

    #[track_caller]
    fn assert_cancelled(result: Result<CompletedRun, ClientError>, reason: &str) {
        assert!(
            matches!(result, Err(ClientError::Cancelled)),
            "{reason}: {result:?}"
        );
    }

    fn reasoning_text(content: &AssistantContent) -> Option<&str> {
        match content {
            AssistantContent::Reasoning(r) => Some(&r.text),
            AssistantContent::Text(t) if t.text == "thinking" => Some(&t.text),
            _ => None,
        }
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
        let _result = fixture.run_with_opts("read then finish", opts).await;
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

    /// Stream-open errors must retry in place, distinct from mid-stream failures.
    #[tokio::test(start_paused = true)]
    async fn loop_immediate_stream_error_retries_same_turn() {
        let fixture = LoopFixture::new();
        let transport = Scripted::new([finished_turn("done1", "done")]);
        let requests = transport.clone();
        let model = rig_core::driver::Model::new(
            super::super::scripted::ReportedFailureWire::failing_once(Arc::new(AtomicBool::new(
                true,
            ))),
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
    async fn loop_401_wrapped_concurrency_error_retries_once() {
        use crate::clients::agent::scripted::Step;

        let run = format!("wrapped-concurrency-{}", uuid::Uuid::new_v4());
        let (_subscription, mut rx) = subscribe_run(&run);
        let fixture = LoopFixture::new().identified(&run);
        let body = json!({
            "error": {
                "code": null,
                "message": "authentication failed (status=503): {\"error\":\"Too many concurrent requests\"}",
                "type": "authentication_error"
            }
        });
        let transport = Scripted::steps([
            vec![Step::HttpError {
                status: StatusCode::UNAUTHORIZED,
                body: body.to_string(),
            }],
            vec![Step::Events(finished_turn("done1", "done"))],
        ]);
        let model = transport.clone().erase("wrapped-concurrency");
        let handle = fixture.spawn_cancellable(model, "finish", CancelToken::new());
        let result = advance_loop(handle, 3).await.unwrap();

        assert_text(&result, "done");
        assert_turns(&result, 1, "the failed request must not consume a turn");
        assert_eq!(transport.requests().len(), 2);
        let lines = drain_bus_log(&mut rx);
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("retry: transient error"))
                .count(),
            1,
            "expected exactly one transient retry: {lines:?}"
        );
    }

    #[tokio::test]
    async fn agent_logs_omit_stage_and_model_prefixes() {
        let run = format!("prefix-cleanup-{}", uuid::Uuid::new_v4());
        let (_subscription, mut rx) = subscribe_run(&run);
        let mut fixture = LoopFixture::new();
        fixture.model = ScriptedModel::from_turns("m1", [reply_turn("hello", "done")]);
        fixture.configure(|ctx| {
            ctx.params.label = "impl".into();
            ctx.params.model = Some("m1".into());
            ctx.params.gremlin_id = Some(run.clone());
            ctx.params.output_corr_id = CorrId::new().with_run(&run);
        });
        let result = fixture.finish("finish").await;
        assert_text(&result, "hello");
        let mut lines = Vec::new();
        let mut saw_text = false;
        for event in drain_events(&mut rx) {
            if let EventKind::StreamChunk { text } = event.kind() {
                assert_eq!(event.corr_id(), &CorrId::new().with_run(&run));
                assert_eq!(event.context().model.as_deref(), Some("m1"));
                assert_eq!(event.context().task_kind, None);
                saw_text |= text == "hello";
            }
            if let EventKind::LogLine { line, .. } = event.kind() {
                assert_eq!(event.context().model.as_deref(), Some("m1"));
                lines.push(line.clone());
            }
        }
        assert!(saw_text, "assistant prose must reach the stream");
        assert!(!lines.is_empty(), "tool and lifecycle logs must remain");
    }

    #[tokio::test]
    async fn launcher_unknown_model_uri_stays_absent_for_task_children() {
        let run = format!("unknown-model-uri-{}", uuid::Uuid::new_v4());
        let (_subscription, mut rx) = subscribe_run(&run);
        let mut fixture = LoopFixture::new().identified(&run);
        fixture.configure(|ctx| {
            ctx.params.event_model = None;
            ctx.params.output_corr_id = CorrId::new().with_run(&run);
        });
        fixture.model = ScriptedModel::from_turns(
            "bare-backend-id-must-not-leak",
            [
                scripted_turn([task_call("child", "Scout", "inspect")]),
                scripted_turn([task_call("grandchild", "Implement", "inspect deeper")]),
                finished_turn("grandchild-done", "grandchild finished"),
                finished_turn("child-done", "child finished"),
                finished_turn("parent-done", "parent finished"),
            ],
        );
        fixture.finish("go").await;
        assert_eq!(fixture.model.requests().len(), 5);
        let events = drain_events(&mut rx);
        assert!(!events.is_empty());
        let mut task_ids = std::collections::HashSet::new();
        let mut saw_parent = false;
        let mut terminal_count = 0;
        for event in events {
            if let Some(task) = event.corr_id().task() {
                assert_eq!(event.context().model, None, "{event:?}");
                task_ids.insert(task.to_owned());
            } else {
                assert_eq!(
                    event.context().model.as_deref(),
                    Some("bare-backend-id-must-not-leak"),
                    "{event:?}"
                );
                saw_parent = true;
            }
            terminal_count += usize::from(matches!(event.kind(), EventKind::TaskFinished { .. }));
        }
        assert!(saw_parent);
        assert_eq!(
            task_ids.len(),
            2,
            "child and grandchild must both emit events"
        );
        assert_eq!(terminal_count, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn top_level_context_and_route_survive_stream_retry_and_target_change() {
        use rig_core::test_utils::MockStreamEvent as E;

        let run = format!("native-route-{}", uuid::Uuid::new_v4());
        let route = CorrId::new()
            .with_run(&run)
            .with_stage("implement")
            .with_stage_run_id("invocation-execution");
        let (_subscription, mut rx) = subscribe_run(&run);
        let (mut sessions, _) = InteractiveSessionFactory::new();
        let current_target = sessions.next_session_for_stage("current", None);
        assert_ne!(
            current_target.snapshot().stage_run_id(),
            route.stage_run_id()
        );
        // Headless producers are independent of whichever interactive target is current.
        let mut fixture = LoopFixture::new();
        let file = fixture.file("route.txt", "route fixture contents");
        let cwd = fixture.path.clone();
        fixture.configure(|ctx| *ctx = test_ctx(Some(cwd)));
        fixture.model = ScriptedModel::from_turns(
            "actual-request-model",
            [
                vec![E::text("before retry"), E::error("http://429: slow down")],
                scripted_turn([E::text("after retry"), read_call("read-route", &file)]),
                reply_turn("after retry", "done"),
            ],
        );
        let expected_context = EventContext {
            model: Some("actual-request-model".to_string()),
            task_kind: None,
        };
        fixture.configure(|ctx| {
            ctx.params.gremlin_id = Some(run);
            ctx.params.output_corr_id = route.clone();
            assert_eq!(ctx.params.clone().output_corr_id, route.clone());
        });
        let handle = fixture.spawn("finish");
        let mut saw_retry = false;
        while !saw_retry {
            let Recv::Event(event) = rx.recv().await else {
                panic!("expected invocation output envelope");
            };
            assert_eq!(event.corr_id(), &route);
            assert_eq!(event.context(), &expected_context, "{event:?}");
            saw_retry =
                matches!(event.kind(), EventKind::LogLine { line, .. } if line.contains("retry:"));
        }
        let successor = sessions.next_session_for_stage("successor", None);
        assert_ne!(successor.snapshot().stage_run_id(), route.stage_run_id());
        assert_text(&advance_loop(handle, 3).await.unwrap(), "after retry");
        assert_eq!(fixture.model.requests().len(), 3);
        let mut saw_usage = false;
        let mut saw_stream_chunk = false;
        let mut saw_tool_output = false;
        let mut saw_turn_complete = false;
        let mut saw_model_call_usage = false;
        for event in drain_events(&mut rx) {
            assert_eq!(event.corr_id(), &route);
            assert_eq!(event.context(), &expected_context, "{event:?}");
            saw_usage |= matches!(event.kind(), EventKind::TokenUsage { .. });
            saw_stream_chunk |= matches!(event.kind(), EventKind::StreamChunk { text } if text.contains("after retry"));
            saw_tool_output |= matches!(event.kind(),
                EventKind::ToolResult { name, output, .. }
                    if name == "Read" && output.contains("route fixture contents"));
            saw_turn_complete |= matches!(event.kind(), EventKind::TurnComplete { text, .. } if text.contains("after retry"));
            saw_model_call_usage |= matches!(event.kind(), EventKind::ModelCallUsage { .. });
        }
        assert!(saw_usage, "late usage must retain the invocation route");
        assert!(saw_stream_chunk, "missing retried StreamChunk");
        assert!(saw_tool_output, "missing successful Read ToolResult");
        assert!(saw_turn_complete, "missing retried TurnComplete");
        assert!(saw_model_call_usage, "missing late ModelCallUsage");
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
        fixture.baseline(&run);
        let completed = fixture.finish("finish").await;
        assert_text(&completed, "final prose");
        assert_summary(&completed, "separate summary");
        let local = completed.token_usage.unwrap();
        assert_eq!(local.turns, 1);
        assert_equals(
            usage_tokens(&local),
            [Some(100), Some(20), Some(30), Some(40), Some(5)],
        );
        assert_baseline_events(&mut rx, &local);
    }

    fn assert_baseline_events(rx: &mut ReceiverHalf<EventKind>, local: &UsageStats) {
        let mut seen = [false; 3];
        for event in drain_events(rx) {
            let usage = match event.kind() {
                EventKind::Done { text, summary } => {
                    assert_eq!(text, "final prose");
                    assert_eq!(summary, "separate summary");
                    seen[0] = true;
                    continue;
                }
                EventKind::TurnComplete { totals, .. } => {
                    seen[1] = true;
                    totals.as_ref().unwrap()
                }
                EventKind::TokenUsage {
                    last_prompt_tokens,
                    last_cached_input_tokens,
                    ..
                } => {
                    assert_eq!(*last_prompt_tokens, local.prompt_tokens);
                    assert_eq!(*last_cached_input_tokens, local.cached_input_tokens);
                    seen[2] = true;
                    continue;
                }
                _ => continue,
            };
            assert_eq!(usage.turns, 8);
            assert_equals(
                usage_tokens(usage),
                usage_tokens(local)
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
        fixture.idle_timeout(timeout);
        let cancel = CancelToken::new();
        let handle =
            fixture.spawn_cancellable(fixture.model.clone().erase(), "boom", cancel.clone());
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(500)).await;
        tokio::task::yield_now().await;
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_millis(500), handle)
            .await
            .expect("cancellation must finish before the backoff deadline")
            .unwrap();
        assert_cancelled(result, "expected cancellation");
    }

    /// Cancellation must interrupt the turn-level backoff.
    #[tokio::test(start_paused = true)]
    async fn loop_429_backoff_observes_cancellation() {
        cancel_during_backoff(vec![MockStreamEvent::error("http://429: slow down")], 5.0).await;
    }

    /// Cancellation must interrupt the timeout backoff.
    #[tokio::test(start_paused = true)]
    async fn loop_timeout_backoff_observes_cancellation() {
        cancel_during_backoff(vec![], 0.1).await;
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
        fixture.idle_timeout(0.1);
        let handle = fixture.spawn("read then finish");
        let result = advance_loop(handle, 5).await.unwrap();
        assert_text(&result, "recovered");
        assert_eq!(fixture.model.requests().len(), 3);
        assert_turns(&result, 2, "turn_num must exclude the retried attempt");
        fixture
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
        assert!(
            !fixture.path.join("side.txt").exists(),
            "aborted turn's Write must not have executed"
        );
        fixture.assert_request_text(2, "x.txt");
    }

    /// Timeout retries preserve history and count only completed turns.
    #[tokio::test(start_paused = true)]
    async fn loop_timeout_retries_same_turn_without_losing_history() {
        retry_after_read(|_| vec![]).await;
    }

    #[tokio::test]
    async fn loop_tool_then_text() {
        let mut fixture = LoopFixture::new().identified("loop_tool_then_text");
        let (_sub, mut bus_rx) = subscribe_run("loop_tool_then_text");
        let target = fixture.path.join("out.txt");
        let result = fixture
            .finish_tools("write", [write_call("c1", &target, "hello")], "wrote it")
            .await;
        assert_text(&result, "wrote it");
        assert_file(&target, "hello");
        let events = drain_kinds(&mut bus_rx);
        assert!(!tool_results(&events).is_empty());
        assert!(events.iter().any(|event| matches!(event, EventKind::TurnComplete { tool_calls, .. } if !tool_calls.is_empty())));
    }

    #[tokio::test]
    async fn loop_done_summary_survives_alongside_streamed_text() {
        assert_done_response("here is my full answer", "answered the question").await;
    }

    /// Without streamed text, the summary is the response fallback and distinct summary.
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
        let mut fixture = LoopFixture::new().identified("loop_bash_tool_uses_cwd");
        let (_sub, mut bus_rx) = subscribe_run("loop_bash_tool_uses_cwd");
        fixture.file("marker.txt", "in-worktree");

        let _result = fixture
            .finish_tools("where am i", [bash_call("c1", "pwd; ls")], "saw it")
            .await;
        let events = drain_kinds(&mut bus_rx);
        let content = first_tool_result(&events);
        assert_contains(content, fixture.path.to_str().unwrap());
        assert_contains(content, "marker.txt");
    }

    #[tokio::test]
    async fn loop_filtered_tool_refused() {
        let mut fixture = LoopFixture::new().identified("loop_filtered_tool_refused");
        let (_sub, mut bus_rx) = subscribe_run("loop_filtered_tool_refused");
        let target = fixture.path.join("must-not-exist.txt");
        fixture.script_tools([write_call("c1", &target, "nope")], "blocked");
        let filter = ["Read".to_string()];
        let _result = fixture
            .run_with_opts("write", loop_opts(Some(&filter)))
            .await;
        assert!(!target.exists());
        assert_contains(first_tool_result(&drain_kinds(&mut bus_rx)), "unknown tool");
        // Denied calls appear in history as tool results.
        fixture.assert_request_text(1, "Write");
    }

    #[tokio::test]
    async fn sandbox_denial_reaches_tool_result() {
        let mut fixture = LoopFixture::new().identified("sandbox-denial-tool-result");
        let (_sub, mut bus_rx) = subscribe_run("sandbox-denial-tool-result");
        let outside = tempfile::tempdir().unwrap();
        let target = outside.path().join("denied.txt");
        fixture
            .finish_tools(
                "write outside sandbox",
                [write_call("denied", &target, "no")],
                "blocked",
            )
            .await;
        assert!(!target.exists());
        let events = drain_kinds(&mut bus_rx);
        let output = first_tool_result(&events);
        assert_contains(output, "sandbox");
        assert_contains(output, "outside sandbox");
    }

    #[tokio::test]
    async fn loop_concurrent_multi_tool_in_one_turn() {
        let mut fixture = LoopFixture::new().identified("loop_concurrent_multi_tool_in_one_turn");
        let (_sub, mut bus_rx) = subscribe_run("loop_concurrent_multi_tool_in_one_turn");
        let release = fixture.path.join("release");
        let command = format!(
            "while [ ! -f '{}' ]; do sleep 0.01; done; printf alpha",
            release.display()
        );
        let calls = [
            bash_call("c1", &command),
            read_call("c2", fixture.file("b.txt", "beta")),
        ];
        fixture.script([scripted_turn(calls), finished_turn("done", "both read")]);
        let handle = fixture.spawn("read both");
        let mut events = Vec::new();
        within(
            5,
            "silent tool must start and its sibling must finish",
            async {
                loop {
                    let crate::events::Recv::Event(event) = bus_rx.recv().await else {
                        panic!("live subscription closed or lagged");
                    };
                    let event = event.into_kind();
                    let second_finished =
                        matches!(&event, EventKind::ToolResult { id, .. } if id == "c2");
                    events.push(event);
                    if second_finished {
                        break;
                    }
                }
            },
        )
        .await;
        let starts: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                EventKind::ToolOutputChunk {
                    id,
                    name,
                    call,
                    text,
                } if text.is_empty() => Some((id.as_str(), name.as_str(), call.as_str())),
                _ => None,
            })
            .collect();
        assert_eq!(
            starts,
            vec![
                (
                    "c1",
                    "Bash",
                    format_tool_call_parts("Bash", &serde_json::json!({"command": command}))
                        .as_str()
                ),
                (
                    "c2",
                    "Read",
                    format_tool_call_parts(
                        "Read",
                        &serde_json::json!({"file_path": fixture.path.join("b.txt")})
                    )
                    .as_str()
                ),
            ]
        );
        assert_eq!(tool_results(&events).len(), 1);
        assert_eq!(tool_results(&events)[0].0, "c2");
        std::fs::write(&release, "").unwrap();
        let result = within(5, "released tool must finish", handle)
            .await
            .unwrap()
            .unwrap();
        assert_text(&result, "both read");
        events.extend(drain_kinds(&mut bus_rx));
        let results = tool_results(&events);
        assert_eq!(results.len(), 2);
        assert_eq!(results.iter().filter(|result| result.0 == "c1").count(), 1);
        assert_contains(
            results.iter().find(|result| result.0 == "c1").unwrap().2,
            "alpha",
        );
        assert_contains(
            results.iter().find(|result| result.0 == "c2").unwrap().2,
            "beta",
        );
        let requests = fixture.model.requests();
        let history = super::super::scripted::request_tool_results(&requests[1]);
        assert_eq!(history.len(), 2);
        assert_contains(&history[0], "alpha");
        assert_contains(&history[1], "beta");
        assert_turn_calls(
            &events,
            &[
                format_tool_call_parts("Bash", &serde_json::json!({"command": command})),
                format_tool_call_parts(
                    "Read",
                    &serde_json::json!({"file_path": fixture.path.join("b.txt")}),
                ),
            ],
        );
    }

    #[tokio::test]
    async fn loop_concurrent_mixed_tools_with_failure() {
        let mut fixture = LoopFixture::new().identified("loop_concurrent_mixed_tools_with_failure");
        let (_sub, mut bus_rx) = subscribe_run("loop_concurrent_mixed_tools_with_failure");
        let write_file = fixture.path.join("out.txt");
        let calls = [
            read_call("r1", fixture.file("readme.txt", "before")),
            write_call("w1", &write_file, "mixed"),
            bash_call("b1", "exit 1"),
        ];
        let result = fixture.finish_tools("mix", calls, "done").await;
        assert_text(&result, "done");
        let events = drain_kinds(&mut bus_rx);
        let results = tool_results(&events);
        assert_eq!(results.len(), 3);
        for (id, name, output, expected_status) in [
            ("r1", "Read", "before", ToolStatus::Succeeded),
            ("w1", "Write", "OK", ToolStatus::Succeeded),
            ("b1", "Bash", "", ToolStatus::Failed),
        ] {
            let result = results.iter().find(|result| result.0 == id).unwrap();
            assert_eq!(result.1, name);
            if !output.is_empty() {
                assert_contains(result.2, output);
            }
            let status = events.iter().find_map(|event| match event {
                EventKind::ToolResult {
                    id: call_id,
                    status,
                    ..
                } if call_id == id => Some(*status),
                _ => None,
            });
            assert_eq!(status, Some(expected_status));
        }
        assert_turn_calls(
            &events,
            &[
                format_tool_call_parts(
                    "Read",
                    &serde_json::json!({"file_path": fixture.path.join("readme.txt")}),
                ),
                format_tool_call_parts(
                    "Write",
                    &serde_json::json!({"file_path": write_file, "content": "mixed"}),
                ),
                format_tool_call_parts("Bash", &serde_json::json!({"command": "exit 1"})),
            ],
        );
        assert_file(&write_file, "mixed");
    }

    fn assert_turn_calls(events: &[EventKind], expected: &[String]) {
        // TurnComplete carries ordered display titles, not provider call IDs.
        let calls = events
            .iter()
            .find_map(|event| match event {
                EventKind::TurnComplete { tool_calls, .. } => Some(tool_calls),
                _ => None,
            })
            .expect("missing tool-call turn completion");
        assert_eq!(calls, expected);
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
        fixture.configure(|ctx| ctx.params.system_prompt = prompt.map(str::to_owned));
        assert_text(&fixture.reply("hi", "ok", "done").await, "ok");
        assert!(!fixture.model.requests().is_empty());
        fixture
    }

    #[tokio::test]
    async fn reminder_not_triggered_when_no_expected_paths() {
        let mut fixture = LoopFixture::new();
        fixture.artifacts(vec![], 0);
        let result = fixture.reply("hi", "just text", "done").await;
        assert_text(&result, "just text");
        assert_eq!(fixture.model.requests().len(), 1);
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
        assert_file(&target, "written after reminder");
    }

    #[tokio::test]
    async fn reminder_exhausted_still_returns_when_missing() {
        let mut fixture = LoopFixture::new();
        let target = fixture.path.join("never-written.md");
        fixture.artifacts(vec![target.clone()], 1);
        let result = fixture
            .run("write", ["first try", "still no write"].map(text_turn))
            .await;
        assert_text(&result, "still no write");
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn completion_nudge_then_done() {
        for (name, answers, fresh, expected) in [
            ("saved", vec!["Original answer"], "", "Original answer"),
            ("fresh", vec!["Original answer"], "New answer", "New answer"),
            (
                "newest",
                vec!["Original answer", "Revised answer"],
                "",
                "Revised answer",
            ),
        ] {
            let id = format!("completion_nudge_then_done_{name}");
            let mut fixture = LoopFixture::new().identified(&id);
            let (_sub, mut bus_rx) = subscribe_run(&id);
            fixture.nudge_budget(answers.len());
            let mut turns: Vec<_> = answers.iter().map(|answer| text_turn(answer)).collect();
            turns.push(reply_turn(fresh, "completed task"));
            let result = fixture.run("do it", turns).await;
            assert_text(&result, expected);
            assert_eq!(result.summary.as_deref(), Some("completed task"));
            fixture.assert_request_count(answers.len() + 1, name);
            for index in 1..=answers.len() {
                fixture
                    .assert_request_text(index, "Your previous answer is saved. Do not repeat it.");
                fixture.assert_request_text(
                    index,
                    "Any text you write now replaces the saved answer.",
                );
            }
            let events = drain_kinds(&mut bus_rx);
            assert_eq!(events.iter().filter(|event| matches!(event,
                EventKind::LogLine { line, .. } if line.starts_with("text without tool call — nudging agent (remaining_budget=")
            )).count(), answers.len());
            assert!(events.iter().any(|event| matches!(event,
                EventKind::Done { text, summary } if text == expected && summary == "completed task"
            )));
        }
    }

    #[tokio::test]
    async fn empty_turn_retries_after_tool_without_changing_messages() {
        let id = "empty_turn_retries_after_tool";
        let mut fixture = LoopFixture::new().identified(id);
        let (_sub, mut bus_rx) = subscribe_run(id);
        fixture.nudge_budget(1);
        let file = fixture.file("x.txt", "content");
        let result = fixture
            .run(
                "read then answer",
                [
                    scripted_turn([read_call("c1", &file)]),
                    text_turn(""),
                    reply_turn("the answer", "x"),
                ],
            )
            .await;

        assert_text(&result, "the answer");
        let requests = fixture.model.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[1].chat_history, requests[2].chat_history);
        for message in done_history(&result) {
            if let Message::Assistant(message) = message {
                assert!(message.content.iter().any(|item| match item {
                    AssistantContent::Text(text) => !text.text.is_empty(),
                    _ => true,
                }));
            }
        }
        let events = drain_kinds(&mut bus_rx);
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event,
                    EventKind::LogLine { line, .. }
                        if line == "empty turn — retrying (remaining_budget=0)"
                ))
                .count(),
            1
        );
        assert!(!events.iter().any(|event| matches!(event,
            EventKind::LogLine { line, .. } if line.contains("(exhausted)")
        )));
    }

    #[tokio::test]
    async fn empty_turn_retries_original_first_prompt() {
        let mut fixture = LoopFixture::new();
        fixture.nudge_budget(1);
        let result = fixture
            .run("original prompt", [text_turn(""), reply_turn("hi", "x")])
            .await;
        assert_text(&result, "hi");
        let requests = fixture.model.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].chat_history, requests[1].chat_history);
        let content = user_content(requests[1].chat_history.last().unwrap()).unwrap();
        assert!(matches!(content.last(), Some(UserContent::Text(text))
            if text.text == "original prompt"));
    }

    #[tokio::test]
    async fn empty_turn_exhausts_without_retry_budget() {
        let id = "empty_turn_exhausts_without_retry_budget";
        let mut fixture = LoopFixture::new().identified(id);
        let (_sub, mut bus_rx) = subscribe_run(id);
        fixture.nudge_budget(0);
        let file = fixture.file("x.txt", "content");
        let result = fixture
            .run(
                "read then answer",
                [
                    scripted_turn([read_call("c1", &file)]),
                    text_turn(""),
                    reply_turn("the answer", "x"),
                ],
            )
            .await;
        assert_text(&result, "");
        assert_eq!(fixture.model.requests().len(), 2);
        let events = drain_kinds(&mut bus_rx);
        assert!(events.iter().any(|event| matches!(event,
            EventKind::LogLine { line, .. } if line.contains("(exhausted)")
        )));
        assert!(!events.iter().any(|event| matches!(event,
            EventKind::LogLine { line, .. } if line.starts_with("empty turn — retrying")
        )));
    }

    #[tokio::test]
    async fn mixed_done_with_other_tools_is_rejected() {
        let _env = crate::test_support::EnvGuard::lock();
        let mut fixture = LoopFixture::new().identified("mixed_done_with_other_tools_is_rejected");
        let (_sub, mut bus_rx) = subscribe_run("mixed_done_with_other_tools_is_rejected");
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
        assert_file(&target, "hello");
        assert_text(&result, "done");
        let events = drain_kinds(&mut bus_rx);
        assert!(
            !tool_results(&events)
                .iter()
                .any(|result| result.0 == "done1" || result.0 == "c1"),
            "mixed-turn calls are rejected in history without tool results"
        );
    }

    // ── native Done assessment edge cases ────────────────────────────

    use crate::stage_spec::done_check::{DoneCheck, DoneVerdict};
    use std::sync::atomic::AtomicUsize;

    impl LoopFixture {
        async fn check_stage_calls(
            &mut self,
            stage: (usize, Vec<std::path::PathBuf>, Vec<DoneVerdict>),
            turns: impl IntoIterator<Item = Vec<MockStreamEvent>>,
            requests: Option<usize>,
            reason: &str,
        ) -> CompletedRun {
            let (budget, paths, verdicts) = stage;
            let expected_calls = verdicts.len();
            let (check, calls) = counting_check(paths, verdicts);
            self.assess(budget, check);
            let run = self.run("go", turns).await;
            if let Some(count) = requests {
                self.assert_request_count(count, reason);
            }
            assert_eq!(calls.load(Ordering::SeqCst), expected_calls, "{reason}");
            run
        }
    }

    async fn rejected_done(
        rejected: impl IntoIterator<Item = Vec<MockStreamEvent>>,
        final_id: &str,
        requests: Option<usize>,
        reason: &str,
    ) {
        let turns = rejected.into_iter().chain([done_turn(final_id)]);
        let stage = (0, vec![], vec![DoneVerdict::Accept]);
        LoopFixture::new()
            .check_stage_calls(stage, turns, requests, reason)
            .await;
    }

    #[tokio::test]
    async fn duplicate_done_is_rejected_before_stage_check() {
        rejected_done(
            [scripted_turn([
                done_call("d1", "all done"),
                done_call("d2", "all done"),
            ])],
            "solo",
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
            ],
            "outer",
            None,
            "only the outer Done is assessed",
        )
        .await;
    }

    #[tokio::test]
    async fn nested_task_returns_saved_handoff() {
        let mut fixture = LoopFixture::new();
        fixture.nudge_budget(1);
        let child = named_mock(
            "scout",
            [
                text_turn("The parser handles both input formats; both parser tests pass."),
                finished_turn("child-done", "Parser work completed"),
            ],
        );
        fixture.task_models(task_selector(
            crate::task_kind::TaskKind::Scout,
            &child,
            None,
            None,
        ));
        fixture.script_task("inspect the parser");
        fixture.finish("delegate").await;
        assert_eq!(child.requests().len(), 2);
        let requests = fixture.model.requests();
        assert_eq!(requests.len(), 2);
        let results = request_tool_results(&requests[1]);
        assert!(results
            .iter()
            .any(|text| text
                .contains("The parser handles both input formats; both parser tests pass.")));
        assert!(results
            .iter()
            .all(|text| !text.contains("Parser work completed")));
    }

    use crate::clients::backend::Backend;

    #[tokio::test(flavor = "current_thread")]
    async fn task_child_request_context_uses_selected_backend() {
        use crate::conversation::standard::StandardConversation;
        use crate::task_kind::TaskKind;
        use std::sync::{Arc, Mutex};

        // Fork ignores even an explicit mapping; unmapped Implement inherits.
        for (kind, mapped, expected) in [
            (TaskKind::Scout, true, "child"),
            (TaskKind::Implement, true, "child"),
            (TaskKind::Fork, true, "parent"),
            (TaskKind::Implement, false, "parent"),
        ] {
            let mut fixture = LoopFixture::new();
            let usage = Usage::new().input_tokens(2).output_tokens(1);
            let turn = |event| vec![event, MockStreamEvent::final_response(usage)];
            let done = || turn(done_call("done", "ok"));
            // Fresh children start below the threshold, then grow enough to
            // compact; Fork and unmapped tasks use the parent's model.
            let child_turns = || {
                vec![
                    vec![
                        MockStreamEvent::reasoning("starting"),
                        MockStreamEvent::final_response(
                            Usage::new().input_tokens(1).output_tokens(1),
                        ),
                    ],
                    turn(MockStreamEvent::reasoning("thinking")),
                    done(),
                ]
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
            let history = vec![Message::user("seed"), Message::assistant("reply")];
            let mut conv = StandardConversation::new(
                "go",
                false,
                Some(history),
                Some(backend("parent")),
                crate::config::RunLimits {
                    compaction_threshold_tokens: std::num::NonZeroU64::new(1),
                    ..Default::default()
                },
            );
            conv.set_next_prompt("go");
            fixture.task_models(task_selector(
                if mapped { kind } else { TaskKind::Scout },
                &child,
                Some(backend("child")),
                None,
            ));
            fixture.configure(|ctx| {
                ctx.params.prepopulated_conversation = conv.clone_box();
                ctx.prepopulated_conversation = Box::new(conv);
            });
            fixture.finish("go").await;
            let contexts = seen.lock().unwrap();
            assert_eq!(contexts.len(), 2, "child, then parent for {kind}");
            assert_eq!(contexts[0].provider, expected, "child context for {kind}");
            assert_eq!(contexts[1].provider, "parent");
        }
    }

    // ── max_tokens propagation tests ─────────────────────────────────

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

    async fn run_history_loop(prefix: &str, conversation: Box<dyn Conversation>) -> CompletedRun {
        let mut fixture = LoopFixture::new().identified(prefix);
        fixture.conversation(conversation);
        fixture.reply("go", "finished", "implemented the fix").await
    }

    #[track_caller]
    fn assert_text(run: &CompletedRun, expected: &str) {
        assert_eq!(run.text_result.as_deref(), Some(expected));
    }

    #[track_caller]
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
        let user = |m| user_content(m).is_some();
        assert!(!messages.windows(2).any(|p| user(&p[0]) && user(&p[1])));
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

    #[track_caller]
    fn assert_done_ledger(run: &CompletedRun, summary: &str) {
        let messages = done_history(run);
        let entries = messages.iter().filter_map(user_content).flatten();
        assert!(entries
            .filter_map(ledger_text)
            .any(|text| text.contains(summary)));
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

    // ── native done assessment ────────────────────────────────────────────

    fn assessment(check: Option<DoneCheck>) -> DoneAssessment {
        DoneAssessment::new([], check, None, true)
    }

    fn counting_check(
        paths: Vec<std::path::PathBuf>,
        verdicts: Vec<DoneVerdict>,
    ) -> (DoneAssessment, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let verdicts = std::sync::Mutex::new(verdicts.into_iter());
        let check = DoneCheck::new(move |ctx| {
            counter.fetch_add(1, Ordering::SeqCst);
            assert_eq!(ctx.summary, "all done");
            let verdict = verdicts.lock().unwrap().next().expect(
                "done check invoked unexpectedly (no verdicts scripted or all verdicts consumed)",
            );
            async move { verdict }
        });
        (
            DoneAssessment::new(
                paths
                    .into_iter()
                    .map(|path| ("k".into(), "artifact://k".into(), path, false)),
                Some(check),
                None,
                true,
            ),
            calls,
        )
    }

    async fn assessed_run(budget: usize, diagnostic: &str) -> LoopFixture {
        let mut verdicts = vec![DoneVerdict::Retry(diagnostic.into())];
        verdicts.extend((0..budget).map(|_| DoneVerdict::Accept));
        let turns = (0..verdicts.len()).map(|i| done_turn(&format!("d{i}")));
        let mut fixture = LoopFixture::new();
        let stage = (budget, vec![], verdicts);
        let run = fixture
            .check_stage_calls(stage, turns, None, "scripted verdicts consumed")
            .await;
        assert_summary(&run, "all done");
        fixture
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
            .any(|e| matches!(e, EventKind::TokenUsage { .. })));
    }

    #[tokio::test]
    async fn mixed_done_does_not_invoke_stage_check() {
        let _env = crate::test_support::EnvGuard::lock();
        let sandbox = tempfile::tempdir().unwrap();
        let target = sandbox.path().join("w.txt");
        let turn = scripted_turn([write_call("c1", &target, "x"), done_call("d1", "all done")]);
        rejected_done([turn], "d2", None, "mixed Done is not assessed").await;
    }

    #[tokio::test]
    async fn text_only_finish_policy() {
        use super::super::scripted::{Scripted, Step};
        for (name, required, optional, nudge, missing, custom, nudged) in [
            ("required present", true, false, true, false, false, false),
            ("required missing", true, false, true, true, false, false),
            ("custom check", true, false, true, false, true, false),
            ("optional output", true, true, true, false, false, true),
            ("no outputs nudge", false, false, true, false, false, true),
            (
                "no outputs finish",
                false,
                false,
                false,
                false,
                false,
                false,
            ),
        ] {
            let mut fixture = LoopFixture::new();
            let path = fixture.path.join("required.md");
            if required && !missing {
                std::fs::write(&path, "output").unwrap();
            }
            let calls = Arc::new(AtomicUsize::new(0));
            let counter = calls.clone();
            let expected_path = path.clone();
            let check = custom.then(|| {
                DoneCheck::new(move |ctx| {
                    assert!(ctx.summary.is_empty());
                    assert_eq!(ctx.outputs.len(), 1);
                    assert_eq!(ctx.outputs[0].key, "required");
                    assert_eq!(ctx.outputs[0].uri, "artifact:///required.md");
                    assert_eq!(ctx.outputs[0].path, expected_path);
                    let attempt = counter.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if attempt == 0 {
                            DoneVerdict::Retry("review the answer".into())
                        } else {
                            DoneVerdict::Accept
                        }
                    }
                })
            });
            let mut outputs = Vec::new();
            if required {
                outputs.push((path.clone(), false));
            }
            if optional {
                outputs.push((fixture.path.join("optional.md"), true));
            }
            fixture.assess(
                2,
                DoneAssessment::new(
                    outputs.into_iter().map(|(path, optional)| {
                        (
                            path.file_stem().unwrap().to_str().unwrap().to_owned(),
                            format!(
                                "artifact:///{}",
                                path.file_name().unwrap().to_str().unwrap()
                            ),
                            path,
                            optional,
                        )
                    }),
                    check,
                    None,
                    nudge,
                ),
            );
            fixture.nudge_budget(1);
            let started = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let mut turns = vec![vec![Step::Events(text_turn("first answer"))]];
            if missing || custom || nudged {
                let mut next = Vec::new();
                if missing {
                    next.push(Step::WaitBeforeOpen {
                        started: started.clone(),
                        release: release.clone(),
                    });
                }
                next.push(Step::Events(if nudged {
                    reply_turn("", "confirmed")
                } else {
                    text_turn("final answer")
                }));
                turns.push(next);
            }
            let transport = Scripted::steps(turns);
            let run = fixture.spawn_cancellable(
                transport.clone().erase("text-policy"),
                "go",
                CancelToken::new(),
            );
            if missing {
                started.notified().await;
                std::fs::write(&path, "output").unwrap();
                release.notify_one();
            }
            let run = run.await.unwrap().unwrap();
            assert_text(
                &run,
                if missing || custom {
                    "final answer"
                } else {
                    "first answer"
                },
            );
            assert_summary(&run, if nudged { "confirmed" } else { "" });
            let requests = transport.requests();
            assert_eq!(
                requests.len(),
                if missing || custom || nudged { 2 } else { 1 },
                "{name}"
            );
            if requests.len() == 2 {
                let prompt = format!("{:?}", requests[1]);
                if nudged {
                    assert!(
                        prompt.contains("Your previous answer is saved"),
                        "{name}: {prompt}"
                    );
                } else {
                    assert!(prompt.contains("not finished"), "{name}: {prompt}");
                    let reason = if missing {
                        "required.md"
                    } else {
                        "review the answer"
                    };
                    assert!(prompt.contains(reason), "{name}: {prompt}");
                    assert!(prompt.contains("then finish again."), "{name}: {prompt}");
                }
            }
            assert_eq!(
                calls.load(Ordering::SeqCst),
                if custom { 2 } else { 0 },
                "{name}"
            );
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
        fixture.configure(|ctx| ctx.params.cwd = Some(mine.clone()));
        let stage = (1, vec![mine.join("out.txt")], vec![]);
        let turns = [done_turn("d1"), done_turn("d2")];
        fixture
            .check_stage_calls(stage, turns, Some(2), "first Done was sent back")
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

    #[tokio::test]
    async fn task_models_override_selects_the_task_model() {
        let mut fixture = LoopFixture::new();
        let child = named_mock("scout", [reply_turn("scout result", "scout result")]);
        let selected = super::super::scripted::task_model(&child, None, None);
        fixture.task_models(super::super::task_models::TaskModelSelector::new(
            std::collections::HashMap::from([(
                crate::task_kind::TaskKind::Scout,
                "openai/mini".to_string(),
            )]),
            super::super::task_models::sync_factory(move |spec| {
                assert_eq!(spec, "openai/mini", "factory receives the matched spec");
                Ok(selected.clone())
            }),
        ));
        fixture.script_task("look around");
        fixture.finish("go").await;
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

    #[tokio::test]
    async fn max_tokens_set_on_every_turn() {
        let mut fixture = LoopFixture::new();
        fixture.script_tools([read_call("c1", "/dev/null")], "done");
        fixture.run_with_opts("go", token_opts(Some(8192))).await;
        assert_request_field(&fixture.model, |r| r.max_tokens, Some(8192));
    }

    #[tokio::test]
    async fn max_tokens_none_leaves_field_unset() {
        let mut fixture = LoopFixture::new();
        fixture.run("go", [reply_turn("ok", "done")]).await;
        assert_request_field(&fixture.model, |r| r.max_tokens, None);
    }

    #[tokio::test]
    async fn max_tokens_propagates_to_nested_task() {
        let mut fixture = LoopFixture::new();
        fixture.select_scout(None);
        fixture.script([
            scripted_turn([task_call("task", "Implement", "look")]),
            reply_turn("child result", "child done"),
            reply_turn("parent result", "parent done"),
        ]);
        fixture.run_with_opts("go", token_opts(Some(8192))).await;
        fixture.assert_request_count(3, "parent and inheriting child must both run");
        assert_request_field(&fixture.model, |r| r.max_tokens, Some(8192));
    }

    #[tokio::test]
    async fn temperature_is_never_set() {
        for model in task_request_models(None).await {
            assert_request_field(&model, |r| r.temperature, None);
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
            scripted_turn([
                MockStreamEvent::reasoning("child thinking"),
                MockStreamEvent::text("child speaking"),
                bash_call("call_0", "echo hello-from-child"),
            ]),
            finished_turn("call_1", "child done"),
            finished_turn("t2", "parent done"),
        ]);

        tokio::time::timeout(Duration::from_secs(15), fixture.finish("go"))
            .await
            .expect("nested Task must not stall on a bounded stream");

        let events = drain_kinds(&mut bus_rx);
        assert!(!events.iter().any(|event| matches!(
            event,
            EventKind::LogLine { line, .. } if line.starts_with("think:") || line.starts_with("text:")
        )));
        first_matching!(events,
            EventKind::StreamChunk { text } if text == "child speaking" => (),
            "child prose must use ordinary stream events");
        first_matching!(events,
            EventKind::ReasoningChunk { text } if text == "child thinking" => (),
            "child reasoning must use ordinary stream events");
        first_matching!(events,
            EventKind::TurnComplete { text, .. } if text == "child speaking" => (),
            "child turn must use ordinary completion events");

        first_matching!(events,
            EventKind::TurnComplete { tool_calls, .. }
                if tool_calls.iter().any(|call| call == "Bash(command=\"echo hello-from-child\")") => (),
            "child Bash call must use a structured completion event");
        first_matching!(events,
            EventKind::ToolResult { name, call, output, .. }
                if name == "Bash"
                    && call == "Bash(command=\"echo hello-from-child\")"
                    && output.contains("hello-from-child") => (),
            "child Bash result must use a structured tool event");

        // The child's live Bash output must reach the parent stream, carrying
        // the task-chain prefix rather than the raw provider id.
        let child_chunk_id = first_matching!(events,
            EventKind::ToolOutputChunk { id, name, text, .. } if name == "Bash" && !text.is_empty() => id,
            "missing child output");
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

    #[tokio::test]
    async fn session_chat_defers_done_but_returns_finalized_run() {
        let (_guard, mut rx) = subscribe_run("deferred-session-chat-done");
        let mut fixture = LoopFixture::new().identified("deferred-session-chat-done");
        fixture.configure(|ctx| ctx.params.defer_done = true);
        let result = fixture.reply("hello", "finished", "saved").await;
        assert_text(&result, "finished");
        assert_summary(&result, "saved");
        assert!(result.conversation.is_some());
        assert_turns(&result, 1, "single session turn");
        assert_no_done_event(&mut rx);
    }

    /// A solo `Done` bypasses normal tool execution but must still publish
    /// its structured completion event and record the action-ledger entry.
    #[tokio::test]
    async fn loop_done_emits_event_and_ledger() {
        let (_subscription, mut rx) = subscribe_run("done_test");
        let run = run_history_loop("done_test", Box::new(ConversationStub::new("hi"))).await;
        let events = drain_kinds(&mut rx);
        first_matching!(events,
            EventKind::TurnComplete { tool_calls, .. }
                if tool_calls == &["Done(summary=\"implemented the fix\")"] => (),
            "Done must publish its call as a structured completion event");
        assert_done_ledger(&run, "Done implemented the fix");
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
        fixture.conversation(new_blank_conversation("hi", false, None));
        let result = fixture.reply("write", "no write", "no artifact").await;
        let count = done_positions(&done_history(&result)).len();
        assert_eq!(count, 1, "artifact-exhausted Done must appear once");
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

    #[tokio::test]
    async fn done_check_error_fails_run_even_at_zero_budget() {
        let (check, _) = counting_check(vec![], vec![DoneVerdict::Error("boom".into())]);
        let (_subscription, mut rx) = subscribe_run("done-error-at-zero");
        let mut fixture = LoopFixture::assessed(0, check).identified("done-error-at-zero");
        fixture.script([done_turn("d1")]);
        let err = fixture.spawn("go").await.unwrap().unwrap_err();
        assert_contains(err, "boom");
        fixture.assert_request_count(1, "assessment errors stop the run");
        assert_no_done_event(&mut rx);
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
        let signal = within(5, "assessor never entered", entered_rx)
            .await
            .unwrap();
        cancel.cancel();
        let result = within(5, "agent did not stop after cancellation", run)
            .await
            .unwrap();
        assert_cancelled(result, "assessor cancellation must win");
        assert!(signal.is_cancelled());
        assert!(within(5, "assessor future not dropped", dropped_rx)
            .await
            .is_err());
        assert_no_done_event(&mut rx);
        fixture.assert_request_count(1, "cancellation stops the run");
    }
}

#[cfg(test)]
mod input_tests;

#[cfg(test)]
mod task_corr_tests;

#[cfg(test)]
mod done_check_tests;

#[cfg(test)]
mod stop_hook_tests;

#[cfg(test)]
mod cache_routing_tests;

#[cfg(test)]
mod record_totals_tests;

#[cfg(test)]
mod compaction_tests;
