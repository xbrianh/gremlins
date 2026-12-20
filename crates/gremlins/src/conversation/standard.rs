//! The default [`Conversation`] implementation used by the agent loop.
//!
//! `StandardConversation` owns the durable message history and the pending user
//! prompt. On each turn the pending prompt is committed into history before the
//! assistant message, so `history + next_prompt` is always the complete
//! transcript.
//!
//! `render_turn` returns the raw `next_prompt` with no prefix assembly — the
//! rendered prompt is always identical to the pending prompt.
//! `record_turn`, `done_rejected`, and `finalize` commit `next_prompt` directly.
//! Once the prompt is committed it no longer counts as pending. If the
//! response was interrupted, a continuation or operator correction follows it.
//!
//! ## Compaction
//!
//! [`StandardConversation::compact`] is an on-demand method that
//! replaces the full history with a signed compaction block (server) or a
//! plain handoff summary (local). Each attempt tries the eligible server first;
//! a skipped or unsuccessful server attempt falls back to local on the same messages.
//! Automatic compaction also consumes pending
//! tool results, while preserving pending text and the installed task.
//! It is called by the `/compact` TUI command handler and, when
//! [`render_turn`](StandardConversation::render_turn) observes a previous
//! turn whose prompt token count exceeded the configured
//! `compaction_threshold_tokens`, it runs automatically before the
//! byte-size gate.
//! Automatic compaction is disabled when a request with no history already exceeds the token threshold.

use crate::config::RunLimits;
use crate::events::CorrId;
use async_trait::async_trait;
use rig_core::completion::message::{Origin, Reasoning, ToolCall};
use rig_core::completion::Message;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::clients::agent::done_helpers::done_user_message;
use crate::clients::backend::Backend;
use crate::clients::compaction::{compaction_block_as_message, ResolvedRequestContext};
use crate::clients::conversation::{
    Conversation, PendingPrompt, PromptCacheKey, RetainedContent, RunArtifact, TurnScript,
    TurnScriptError,
};
use crate::clients::format::assistant_tool_message;
use crate::conversation::compaction::{
    run_local_compaction, CompactionFailure, CompactionReport, CompactionStrategy,
    LocalCompactionReason, ServerDecision,
};

type LocalSummary = Result<(Message, Option<u64>, Option<u64>), LocalCompactionReason>;
type LocalSummarizer = for<'a> fn(
    &'a str,
    &'a [Message],
    usize,
    Option<&'a str>,
    &'a CorrId,
    &'a RunLimits,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = LocalSummary> + Send + 'a>,
>;

fn default_local_summarizer<'a>(
    spec: &'a str,
    messages: &'a [Message],
    protected_suffix: usize,
    system: Option<&'a str>,
    corr_id: &'a CorrId,
    limits: &'a RunLimits,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = LocalSummary> + Send + 'a>> {
    Box::pin(run_local_compaction(
        spec,
        messages,
        protected_suffix,
        system,
        corr_id,
        limits,
    ))
}

/// Monotonic permission shared by reconstructed conversations in a live chat.
/// This flag does not synchronize any conversation data.
#[derive(Debug, Clone)]
pub(crate) struct AutomaticCompactionGate(Arc<AtomicBool>);

impl AutomaticCompactionGate {
    pub(crate) fn new() -> Self {
        Self(Arc::new(AtomicBool::new(true)))
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    pub(crate) fn disable(&self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// The standard [`Conversation`] implementation.
pub(crate) struct StandardConversation {
    prompt_cache_key: PromptCacheKey,
    /// Verbatim durable message history. User prompts are committed before each
    /// assistant message, so `history` alone is the complete transcript of all
    /// completed turns.
    history: Vec<Message>,
    /// The harness's next user message — committed into [`history`] by
    /// [`record_turn`] and [`done_rejected`], replaced by [`finish_turn`]
    /// and [`set_next_prompt`].
    next_prompt: PendingPrompt,
    preserve_reasoning_in_history: bool,
    last_text: String,
    /// Prompt token count reported by the provider for the previous turn.
    /// Drives automatic compaction in [`render_turn`].
    last_prompt_tokens: Option<u64>,
    /// Snapshot produced by the most recent [`Conversation::finalize`] call.
    /// Once set, [`Conversation::messages`] returns this final transcript so
    /// persistence consumers see the exact durable message list.
    finalized_messages: Option<Vec<Message>>,
    /// Backend for model construction and server-side API calls.
    backend: Option<Arc<dyn Backend>>,
    local_summarizer: LocalSummarizer,
    request_context: Option<ResolvedRequestContext>,
    /// Set to `true` when [`render_turn`] auto-compacts the prefix.
    /// Persistence uses this signal to write a full replacement transcript
    /// instead of an incremental diff that would leave compacted-away
    /// messages in older per-turn artifacts.
    compacted_prefix: bool,
    limits: RunLimits,
    automatic_compaction: AutomaticCompactionGate,
    task_prompt: String,
    retained_content: Vec<RetainedContent>,
    awaiting_compaction_tokens: bool,
}

impl StandardConversation {
    pub(crate) fn new(
        prompt: &str,
        preserve_reasoning: bool,
        prepopulated_messages: Option<Vec<Message>>,
        backend: Option<Arc<dyn Backend>>,
        limits: RunLimits,
    ) -> Self {
        let history = prepopulated_messages.unwrap_or_default();
        Self {
            prompt_cache_key: PromptCacheKey::new(),
            history,
            next_prompt: PendingPrompt::new(Message::user(prompt)),
            preserve_reasoning_in_history: preserve_reasoning,
            last_text: String::new(),
            last_prompt_tokens: None,
            finalized_messages: None,
            backend,
            request_context: None,
            local_summarizer: default_local_summarizer,
            compacted_prefix: false,
            automatic_compaction: AutomaticCompactionGate::new(),
            task_prompt: prompt.to_owned(),
            retained_content: Vec::new(),
            awaiting_compaction_tokens: false,
            limits,
        }
    }

    /// Rejoin an existing logical chat after reloading its durable transcript.
    pub(crate) fn with_prompt_cache_key(mut self, key: PromptCacheKey) -> Self {
        self.prompt_cache_key = key;
        self
    }

    /// Rejoin the automatic-compaction policy of an existing live chat.
    pub(crate) fn with_automatic_compaction_gate(mut self, gate: AutomaticCompactionGate) -> Self {
        self.automatic_compaction = gate;
        self
    }

    /// The committed durable transcript only — excludes the unsubmitted
    /// pending prompt that [`messages`](Self::messages) appends. Persistence
    /// callers (e.g. the `/compact` handler) want exactly what was committed,
    /// not a synthetic placeholder prompt.
    pub(crate) fn committed_history(&self) -> Vec<Message> {
        self.history.clone()
    }

    /// Disable automatic compaction for this conversation, but not its subagents.
    /// Manual compaction remains available.
    pub(crate) fn disable_automatic_compaction(&mut self) {
        self.automatic_compaction.disable();
    }

    /// The loop installs usage attribution with its request context. Restored
    /// contexts may lack it; local compaction must not invent a run event route.
    fn loop_corr_id(&self) -> Option<&CorrId> {
        self.request_context
            .as_ref()
            .and_then(|context| context.usage_attribution.as_ref())
            .map(|attribution| &attribution.route.corr_id)
    }

    #[cfg(test)]
    pub(crate) fn set_local_summarizer(&mut self, summarize: LocalSummarizer) {
        self.local_summarizer = summarize;
    }

    /// Replace the full transcript after successful compaction.
    pub(crate) fn commit_compaction(&mut self, summary: Message) {
        const MAX_RETAINED_ITEM_BYTES: usize = 20_000;
        const MAX_RETAINED_CONTENT_BYTES: u64 = 100_000;

        // The budget counts four bytes as a token, so a quarter of the threshold
        // in tokens is the threshold's own number in bytes.
        let mut remaining = self
            .limits
            .compaction_threshold_tokens
            .min(MAX_RETAINED_CONTENT_BYTES) as usize;
        let mut budget_exhausted = false;
        let mut retained = Vec::new();
        for mut item in self.retained_content.drain(..).rev() {
            if !self.task_prompt.contains(&item.text) {
                let mut end = item.text.len().min(MAX_RETAINED_ITEM_BYTES);
                while !item.text.is_char_boundary(end) {
                    end -= 1;
                }
                item.text.truncate(end);
            }
            if self.task_prompt.contains(&item.text) {
                retained.push(item);
                continue;
            }
            if budget_exhausted {
                continue;
            }
            if item.text.len() > remaining {
                budget_exhausted = true;
                continue;
            }
            remaining -= item.text.len();
            retained.push(item);
        }
        retained.reverse();
        self.retained_content = retained;
        self.history = vec![summary];
        if let Some(message) = self.retained_message() {
            self.history.push(message);
        }
        // `render_turn` owns the auto-compaction persistence signal; manual
        // `/compact` persists committed_history() as a full replacement directly.
    }

    fn retained_message(&self) -> Option<Message> {
        let mut items = self
            .retained_content
            .iter()
            .rev()
            .filter(|item| !self.task_prompt.contains(&item.text))
            .peekable();
        items.peek()?;
        let mut text =
            String::from("Instructions loaded earlier in this conversation still apply:");
        for item in items {
            text.push_str("\n\n");
            text.push_str(&item.text);
        }
        Some(Message::user(text))
    }

    /// Run compaction on the current history. Called by the `/compact` TUI
    /// command handler.
    ///
    /// Failures leave history and pending prompts unchanged.
    pub(crate) async fn compact(
        &mut self,
        system_prompt: Option<&str>,
        corr_id: &CorrId,
    ) -> Result<CompactionReport, CompactionFailure> {
        self.compact_with_route(system_prompt, Some(corr_id)).await
    }

    // Server compaction needs no event route; only the local summary request does.
    async fn compact_with_route(
        &mut self,
        system_prompt: Option<&str>,
        corr_id: Option<&CorrId>,
    ) -> Result<CompactionReport, CompactionFailure> {
        self.compact_messages(self.history.clone(), 0, false, system_prompt, corr_id)
            .await
    }

    async fn compact_messages(
        &mut self,
        to_compact: Vec<Message>,
        protected_suffix: usize,
        automatic: bool,
        system_prompt: Option<&str>,
        corr_id: Option<&CorrId>,
    ) -> Result<CompactionReport, CompactionFailure> {
        let run = format!("{:?}", corr_id.and_then(CorrId::run));
        let mode = if automatic { "automatic" } else { "manual" };
        log::info!(
            "compaction: run={run} start mode={mode} messages={}",
            to_compact.len()
        );
        let failure = |server_decision, reason: LocalCompactionReason| {
            log::warn!("compaction: run={run} failed: {reason}");
            CompactionFailure::LocalSummaryFailed {
                server_decision,
                local_reason: reason,
            }
        };
        let mut user_messages = self
            .history
            .iter()
            .filter(|message| matches!(message, Message::User { .. }));
        let first_user = user_messages.next();
        if first_user.is_none()
            || (user_messages.next().is_none() && first_user == self.retained_message().as_ref())
        {
            log::info!("compaction: run={run} nothing to compact");
            return Err(CompactionFailure::NothingToCompact);
        }
        let backend = match &self.backend {
            Some(b) => b,
            None => {
                log::warn!("compaction: run={run} failed: no backend");
                return Err(CompactionFailure::NoBackend);
            }
        };
        let skip_reason = if !backend.supports_compaction() {
            Some(format!(
                "backend provider={} does not support compaction",
                backend.name()
            ))
        } else {
            match self.request_context.as_ref() {
                None => Some("no resolved request context".to_owned()),
                Some(context) if context.provider.is_empty() => Some(format!(
                    "resolved provider is empty; backend provider={}",
                    backend.name()
                )),
                Some(context) if context.provider != backend.name() => Some(format!(
                    "provider mismatch: resolved provider={}, backend provider={}",
                    context.provider,
                    backend.name()
                )),
                Some(_) => None,
            }
        };
        let server_decision;

        // ── Server-side compaction ──
        if let Some(reason) = skip_reason {
            log::info!("compaction: run={run} server skipped: {reason}");
            server_decision = ServerDecision::Skipped(reason);
        } else if let Some(context) = self.request_context.as_ref() {
            log::info!(
                "compaction: run={run} server selected provider={} model={}",
                context.provider,
                context.model
            );
            match backend.compact(&to_compact, context).await {
                Ok(Some(r)) if r.block.is_some() => {
                    let signed = r.block.unwrap();
                    let summary = compaction_block_as_message(&signed, &context.model);
                    self.commit_compaction(summary);
                    log::info!("compaction: run={run} applied strategy=server messages={} input_tokens={:?} output_tokens={:?}", to_compact.len(), r.input_tokens, r.output_tokens);
                    return Ok(CompactionReport {
                        strategy: CompactionStrategy::Server,
                        server_decision: ServerDecision::Applied,
                        messages_compacted: to_compact.len(),
                        compaction_input_tokens: r.input_tokens,
                        compaction_output_tokens: r.output_tokens,
                        compaction_block: Some(signed),
                    });
                }
                Ok(_) => {
                    server_decision = ServerDecision::Failed("no block".into());
                    log::info!(
                        "compaction: run={run} server failed: no block; falling back to local"
                    );
                }
                Err(e) => {
                    server_decision = ServerDecision::Failed(e.to_string());
                    log::warn!("compaction: run={run} server failed: {e}; falling back to local");
                }
            }
        } else {
            unreachable!("missing request context is a server skip reason");
        }

        // ── Local compaction ──
        let Some(corr_id) = corr_id.filter(|corr_id| corr_id.run().is_some()) else {
            return Err(failure(server_decision, LocalCompactionReason::NoRunCorrId));
        };
        let spec = format!("{}/{}", backend.name(), backend.model());
        log::info!("compaction: run={run} local selected spec={spec}");
        let (summary_msg, input_tokens, output_tokens) = (self.local_summarizer)(
            &spec,
            &to_compact,
            protected_suffix,
            system_prompt,
            corr_id,
            &self.limits,
        )
        .await
        .map_err(|local_reason| {
            log::warn!(
                "compaction: run={run} failed strategy=local: {}",
                local_reason
            );
            CompactionFailure::LocalSummaryFailed {
                server_decision: server_decision.clone(),
                local_reason,
            }
        })?;
        self.commit_compaction(summary_msg);
        log::info!("compaction: run={run} applied strategy=local messages={} input_tokens={input_tokens:?} output_tokens={output_tokens:?}", to_compact.len());
        Ok(CompactionReport {
            strategy: CompactionStrategy::Local,
            server_decision,
            messages_compacted: to_compact.len(),
            compaction_input_tokens: input_tokens,
            compaction_output_tokens: output_tokens,
            compaction_block: None,
        })
    }
}

#[async_trait]
impl Conversation for StandardConversation {
    fn limits(&self) -> &RunLimits {
        &self.limits
    }

    fn prompt_cache_key(&self) -> &str {
        self.prompt_cache_key.as_str()
    }

    fn clone_box(&self) -> Box<dyn Conversation> {
        Box::new(Self {
            prompt_cache_key: self.prompt_cache_key.clone(),
            history: self.history.clone(),
            next_prompt: self.next_prompt.clone(),
            preserve_reasoning_in_history: self.preserve_reasoning_in_history,
            last_text: self.last_text.clone(),
            last_prompt_tokens: self.last_prompt_tokens,
            finalized_messages: self.finalized_messages.clone(),
            compacted_prefix: self.compacted_prefix,
            automatic_compaction: self.automatic_compaction.clone(),
            task_prompt: self.task_prompt.clone(),
            retained_content: self.retained_content.clone(),
            awaiting_compaction_tokens: self.awaiting_compaction_tokens,
            limits: self.limits.clone(),
            backend: self.backend.clone(),
            local_summarizer: self.local_summarizer,
            request_context: self.request_context.clone(),
        })
    }

    fn set_request_backend(&mut self, backend: Option<Arc<dyn Backend>>) {
        self.backend = backend;
        self.request_context = None;
    }

    fn set_request_context(&mut self, context: ResolvedRequestContext) {
        self.request_context = Some(context);
    }

    #[cfg(test)]
    fn as_standard_mut(&mut self) -> Option<&mut StandardConversation> {
        Some(self)
    }

    fn request_provider(&self) -> Option<&str> {
        self.backend.as_ref().map(|backend| backend.name())
    }

    fn request_context(&self) -> Option<ResolvedRequestContext> {
        self.request_context.clone()
    }

    fn retain_content(&mut self, item: RetainedContent) {
        if let Some(index) = self
            .retained_content
            .iter()
            .position(|old| old.key == item.key)
        {
            self.retained_content.remove(index);
        }
        self.retained_content.push(item);
    }

    fn retained_content(&self) -> &[RetainedContent] {
        &self.retained_content
    }

    fn record_prose(&mut self, text: &str) {
        if !text.is_empty() {
            self.last_text = text.to_string();
        }
    }

    fn observe_prompt_tokens(&mut self, input_tokens: Option<u64>) {
        let Some(tokens) = input_tokens else {
            return;
        };
        self.last_prompt_tokens = Some(tokens);
        if self.history.is_empty()
            && tokens > self.limits.compaction_threshold_tokens
            && self.automatic_compaction.is_enabled()
        {
            self.automatic_compaction.disable();
            log::info!(
                "compaction: run={:?} automatic disabled: first prompt of {} tokens exceeds threshold of {}",
                self.loop_corr_id().and_then(CorrId::run),
                tokens,
                self.limits.compaction_threshold_tokens
            );
        }
        if self.awaiting_compaction_tokens {
            self.awaiting_compaction_tokens = false;
            if tokens > self.limits.compaction_threshold_tokens {
                self.automatic_compaction.disable();
                log::warn!(
                    "compaction: run={:?} automatic disabled: compacted prompt still exceeds threshold",
                    self.loop_corr_id().and_then(CorrId::run)
                );
            }
        }
    }

    fn record_turn(
        &mut self,
        text: &str,
        reasoning_items: &[Reasoning],
        tool_calls: &[ToolCall],
        input_tokens: Option<u64>,
        origin: Option<Origin>,
    ) {
        let response = assistant_tool_message(
            text,
            reasoning_items,
            tool_calls,
            self.preserve_reasoning_in_history,
            origin,
        );
        self.next_prompt.commit(&mut self.history, response);
        self.observe_prompt_tokens(input_tokens);
    }

    fn finish_turn(&mut self, results: Vec<Message>) {
        self.next_prompt = PendingPrompt::after_tools(results);
    }

    fn record_interrupted_response(&mut self, text: String, reasoning: &[Reasoning]) {
        self.next_prompt.commit_interrupted(
            &mut self.history,
            &text,
            reasoning,
            self.preserve_reasoning_in_history,
        );
    }

    async fn render_turn(
        &mut self,
        _nested: bool,
        system_prompt: Option<String>,
    ) -> Result<TurnScript, TurnScriptError> {
        let combined_system = system_prompt;
        let mut absorbed_tool_results = None;
        // Auto-compact when the previous turn's prompt grew past the
        // configured token threshold, before the byte-size gate below.
        let threshold = self.limits.compaction_threshold_tokens;
        if let Some(tokens) = self.last_prompt_tokens {
            if self.automatic_compaction.is_enabled() && tokens > threshold {
                let corr_id = self.loop_corr_id().cloned();
                let (tool_results, remaining) = self.next_prompt.split_tool_results();
                let mut messages = self.history.clone();
                messages.extend(tool_results.iter().cloned());
                let protected_suffix = usize::from(tool_results.is_some());
                match self
                    .compact_messages(
                        messages,
                        protected_suffix,
                        true,
                        combined_system.as_deref(),
                        corr_id.as_ref(),
                    )
                    .await
                {
                    Ok(_) => {
                        self.compacted_prefix = true;
                        self.awaiting_compaction_tokens = true;
                        absorbed_tool_results = tool_results;
                        self.history.push(Message::user(&self.task_prompt));
                        self.next_prompt = remaining;
                    }
                    Err(failure) => {
                        self.automatic_compaction.disable();
                        let run = format!("{:?}", corr_id.as_ref().and_then(CorrId::run));
                        log::warn!("compaction: run={run} automatic disabled: {failure}");
                    }
                }
                self.last_prompt_tokens = None;
            }
        }

        let next_user_prompt = self.next_prompt.for_request();

        // Coarse prompt-size gate: sum text byte lengths of all messages
        // (including system prompt) and reject oversized turns before the
        // model ever sees them.
        let limit = self.limits.max_prompt_bytes;
        let sys_bytes = combined_system
            .as_ref()
            .map(|s| s.len() as u64)
            .unwrap_or(0);
        let actual: u64 = sys_bytes
            + self
                .history
                .iter()
                .chain(std::iter::once(&next_user_prompt))
                .map(crate::clients::conversation::message_text_byte_len)
                .sum::<u64>();
        if actual > limit {
            return Err(TurnScriptError::TooLarge { limit, actual });
        }

        Ok(TurnScript {
            messages: self.history.clone(),
            system_prompt: combined_system,
            next_user_prompt,
            absorbed_tool_results,
        })
    }

    fn finalize(
        &mut self,
        turn: usize,
        text: &str,
        reasoning_items: &[Reasoning],
        done: Option<&ToolCall>,
    ) -> RunArtifact {
        let mut messages = self.history.clone();
        messages.push(self.next_prompt.for_request());
        let final_text = if text.trim().is_empty() {
            done.and_then(|tc| {
                tc.function
                    .arguments
                    .get("summary")
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string)
            })
            .unwrap_or_else(|| self.last_text.clone())
        } else {
            text.to_string()
        };
        let tool_slice: &[ToolCall] = done.map(std::slice::from_ref).unwrap_or(&[]);
        messages.push(assistant_tool_message(
            text,
            reasoning_items,
            tool_slice,
            self.preserve_reasoning_in_history,
            None,
        ));
        if let Some(done_tc) = done {
            let done_ledger = format!(
                "[turn {}]: Done {}",
                turn,
                done_tc
                    .function
                    .arguments
                    .get("summary")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
            );
            messages.push(done_user_message(
                &done_ledger,
                done_tc.id.clone(),
                done_tc.function.name.clone(),
                "Done accepted.",
            ));
        }
        self.finalized_messages = Some(messages.clone());
        RunArtifact {
            messages,
            final_text,
        }
    }

    fn fork(&self) -> Box<dyn Conversation> {
        let mut history = self.history.clone();
        // The caller appends the current-turn assistant tool-call to history
        // before forking. Carrying it into the child without its still-unknown
        // tool results would leave an unmatched assistant tool-use, so drop only
        // the assistant message — the preceding user prompt (the original task)
        // must stay so the child receives the promised parent context.
        if matches!(history.last(), Some(Message::Assistant(_))) {
            history.pop();
        }
        Box::new(Self {
            prompt_cache_key: PromptCacheKey::new(),
            history,
            next_prompt: PendingPrompt::default(),
            // Fork children start with empty last_text — matching the old
            // prepopulated_messages semantics where only raw messages were
            // carried forward.
            preserve_reasoning_in_history: self.preserve_reasoning_in_history,
            last_text: String::new(),
            last_prompt_tokens: None,
            finalized_messages: None,
            compacted_prefix: false,
            automatic_compaction: AutomaticCompactionGate::new(),
            task_prompt: String::new(),
            retained_content: self.retained_content.clone(),
            awaiting_compaction_tokens: false,
            limits: self.limits.clone(),
            backend: self.backend.clone(),
            local_summarizer: self.local_summarizer,
            request_context: None,
        })
    }

    fn spawn_child(&self, prompt: &str) -> Box<dyn Conversation> {
        Box::new(Self::new(
            prompt,
            self.preserve_reasoning_in_history,
            None,
            self.backend.clone(),
            self.limits.clone(),
        ))
    }

    fn install_task_prompt(&mut self, prompt: &str) {
        self.task_prompt = prompt.to_owned();
        self.set_next_prompt(prompt);
    }

    fn set_next_prompt(&mut self, prompt: &str) {
        self.next_prompt = PendingPrompt::new(Message::user(prompt));
    }

    fn set_preserve_reasoning(&mut self, preserve: bool) {
        self.preserve_reasoning_in_history = preserve;
    }

    fn inject_operator(&mut self, text: &str) {
        self.next_prompt.inject_operator(text);
    }

    fn done_rejected(
        &mut self,
        text: &str,
        reasoning_items: &[Reasoning],
        tool_calls: &[ToolCall],
        results: Vec<Message>,
        next_prompt: Message,
    ) {
        self.record_turn(text, reasoning_items, tool_calls, None, None);
        self.history.extend(results);
        self.next_prompt = PendingPrompt::new(next_prompt);
    }

    fn history_len(&self) -> usize {
        self.finalized_messages
            .as_ref()
            .map_or(self.history.len(), Vec::len)
    }

    fn messages_from(&self, start: usize) -> Vec<Message> {
        if let Some(ref finalized) = self.finalized_messages {
            return finalized.get(start..).unwrap_or_default().to_vec();
        }
        self.next_prompt.messages_from(&self.history, start)
    }

    fn compacted_prefix(&self) -> bool {
        self.compacted_prefix
    }
}

#[cfg(test)]
mod tests {
    use crate::config::RunLimits;
    use rig_core::completion::message::{AssistantContent, AssistantMessage, UserContent};
    use rig_core::completion::Message;

    use crate::clients::agent::agent_loop::*;
    use crate::clients::cancel::CancelToken;
    use crate::clients::interactive::InteractiveSession;
    use crate::conversation::new_blank_conversation;

    #[derive(Default)]
    struct LocalBackend(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl crate::clients::backend::Backend for LocalBackend {
        async fn run(
            &self,
            _: crate::clients::backend::RunParams,
            _: InteractiveSession,
        ) -> Result<crate::clients::protocol::CompletedRun, crate::clients::error::ClientError>
        {
            panic!("compaction tests must not call a model")
        }
        fn name(&self) -> &'static str {
            "test"
        }
        fn model(&self) -> &str {
            "model"
        }
        fn supports_compaction(&self) -> bool {
            true
        }
        async fn compact(
            &self,
            messages: &[Message],
            context: &crate::clients::compaction::ResolvedRequestContext,
        ) -> Result<
            Option<crate::clients::protocol::CompactionResult>,
            crate::clients::error::ClientError,
        > {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            assert!(!messages.is_empty());
            assert_eq!(context.provider, "test");
            Err(crate::clients::error::ClientError::ApiServerError {
                message: "server failure".into(),
            })
        }
    }

    fn compactable() -> (super::StandardConversation, std::sync::Arc<LocalBackend>) {
        use crate::clients::conversation::Conversation;
        let backend = std::sync::Arc::new(LocalBackend::default());
        let mut conversation = super::StandardConversation::new(
            "original task",
            false,
            Some(vec![Message::user("old"), Message::assistant("answer")]),
            Some(backend.clone()),
            RunLimits {
                compaction_threshold_tokens: 10,
                ..Default::default()
            },
        );
        conversation.set_request_context(crate::clients::compaction::ResolvedRequestContext {
            usage_attribution: Some(crate::clients::compaction::UsageAttribution {
                route: crate::events::EventRoute::new(
                    crate::events::CorrId::new().with_run("standard-compaction"),
                    crate::events::EventContext::default(),
                ),
                agent_id: "test".into(),
            }),
            prompt_cache_key: None,
            provider: "test".into(),
            model: "model".into(),
            system: None,
            tools: vec![],
            extra: None,
            temperature: None,
            max_tokens: None,
        });
        (conversation, backend)
    }

    #[tokio::test]
    async fn automatic_compaction_does_not_retry_after_no_useful_reduction() {
        use crate::clients::conversation::Conversation;
        let (mut conversation, backend) = compactable();
        conversation.record_turn("answer", &[], &[], Some(11), None);
        conversation.finish_turn(vec![]);
        conversation.set_local_summarizer(|_, _, _, _, _, _| {
            Box::pin(async { Ok((Message::user("handoff"), None, None)) })
        });
        let turn = conversation.render_turn(false, None).await.unwrap();
        assert_eq!(
            turn.messages,
            vec![Message::user("handoff"), Message::user("original task")]
        );
        conversation.record_turn("answer", &[], &[], Some(11), None);
        conversation.finish_turn(vec![]);
        conversation.set_local_summarizer(|_, _, _, _, _, _| {
            panic!("no useful reduction must disable further automatic compaction")
        });
        let before = conversation.messages();
        conversation.render_turn(false, None).await.unwrap();
        assert_eq!(conversation.messages(), before);
        assert_eq!(backend.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn automatic_failure_is_atomic_and_disables_retries_but_not_manual() {
        use crate::clients::conversation::Conversation;
        let (mut conversation, backend) = compactable();
        conversation.record_turn("answer", &[], &[], Some(11), None);
        conversation.finish_turn(vec![Message::tool_result(
            rig_core::completion::message::CallId::from_wire("pending"),
            rig_core::completion::message::ToolName::new("Read").unwrap(),
            "pending evidence",
        )]);
        conversation.inject_operator("correction");
        let before = conversation.messages();
        let pending = conversation.next_prompt.for_request();
        conversation.set_local_summarizer(|_, _, _, _, _, _| {
            Box::pin(async {
                Err(super::LocalCompactionReason::RequestFailed(
                    "test failure".into(),
                ))
            })
        });
        conversation.render_turn(false, None).await.unwrap();
        assert_eq!(conversation.messages(), before);
        assert_eq!(conversation.next_prompt.for_request(), pending);
        assert_eq!(backend.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        conversation.set_local_summarizer(|_, _, _, _, _, _| {
            panic!("failed compaction must not retry local summarization")
        });
        for _ in 0..2 {
            conversation.record_turn("another answer", &[], &[], Some(11), None);
            conversation.finish_turn(vec![]);
            let pending = conversation.next_prompt.for_request();
            let before = conversation.messages();
            let turn = conversation.render_turn(false, None).await.unwrap();
            assert_eq!(conversation.messages(), before);
            assert_eq!(turn.next_user_prompt, pending);
        }
        assert_eq!(backend.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        conversation.set_local_summarizer(|_, _, _, _, _, _| {
            Box::pin(async { Ok((Message::user("manual handoff"), None, None)) })
        });
        conversation
            .compact(None, &crate::events::CorrId::new().with_run("manual"))
            .await
            .unwrap();
        assert_eq!(
            conversation.committed_history(),
            vec![Message::user("manual handoff")]
        );
    }

    #[tokio::test]
    async fn prompt_cache_key_lifetime() {
        use super::StandardConversation;
        use crate::clients::conversation::Conversation;

        let mut conversation = StandardConversation::new(
            "private prompt\r\n",
            false,
            None,
            None,
            RunLimits::default(),
        );
        let key = conversation.prompt_cache_key().to_owned();
        assert_eq!(uuid::Uuid::parse_str(&key).unwrap().get_version_num(), 4);
        assert!(http::HeaderValue::from_str(&key).is_ok());
        assert_ne!(
            key,
            StandardConversation::new(
                "private prompt\r\n",
                false,
                None,
                None,
                RunLimits::default()
            )
            .prompt_cache_key()
        );
        assert_eq!(key, conversation.clone_box().prompt_cache_key());
        let fork = conversation.fork();
        let child = conversation.spawn_child("child");
        assert_ne!(key, fork.prompt_cache_key());
        assert_ne!(key, child.prompt_cache_key());
        assert_ne!(fork.prompt_cache_key(), child.prompt_cache_key());

        conversation.render_turn(false, None).await.unwrap();
        conversation.record_turn("answer", &[], &[], None, None);
        conversation.finish_turn(vec![]);
        conversation.set_next_prompt("continuation");
        conversation.inject_operator("operator");
        conversation.set_preserve_reasoning(true);
        conversation.set_request_backend(None);
        assert_eq!(key, conversation.prompt_cache_key());
        conversation.commit_compaction(Message::user("summary"));
        assert_eq!(key, conversation.prompt_cache_key());
        conversation.finalize(2, "finished", &[], None);
        assert_eq!(key, conversation.prompt_cache_key());
        assert_eq!(key, conversation.clone_box().prompt_cache_key());
    }

    fn retained(key: &str, text: &str) -> crate::clients::conversation::RetainedContent {
        crate::clients::conversation::RetainedContent {
            key: key.into(),
            text: text.into(),
        }
    }

    #[tokio::test]
    async fn retained_content_compaction_budget() {
        use crate::clients::conversation::Conversation;
        use crate::conversation::compaction::CompactionFailure;

        for threshold in [45_000, 150_000] {
            let (mut conversation, _) = compactable();
            conversation.limits.compaction_threshold_tokens = threshold;
            for key in ["z", "y", "x", "w", "v", "u", "t"] {
                let text = if key == "y" {
                    "y".repeat(100)
                } else {
                    "a".repeat(25_000)
                };
                conversation.retain_content(retained(key, &text));
            }
            conversation.retain_content(retained("z", &"é".repeat(10_001)));
            conversation.retain_content(retained("newest", &"界".repeat(6_667)));
            conversation.set_local_summarizer(|_, _, _, _, _, _| {
                Box::pin(async { Ok((Message::assistant("summary"), None, None)) })
            });
            let corr_id = crate::events::CorrId::new().with_run("retained-budget");
            conversation.compact(Some("base"), &corr_id).await.unwrap();
            let mut expected = Vec::new();
            if threshold > 100_000 {
                for key in ["v", "u", "t"] {
                    expected.push(retained(key, &"a".repeat(20_000)));
                }
            }
            expected.push(retained("z", &"é".repeat(10_000)));
            expected.push(retained("newest", &"界".repeat(6_666)));
            assert_eq!(conversation.retained_content(), expected);
            let history = conversation.committed_history();
            assert_eq!(history.len(), 2);
            assert_eq!(history[0], Message::assistant("summary"));
            let Message::User { content } = &history[1] else {
                panic!("expected retained content in a user message");
            };
            let contents: Vec<_> = content.iter().collect();
            let [UserContent::Text(text)] = contents.as_slice() else {
                panic!("expected one user text");
            };
            let mut tail = text.text.as_str();
            for item in expected.iter().rev() {
                let start = tail.find(&item.text).expect("missing retained text");
                tail = &tail[start + item.text.len()..];
            }
            assert!(!text.text.contains(&"y".repeat(100)));
            assert!(matches!(
                conversation.compact(Some("base"), &corr_id).await,
                Err(CompactionFailure::NothingToCompact)
            ));
            assert_eq!(conversation.retained_content(), expected);
        }

        let (mut conversation, _) = compactable();
        let embedded = "Retained instructions in the current message.\n".repeat(1_000);
        let prefix = "p".repeat(20_000);
        let prefix_only = format!("{prefix} is not the whole item");
        conversation.install_task_prompt(&format!(
            "Preamble\n---\n{embedded}\n{prefix}\n---\nOperator text"
        ));
        conversation.retain_content(retained("embedded", &embedded));
        conversation.retain_content(retained("over-budget", &"x".repeat(25_000)));
        conversation.retain_content(retained("kept", "older"));
        conversation.retain_content(retained("prefix-only", &prefix_only));
        conversation.record_turn("answer", &[], &[], Some(11), None);
        conversation.finish_turn(vec![]);
        conversation.set_local_summarizer(|_, _, _, _, _, _| {
            Box::pin(async { Ok((Message::assistant("summary"), None, None)) })
        });

        let turn = conversation.render_turn(false, None).await.unwrap();
        let request = turn
            .messages
            .iter()
            .chain(std::iter::once(&turn.next_user_prompt))
            .filter_map(|message| match message {
                Message::User { .. } => Some(user_message_text(message)),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(request.matches(&embedded).count(), 1);
        assert_eq!(request.matches(&prefix).count(), 1);
        assert!(request.contains("older"));
        assert_eq!(
            conversation.retained_content(),
            vec![
                retained("embedded", &embedded),
                retained("kept", "older"),
                retained("prefix-only", &prefix),
            ]
        );
    }

    #[tokio::test]
    async fn copies_inherit_prompt_limit() {
        use super::StandardConversation;
        use crate::clients::conversation::{Conversation, TurnScriptError};

        let limits = RunLimits {
            max_prompt_bytes: 4,
            ..RunLimits::default()
        };
        let conversation = StandardConversation::new("12345", false, None, None, limits);
        let mut copies = [
            conversation.clone_box(),
            conversation.fork(),
            conversation.spawn_child("12345"),
        ];
        for copy in &mut copies {
            copy.set_next_prompt("12345");
            assert!(matches!(
                copy.render_turn(false, None).await,
                Err(TurnScriptError::TooLarge {
                    limit: 4,
                    actual: 5
                })
            ));
        }
    }

    fn user_message_text(message: &Message) -> String {
        match message {
            Message::User { content } => content
                .iter()
                .filter_map(|c| match c {
                    UserContent::Text(t) => Some(t.text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join(""),
            _ => String::new(),
        }
    }

    #[test]
    fn interrupted_reasoning_only_respects_backend_replay_setting() {
        let reasoning = rig_core::message::Reasoning::new("sealed payload");
        for preserve in [false, true] {
            let mut expected = vec![Message::user("original")];
            if preserve {
                expected.push(Message::Assistant(AssistantMessage::new(vec![
                    AssistantContent::Reasoning(reasoning.clone()),
                ])));
            }
            for blank in ["", " \n"] {
                let mut conv = new_blank_conversation("original", preserve, None);
                conv.record_interrupted_response(blank.into(), std::slice::from_ref(&reasoning));
                assert_eq!(conv.messages(), expected);
            }
        }
    }

    #[tokio::test]
    async fn correction_before_output_keeps_pending_tool_result_once() {
        use rig_core::message::{ToolCall, ToolFunction, ToolName};

        let call = ToolCall::from_wire(
            "done",
            ToolFunction::new(ToolName::new("Done").unwrap(), serde_json::json!({})),
        );
        let result = Message::tool_result(call.id.clone(), call.function.name.clone(), "rejected");
        let mut conv = new_blank_conversation("original", false, None);
        conv.done_rejected("", &[], std::slice::from_ref(&call), vec![], result.clone());
        conv.record_interrupted_response(String::new(), &[]);
        conv.inject_operator("Try this instead.");

        let script = conv.render_turn(false, None).await.unwrap();
        assert_eq!(
            script.messages,
            [
                Message::user("original"),
                Message::Assistant(AssistantMessage::new(vec![AssistantContent::ToolCall(
                    call
                ),])),
            ]
        );
        let Message::User { mut content } = result else {
            unreachable!()
        };
        content.push(UserContent::text("\n\n[operator]: Try this instead."));
        assert_eq!(script.next_user_prompt, Message::User { content });
    }

    // Override test_ctx to use StandardConversation (context-aware) instead of
    // the ConversationStub that agent_loop tests use.
    fn test_ctx(cwd: Option<std::path::PathBuf>) -> crate::clients::agent::agent_loop::RunContext {
        let mut ctx = crate::clients::agent::agent_loop::test_ctx(cwd);
        ctx.prepopulated_conversation = new_blank_conversation("hi", false, None);
        ctx
    }

    /// A parent agent-loop turn with prior assistant/tool-result history that
    /// emits `Task(kind="Fork")` must hand the child the snapshot of that
    /// history (including the current user prompt), followed by the Fork
    /// prompt, in exact order. This exercises the agent-loop snapshot path and
    /// the `tools::invoke` handoff rather than calling the task runner directly.
    #[tokio::test]
    async fn fork_child_receives_parent_history_then_fork_prompt() {
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};

        let dir = tempfile::tempdir().unwrap();
        let note = dir.path().join("note.txt");
        std::fs::write(&note, "hello from parent").unwrap();

        let read_call = MockStreamEvent::tool_call(
            "r1",
            "Read",
            serde_json::json!({ "file_path": note.to_str().unwrap() }),
        );
        let fork_call = MockStreamEvent::tool_call(
            "f1",
            "Task",
            serde_json::json!({"kind": "Fork", "prompt": "finish as fork"}),
        );
        let done_call = |id: &str, summary: &str| {
            MockStreamEvent::tool_call(id, "Done", serde_json::json!({ "summary": summary }))
        };

        // One model drives every loop: parent Read turn, parent Fork turn,
        // forked child turn, then parent wrap-up turn.
        let model = MockCompletionModel::from_stream_turns([
            vec![
                read_call,
                MockStreamEvent::final_response_with_default_usage(),
            ],
            vec![
                fork_call,
                MockStreamEvent::final_response_with_default_usage(),
            ],
            vec![
                MockStreamEvent::text("fork reply"),
                done_call("d2", "fork reply"),
                MockStreamEvent::final_response_with_default_usage(),
            ],
            vec![
                MockStreamEvent::text("parent done"),
                done_call("d1", "parent done"),
                MockStreamEvent::final_response_with_default_usage(),
            ],
        ]);
        let mut ctx = test_ctx(Some(dir.path().to_path_buf()));
        ctx.idle_timeout = 5.0;
        ctx.params.idle_timeout = Some(5.0);

        run_agent_loop(
            model.clone().erase(),
            "parent go",
            ctx,
            CancelToken::new(),
            loop_opts(None),
            InteractiveSession::unattached(),
        )
        .await
        .unwrap();

        let requests = model.requests();
        let fork_req = requests
            .iter()
            .find(|req| {
                matches!(
                    req.chat_history.first().map(|m| m.as_ref()),
                    Some(Message::System { content })
                        if content.contains("This is a forked child agent")
                )
            })
            .expect("the forked child must issue its own request");

        let history = &fork_req.chat_history;
        // The child inherits the parent's conversation as static history:
        // system + User(stage_prompt) + Assistant(tool_call) +
        // User(tool_result + Continue. + fork prompt) = 4 messages.
        assert_eq!(history.len(), 4, "unexpected fork history: {history:#?}");

        // Fork system prompt leads the child history.
        assert!(matches!(
            history[0].as_ref(),
            Message::System { content }
                if content.contains("<tools>") && content.contains("Do not call")
        ));

        // Inherited parent conversation — the fork prompt is the last message.
        assert!(
            history
                .iter()
                .any(|m| matches!(m.as_ref(), Message::Assistant(_))),
            "history must contain an assistant message"
        );
        assert!(
            history.iter().any(|m| matches!(m.as_ref(), Message::User { content } if content.iter().any(|c| matches!(c, UserContent::ToolResult(_))))),
            "history must contain a tool result"
        );
        // The Fork prompt is the last message in chat_history.
        assert!(
            user_message_text(history.last().unwrap()).contains("finish as fork"),
            "last message should be fork prompt: {:?}",
            history.last()
        );
    }

    /// A Scout child's successful Read evidence must reach the parent's
    /// durable Task tool result, while failed reads and their errors must not.
    #[tokio::test]
    async fn scout_read_observations_ride_the_task_tool_result() {
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};

        use std::collections::HashMap;

        let dir = tempfile::tempdir().unwrap();
        let note = dir.path().join("note.txt");
        std::fs::write(&note, "evidence-from-child").unwrap();
        let missing = dir.path().join("missing-evidence.txt");

        let task_call = MockStreamEvent::tool_call(
            "t1",
            "Task",
            serde_json::json!({ "kind": "Scout", "prompt": "inspect note.txt" }),
        );
        let done_call = |id: &str, summary: &str| {
            MockStreamEvent::tool_call(id, "Done", serde_json::json!({ "summary": summary }))
        };

        let parent = MockCompletionModel::from_stream_turns([
            vec![
                task_call,
                MockStreamEvent::final_response_with_default_usage(),
            ],
            vec![
                done_call("d1", "outer done"),
                MockStreamEvent::final_response_with_default_usage(),
            ],
        ]);
        let child = MockCompletionModel::from_stream_turns([
            vec![
                MockStreamEvent::tool_call(
                    "r-missing",
                    "Read",
                    serde_json::json!({ "file_path": missing.to_str().unwrap() }),
                ),
                MockStreamEvent::final_response_with_default_usage(),
            ],
            vec![
                MockStreamEvent::tool_call(
                    "r1",
                    "Read",
                    serde_json::json!({ "file_path": note.to_str().unwrap() }),
                ),
                MockStreamEvent::final_response_with_default_usage(),
            ],
            vec![
                MockStreamEvent::text("scout result"),
                done_call("d2", "scout result"),
                MockStreamEvent::final_response_with_default_usage(),
            ],
        ]);

        let child_handle = child.clone();
        let factory: crate::clients::agent::task::TaskModelFactory =
            crate::clients::agent::task_models::sync_factory(move |_spec: &str| {
                Ok(crate::clients::agent::task::TaskModel {
                    model: child_handle.clone().erase(),
                    event_model: None,
                    backend: None,
                    temperature: None,
                    max_tokens: None,
                    extra: None,
                    preserve_reasoning: None,
                })
            });
        let selector = crate::clients::agent::task::TaskModelSelector::new(
            HashMap::from([(crate::task_kind::TaskKind::Scout, "openai/mini".to_string())]),
            factory,
        )
        .expect("configured");

        let mut ctx = test_ctx(Some(dir.path().to_path_buf()));
        ctx.idle_timeout = 5.0;
        ctx.params.idle_timeout = Some(5.0);
        ctx.params.task_models = Some(selector);

        run_agent_loop(
            parent.clone().erase(),
            "go",
            ctx,
            CancelToken::new(),
            loop_opts(None),
            InteractiveSession::unattached(),
        )
        .await
        .unwrap();

        // The parent's second request must carry the child's Read evidence
        // inside the Task tool result (durable history).
        let requests = parent.requests();
        let parent_history = &requests.last().unwrap().chat_history;
        let task_result = parent_history
            .iter()
            .flat_map(|m| match m.as_ref() {
                Message::User { content } => content
                    .iter()
                    .filter_map(|c| match c {
                        UserContent::ToolResult(r) => Some(
                            r.content
                                .iter()
                                .filter_map(|rc| match rc {
                                    rig_core::completion::message::ToolResultContent::Text(t) => {
                                        Some(t.text.clone())
                                    }
                                    _ => None,
                                })
                                .collect::<String>(),
                        ),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
                _ => vec![],
            })
            .find(|t| t.contains("scout result"))
            .expect("task result must reach the parent history");
        assert!(
            task_result.contains("evidence-from-child"),
            "child Read evidence must ride the Task tool result, got: {task_result}"
        );
        assert!(
            !task_result.contains(missing.to_str().unwrap()),
            "failed Read path must not ride the Task tool result, got: {task_result}"
        );
    }

    /// A reasoning-only turn (reasoning deltas but no text and no tool call)
    /// must still record an assistant message carrying the structured
    /// reasoning item before nudging with "Continue.". Dropping it would both
    /// omit the item from the next request and leave two consecutive user
    /// messages — breaking the replay invariant the provider relies on.
    #[tokio::test]
    async fn loop_replays_reasoning_item_on_reasoning_only_turn() {
        let dir = std::env::temp_dir().join(format!(
            "gremlins-oa-reasoning-only-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        // Turn 0: reasoning only (rs_0), no text, no tool call — the loop
        // records the reasoning item and continues with "Continue.".
        // Turn 1: Done. The second request must carry the reasoning text as an
        // assistant message, not as two consecutive user messages.
        let model = rig_core::test_utils::MockCompletionModel::from_stream_turns([
            vec![
                rig_core::test_utils::MockStreamEvent::reasoning_delta_with_id("rs_0", "thinking"),
                rig_core::test_utils::MockStreamEvent::final_response_with_default_usage(),
            ],
            vec![
                rig_core::test_utils::MockStreamEvent::tool_call(
                    "done1",
                    "Done",
                    serde_json::json!({ "summary": "done" }),
                ),
                rig_core::test_utils::MockStreamEvent::final_response_with_default_usage(),
            ],
        ]);
        let mut ctx = test_ctx(Some(dir.clone()));
        ctx.idle_timeout = 5.0;
        ctx.params.idle_timeout = Some(5.0);
        let cancel = CancelToken::new();
        run_agent_loop(
            model.clone().erase(),
            "think then finish",
            ctx,
            cancel,
            loop_opts_preserve_reasoning(None),
            InteractiveSession::unattached(),
        )
        .await
        .unwrap();

        let reqs = model.requests();
        assert_eq!(reqs.len(), 2);
        let second = &reqs[1];

        // The reasoning-only turn must be replayed as an assistant message.
        let assistant = second
            .chat_history
            .iter()
            .find(|m| matches!(m.as_ref(), Message::Assistant(_)))
            .expect("second request carries the prior assistant turn");
        let Message::Assistant(ref msg) = assistant.as_ref() else {
            unreachable!()
        };
        // rig 0.46 replays another provider's reasoning block as plain text
        // unless the wire accepts foreign reasoning; either way the reasoning
        // text must lead the replayed turn. Pin the match to the expected
        // text so a regression that drops reasoning while emitting unrelated
        // text cannot pass.
        let reasoning = msg.content.iter().find_map(|c| match c {
            AssistantContent::Reasoning(r) => Some(r.text.clone()),
            AssistantContent::Text(t) if t.text == "thinking" => Some(t.text.clone()),
            _ => None,
        });
        assert_eq!(
            reasoning.as_deref(),
            Some("thinking"),
            "reasoning-only turn's reasoning text must survive into the replay"
        );

        // No two consecutive user messages: the assistant turn (with its
        // reasoning item) must sit between the original prompt and "Continue.".
        let mut prev_user = false;
        for m in &second.chat_history {
            match m.as_ref() {
                Message::User { .. } => {
                    assert!(
                        !prev_user,
                        "replayed history must not contain consecutive user messages"
                    );
                    prev_user = true;
                }
                _ => prev_user = false,
            }
        }
    }
}
