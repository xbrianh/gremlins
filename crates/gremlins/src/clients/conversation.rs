// ── conversation machinery ──────────────────────────────────────────────────

use async_trait::async_trait;
use rig_core::completion::message::{Reasoning, UserContent};
use rig_core::completion::Message;

/// A prompt moves into history with its assistant response. Once consumed,
/// the next request gets an ordinary continuation unless the operator injects
/// a new prompt first.
#[derive(Clone, Default)]
pub(crate) struct PendingPrompt(Option<Message>);

impl PendingPrompt {
    pub(crate) fn new(prompt: Message) -> Self {
        Self(Some(prompt))
    }

    fn continuation() -> Message {
        Message::user("Continue.")
    }

    pub(crate) fn for_request(&self) -> Message {
        self.0.clone().unwrap_or_else(Self::continuation)
    }

    /// Separate unseen results without changing the pending prompt.
    pub(crate) fn split_tool_results(&self) -> (Option<Message>, Self) {
        let Some(Message::User { content }) = &self.0 else {
            return (None, self.clone());
        };
        let (results, text): (Vec<_>, Vec<_>) = content
            .iter()
            .cloned()
            .partition(|block| matches!(block, UserContent::ToolResult(_)));
        if results.is_empty() {
            return (None, self.clone());
        }
        (
            Some(Message::User { content: results }),
            if text.is_empty() {
                Self::default()
            } else {
                Self::new(Message::User { content: text })
            },
        )
    }

    pub(crate) fn messages_from(&self, history: &[Message], start: usize) -> Vec<Message> {
        let mut messages = history.get(start..).unwrap_or_default().to_vec();
        if start <= history.len() {
            messages.extend(self.0.iter().cloned());
        }
        messages
    }

    /// Merge tool results into one pending prompt, rejecting unexpected message roles.
    ///
    /// # Panics
    /// Panics if any result is not a user message.
    pub(crate) fn after_tools(results: Vec<Message>) -> Self {
        let mut results = results.into_iter();
        let Some(mut prompt) = results.next() else {
            return Self::default();
        };
        let Message::User { content } = &mut prompt else {
            panic!("tool results must be user messages");
        };
        for result in results {
            let Message::User { content: blocks } = result else {
                panic!("tool results must be user messages");
            };
            content.extend(blocks);
        }
        Self::new(prompt)
    }

    pub(crate) fn commit(&mut self, history: &mut Vec<Message>, response: Message) {
        history.push(self.0.take().unwrap_or_else(Self::continuation));
        history.push(response);
    }

    pub(crate) fn commit_interrupted(
        &mut self,
        history: &mut Vec<Message>,
        text: &str,
        reasoning: &[Reasoning],
        preserve_reasoning: bool,
    ) {
        let text = if text.trim().is_empty() {
            if !preserve_reasoning || reasoning.is_empty() {
                return;
            }
            ""
        } else {
            text
        };
        let response =
            super::format::assistant_tool_message(text, reasoning, &[], preserve_reasoning, None);
        self.commit(history, response);
    }

    /// Append harness text without replacing pending instructions or tool results.
    pub(crate) fn append_notice(&mut self, text: &str) {
        if let Some(Message::User { content }) = &mut self.0 {
            content.push(UserContent::text(text));
        } else {
            self.0 = Some(Message::user(text));
        }
    }

    pub(crate) fn inject_operator(&mut self, text: &str) {
        let note = format!("[operator]: {text}");
        if let Some(Message::User { content }) = &mut self.0 {
            // Keep pending instructions and any uncommitted tool results.
            content.push(UserContent::text(format!("\n\n{note}")));
        } else {
            self.0 = Some(Message::user(note));
        }
    }
}

use rig_core::completion::message::Origin;

/// The transcript produced for one model turn.
#[derive(Clone, Debug)]
pub(crate) struct TurnScript {
    pub(crate) messages: Vec<rig_core::completion::Message>,
    pub(crate) system_prompt: Option<String>,
    /// Tool results absorbed by compaction, for the assessment transcript only.
    /// These must never be included in the outgoing model request.
    pub(crate) absorbed_tool_results: Option<Message>,
    /// The final user prompt, ready to hand to [`CompletionRequest::new`].
    /// This is a full [`Message`] (not a flat `String`) so any
    /// [`ToolResult`] content blocks that ride on a Done-rejection or
    /// operator-injected next-prompt survive into the outgoing request.
    pub(crate) next_user_prompt: rig_core::completion::Message,
}

/// Errors that can occur while rendering a turn script.
#[derive(Debug)]
pub(crate) enum TurnScriptError {
    /// The assembled prompt exceeds the configured byte ceiling.
    TooLarge { limit: u64, actual: u64 },
}

impl std::fmt::Display for TurnScriptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TurnScriptError::TooLarge { limit, actual } => write!(
                f,
                "prompt size {actual} bytes exceeds configured limit of {limit} bytes"
            ),
        }
    }
}

impl std::error::Error for TurnScriptError {}

/// Coarse byte-length sum of a message's text content.
///
/// Used by `render_turn` for prompt-size gating. Tool-call arguments are
/// counted (via their JSON serialization), but image/audio content blocks,
/// tool-result images, and other non-text blobs pass through as `0` — the
/// gate is intentionally coarse, not a substitute for exact token counting.
pub(crate) fn message_text_byte_len(message: &rig_core::completion::Message) -> u64 {
    use rig_core::completion::message::{AssistantContent, ToolResultContent, UserContent};
    match message {
        rig_core::completion::Message::User { content } => content
            .iter()
            .map(|c| match c {
                UserContent::Text(t) => t.text.len() as u64,
                UserContent::ToolResult(r) => r
                    .content
                    .iter()
                    .map(|rc| match rc {
                        ToolResultContent::Text(t) => t.text.len() as u64,
                        _ => 0,
                    })
                    .sum(),
                _ => 0,
            })
            .sum(),
        rig_core::completion::Message::Assistant(ref msg) => msg
            .content
            .iter()
            .map(|c| match c {
                AssistantContent::Text(t) => t.text.len() as u64,
                AssistantContent::ToolCall(call) => call.function.arguments_json().len() as u64,
                _ => 0,
            })
            .sum(),
        rig_core::completion::Message::System { content } => content.len() as u64,
    }
}

/// The final snapshot of a completed agent run.
#[derive(Clone, Debug)]
pub(crate) struct RunArtifact {
    #[allow(dead_code)]
    pub(crate) messages: Vec<rig_core::completion::Message>,
    pub(crate) final_text: String,
}

/// Opaque routing identity, independent of prompts, models, and request context.
#[derive(Clone, Debug)]
pub(crate) struct PromptCacheKey(String);

impl PromptCacheKey {
    pub(crate) fn new() -> Self {
        Self(uuid::Uuid::new_v4().to_string())
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// Shared, in-memory compaction observations for one logical conversation.
/// Clones share this handle; independent descendants start with fresh state.
#[derive(Clone, Debug, Default)]
pub(crate) struct CompactionState(std::sync::Arc<std::sync::Mutex<CompactionObservations>>);

#[derive(Debug, Default)]
struct CompactionObservations {
    suppressed: bool,
    prompt_tokens: Option<u64>,
    saved_prompt_tokens: Option<u64>,
}

impl CompactionState {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn observe(&self, tokens: u64) {
        self.0.lock().unwrap().prompt_tokens = Some(tokens);
    }

    /// Claim an eligible observation before awaiting compaction.
    pub(crate) fn consume_if(&self, predicate: impl FnOnce(u64) -> bool) -> bool {
        let mut state = self.0.lock().unwrap();
        if state.suppressed || !state.prompt_tokens.is_some_and(predicate) {
            return false;
        }
        state.prompt_tokens = None;
        true
    }

    pub(crate) fn clear(&self) {
        self.0.lock().unwrap().prompt_tokens = None;
    }

    pub(crate) fn is_suppressed(&self) -> bool {
        self.0.lock().unwrap().suppressed
    }

    pub(crate) fn suppress(&self) {
        self.0.lock().unwrap().suppressed = true;
    }

    pub(crate) fn save_prompt_tokens(&self) {
        let mut state = self.0.lock().unwrap();
        state.saved_prompt_tokens = state.prompt_tokens;
    }

    pub(crate) fn restore_prompt_tokens(&self) {
        let mut state = self.0.lock().unwrap();
        state.prompt_tokens = state.saved_prompt_tokens;
    }
}

/// Verbatim content retained independently of compactable message history.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RetainedContent {
    pub(crate) key: String,
    pub(crate) text: String,
}

/// Owns agent-loop conversation state: durable [`Message`] history plus the
/// pending user prompt. The loop narrates what happened; the conversation
/// assembles the transcript.
#[async_trait]
pub(crate) trait Conversation: Send + Sync {
    fn limits(&self) -> &crate::config::RunLimits;

    /// Clone this conversation into a new heap allocation.
    fn clone_box(&self) -> Box<dyn Conversation>;

    /// Stable for this logical conversation, including clones and continuations.
    /// Forks and spawned children receive fresh identities. Test stubs may omit it.
    fn prompt_cache_key(&self) -> &str {
        ""
    }

    /// Insert or replace content by key, independently of message history.
    fn retain_content(&mut self, _item: RetainedContent) {}

    /// Borrow retained content from oldest to newest.
    fn retained_content(&self) -> &[RetainedContent] {
        &[]
    }

    /// Find the latest delivered rendering without changing its recency.
    fn retained_by_key(&self, key: &str) -> Option<&RetainedContent> {
        self.retained_content()
            .iter()
            .rev()
            .find(|item| item.key == key)
    }

    /// Whether this exact rendering has already been delivered for its key.
    fn contains_retained(&self, item: &RetainedContent) -> bool {
        self.retained_by_key(&item.key)
            .is_some_and(|old| old == item)
    }

    /// Observe a turn's prose with `Some` without committing it to history.
    /// `None` discards the fallback final-answer candidate.
    fn record_prose(&mut self, text: Option<&str>);

    /// Observe completed-response usage before completion handling, if reported.
    fn observe_prompt_tokens(&mut self, _input_tokens: Option<u64>) {}

    /// Record the assistant turn (text, reasoning, tool calls) into history.
    /// Implementations commit the pending user prompt before the assistant
    /// message so the transcript maintains the invariant that every assistant
    /// message is preceded by a user message.
    fn record_turn(
        &mut self,
        text: &str,
        reasoning_items: &[rig_core::completion::message::Reasoning],
        tool_calls: &[rig_core::completion::message::ToolCall],
        input_tokens: Option<u64>,
        origin: Option<Origin>,
    );

    /// Set the pending user prompt to the tool-result messages.
    fn finish_turn(&mut self, results: Vec<rig_core::completion::Message>);

    /// Commit the pending prompt and replayable output when an operator pauses
    /// the stream. With no text or replayable reasoning the prompt stays pending.
    fn record_interrupted_response(&mut self, text: String, reasoning: &[Reasoning]);

    /// Build the outgoing request for the current turn.
    ///
    /// Returns an error when the assembled messages exceed the configured
    /// prompt-size ceiling. Implementations may additionally mutate their
    /// history (for example, [`StandardConversation`] auto-compacts when the
    /// previous turn's prompt token count exceeded the configured threshold)
    /// before assembling the script.
    async fn render_turn(
        &mut self,
        system_prompt: Option<String>,
    ) -> Result<TurnScript, TurnScriptError>;

    /// Build the final transcript for a finished run.
    ///
    /// `done` carries the accepted `Done` tool call when the run completed via
    /// `Done`; it is `None` for the empty-turn-exhausted path. The returned
    /// [`RunArtifact`] contains the full durable message transcript plus the
    /// final assistant text result.
    fn finalize(
        &mut self,
        turn: usize,
        text: &str,
        reasoning_items: &[rig_core::completion::message::Reasoning],
        done: Option<&rig_core::completion::message::ToolCall>,
    ) -> RunArtifact;

    /// Produce a child conversation seeded from this conversation's history.
    fn fork(&self) -> Box<dyn Conversation>;

    /// Create a fresh child conversation with a clean message history and the
    /// given prompt. Used for Scout/Implement tasks.
    fn spawn_child(&self, _prompt: &str) -> Box<dyn Conversation>;

    /// Replace the pending user prompt (used to begin a freshly-forked child
    /// or set a continuation/reminder prompt).
    fn set_next_prompt(&mut self, prompt: &str);

    /// Install this run's task, independently of subsequent continuations.
    fn install_task_prompt(&mut self, prompt: &str) {
        self.set_next_prompt(prompt);
    }

    /// Append harness text as a user text part after any pending tool results.
    /// Preserve the pending prompt and leave committed history unchanged.
    /// Unlike operator injection, this adds no operator label or formatting.
    fn append_notice(&mut self, text: &str);

    /// Inject operator text from an interactive `Inject` command.
    fn inject_operator(&mut self, text: &str);

    /// Record a rejected `Done` turn (assistant turn + tool results + next prompt).
    fn done_rejected(
        &mut self,
        text: &str,
        reasoning_items: &[rig_core::completion::message::Reasoning],
        tool_calls: &[rig_core::completion::message::ToolCall],
        results: Vec<rig_core::completion::Message>,
        next_prompt: rig_core::completion::Message,
    );

    /// The committed history count, excluding any pending user prompt.
    /// Once finalized, counts the full finalized transcript.
    fn history_len(&self) -> usize;

    /// Clone only the transcript suffix starting at `start`, including any pending prompt.
    /// Returns an empty vector when `start` is past the transcript end.
    fn messages_from(&self, start: usize) -> Vec<rig_core::completion::Message>;

    /// The full durable message transcript (history + pending user prompt).
    fn messages(&self) -> Vec<rig_core::completion::Message> {
        self.messages_from(0)
    }

    /// Update the preserve-reasoning flag. Called by `LoopState::new` so that
    /// conversations built from raw messages (chat continuation) inherit the
    /// run's actual preserve-reasoning setting rather than a hardcoded `false`.
    fn set_preserve_reasoning(&mut self, _preserve: bool) {}

    /// Select the backend for subsequent requests, invalidating stale request context.
    fn set_request_backend(
        &mut self,
        _backend: Option<std::sync::Arc<dyn crate::clients::backend::Backend>>,
    ) {
    }

    fn set_request_context(
        &mut self,
        _context: crate::clients::compaction::ResolvedRequestContext,
    ) {
    }

    #[cfg(test)]
    fn as_standard_mut(
        &mut self,
    ) -> Option<&mut crate::conversation::standard::StandardConversation> {
        None
    }

    /// Provider responsible for this conversation's requests.
    fn request_provider(&self) -> Option<&str> {
        None
    }

    /// Resolved request inputs for persistence and later manual compaction.
    fn request_context(&self) -> Option<crate::clients::compaction::ResolvedRequestContext> {
        None
    }

    /// Whether a compaction pass during [`render_turn`] replaced the
    /// prefix (e.g. auto-compaction triggered by token threshold).
    /// Defaults to `false`; [`StandardConversation`] sets this when its
    /// auto-compaction path fires.
    fn compacted_prefix(&self) -> bool {
        false
    }
}

// `Box<dyn Conversation>` participates in struct cloning; delegate to `clone_box`.
impl Clone for Box<dyn Conversation> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

// `CompletedRun` derives `Debug`; the trait object needs a `Debug` impl.
impl std::fmt::Debug for dyn Conversation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Conversation")
    }
}

#[cfg(test)]
mod transcript_tests {
    use super::{Conversation, PendingPrompt};
    use crate::clients::naked_conversation::NakedConversation;
    use crate::conversation::standard::StandardConversation;
    use rig_core::completion::Message;

    fn assert_suffixes(conv: &dyn Conversation, expected: &[Message]) {
        assert_eq!(conv.messages(), expected);
        for start in 0..=expected.len() + 1 {
            assert_eq!(
                conv.messages_from(start),
                expected.get(start..).unwrap_or_default()
            );
        }
        assert!(conv.messages_from(usize::MAX).is_empty());
    }

    #[test]
    fn compaction_observation_consume_preserves_ineligible_counts() {
        let state = super::CompactionState::new();
        assert!(!state.consume_if(|_| panic!("absent observation")));
        state.observe(10);
        assert!(!state.consume_if(|_| false));
        assert!(!state.consume_if(|tokens| tokens > 10));
        assert_eq!(state.0.lock().unwrap().prompt_tokens, Some(10));
        state.observe(11);
        assert!(state.consume_if(|tokens| tokens > 10));
        assert!(!state.consume_if(|_| panic!("consumed observation")));
        state.observe(12);
        state.suppress();
        assert!(!state.consume_if(|_| panic!("suppressed observation")));
        assert_eq!(state.0.lock().unwrap().prompt_tokens, Some(12));
    }

    #[test]
    fn compaction_observation_has_one_concurrent_consumer() {
        let state = super::CompactionState::new();
        state.observe(11);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let state = state.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    state.consume_if(|tokens| tokens > 10)
                })
            })
            .collect();
        let consumed = handles
            .into_iter()
            .map(|handle| usize::from(handle.join().unwrap()))
            .sum::<usize>();
        assert_eq!(consumed, 1);
        assert!(!state.consume_if(|_| true));
        state.observe(20);
        assert!(state.consume_if(|tokens| tokens > 10));
    }

    #[tokio::test]
    async fn notices_preserve_pending_prompts_and_commit_with_responses() {
        use rig_core::completion::message::UserContent;

        let conversations: Vec<Box<dyn Conversation>> = vec![
            Box::new(NakedConversation::with_history(
                "task",
                vec![],
                crate::config::RunLimits::default(),
            )),
            Box::new(StandardConversation::new(
                "task",
                false,
                None,
                None,
                crate::config::RunLimits::default(),
            )),
        ];
        for mut conv in conversations {
            conv.append_notice("harness notice");
            conv.append_notice("another notice");
            let expected = Message::User {
                content: vec![
                    UserContent::text("task"),
                    UserContent::text("harness notice"),
                    UserContent::text("another notice"),
                ],
            };
            assert_eq!(conv.history_len(), 0);
            assert_suffixes(&*conv, std::slice::from_ref(&expected));
            let script = conv.render_turn(None).await.unwrap();
            assert!(script.messages.is_empty());
            assert_eq!(script.next_user_prompt, expected);

            conv.record_interrupted_response("response".into(), &[]);
            assert_eq!(conv.history_len(), 2);
            assert_eq!(conv.messages()[0], expected);
            conv.append_notice("next notice");
            assert_eq!(conv.history_len(), 2);
            assert_eq!(conv.messages_from(2), vec![Message::user("next notice")]);
        }
    }

    #[tokio::test]
    async fn notices_follow_tool_results_without_committing_history() {
        use rig_core::completion::message::{CallId, ToolName, UserContent};

        let mut conv = StandardConversation::new(
            "task",
            false,
            None,
            None,
            crate::config::RunLimits::default(),
        );
        conv.record_turn("response", &[], &[], None, None);
        let result = Message::tool_result(
            CallId::from_wire("read"),
            ToolName::new("Read").unwrap(),
            "evidence",
        );
        conv.finish_turn(vec![result.clone()]);
        let history = conv.messages_from(0)[..conv.history_len()].to_vec();
        conv.append_notice("harness notice");
        let Message::User { mut content } = result else {
            panic!("expected user message");
        };
        content.push(UserContent::text("harness notice"));
        let expected = Message::User { content };
        let script = conv.render_turn(None).await.unwrap();
        assert_eq!(conv.history_len(), history.len());
        assert_eq!(script.messages, history);
        assert_eq!(script.next_user_prompt, expected);
        assert_eq!(conv.messages_from(history.len()), vec![expected.clone()]);

        conv.record_turn("next response", &[], &[], None, None);
        assert_eq!(conv.history_len(), history.len() + 2);
        assert_eq!(conv.messages()[history.len()], expected);
    }

    #[test]
    fn empty_tool_results_use_plain_continuation() {
        assert_eq!(
            PendingPrompt::after_tools(vec![]).for_request(),
            Message::user("Continue.")
        );
    }

    #[test]
    #[should_panic(expected = "tool results must be user messages")]
    fn tool_results_reject_non_user_first_message() {
        PendingPrompt::after_tools(vec![
            Message::assistant("unexpected"),
            Message::user("result"),
        ]);
    }

    #[test]
    #[should_panic(expected = "tool results must be user messages")]
    fn tool_results_reject_non_user_later_message() {
        PendingPrompt::after_tools(vec![
            Message::user("result"),
            Message::assistant("unexpected"),
        ]);
    }

    #[test]
    fn transcript_ranges_cover_pending_committed_and_finalized_messages() {
        let history = vec![Message::user("previous")];
        let conversations: Vec<Box<dyn Conversation>> = vec![
            Box::new(NakedConversation::with_history(
                "stale",
                history.clone(),
                crate::config::RunLimits::default(),
            )),
            Box::new(StandardConversation::new(
                "stale",
                false,
                Some(history.clone()),
                None,
                crate::config::RunLimits::default(),
            )),
        ];
        for mut conv in conversations {
            assert_eq!(conv.history_len(), history.len());
            let boundary = conv.history_len();
            conv.set_next_prompt("current");
            assert_eq!(conv.messages_from(boundary), vec![Message::user("current")]);
            assert_suffixes(&*conv, &[history[0].clone(), Message::user("current")]);

            conv.record_interrupted_response("response".into(), &[]);
            let committed = conv.messages();
            assert_eq!(conv.history_len(), committed.len());
            assert_suffixes(&*conv, &committed);

            conv.set_next_prompt("finish");
            assert_eq!(conv.history_len(), committed.len());
            let artifact = conv.finalize(1, "finished", &[], None);
            assert_eq!(conv.history_len(), artifact.messages.len());
            assert_suffixes(&*conv, &artifact.messages);
        }
    }
}
