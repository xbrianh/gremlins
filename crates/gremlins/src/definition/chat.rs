//! A [`ChatDefinition`] implementing [`GremlinDefinition`] for the
//! persistent chat-session gremlin.
//!
//! Unlike [`StaticDefinition`], this is not a cursor over a static stage list —
//! it is a stage *factory*. Each call to [`next_stage`] consumes a pending
//! operator prompt (set by the supervisor via [`set_pending`]) and builds an
//! [`ExecutorStage::Agent`] on demand, named `chat-NNNN` (4-digit zero-padded
//! turn counter). When no prompt is pending, it returns [`ExecutorStage::Done`].
//!
//! [`StaticDefinition`]: super::StaticDefinition
//! [`next_stage`]: GremlinDefinition::next_stage
//! [`set_pending`]: ChatDefinition::set_pending

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use async_trait::async_trait;
use indexmap::IndexMap;

use crate::clients::conversation::{CompactionState, PromptCacheKey, RetainedContent};
use crate::executor::agent_runner::SANDBOX_ALLOW_ALL_KEY;
use crate::model_uri::ModelURI;
use crate::schemas::bootstrap::Bootstrap;
use crate::stage_spec::agent::Agent;
use crate::stage_spec::done_check::require_answer_text;

use super::{
    DefinitionError, ExecutorStage, GremlinDefinition, SessionCacheKey, SessionCompaction,
    TurnExtras,
};

#[derive(Debug, Clone)]
struct PendingTurn {
    prompt: String,
    model: ModelURI,
    system_prompt: String,
    task_models: Option<IndexMap<String, String>>,
    tool_hooks: Option<crate::config::StageHooks>,
    retained_content: Vec<RetainedContent>,
}

#[derive(Debug, Clone)]
struct Interruption {
    turn: Option<String>,
}

/// A stage-factory definition for the persistent chat-session gremlin.
///
/// State: a pending operator prompt (set by the supervisor before each turn),
/// a default model, a system prompt, and a zero-based turn counter. The first
/// `set_pending` + `next_stage` produces stage `chat-0001`; the artifact
/// written afterward is `conversation/0001.json`.
#[derive(Debug, Clone)]
pub struct ChatDefinition {
    /// The definition's identity — always `"chat"`.
    name: String,
    /// A placeholder path (chat definitions are never loaded from disk).
    path: PathBuf,
    /// The model used unless the stage declares its own.
    default_model: ModelURI,
    /// Shared by reconstructed conversations for this live session.
    prompt_cache_key: PromptCacheKey,
    /// Compaction observations and suppression last for this live session only.
    compaction_state: CompactionState,
    /// The base system prompt, carrying the repository-context block.
    /// Kept for potential fallback use; currently the supervisor always
    /// provides a per-turn system prompt via [`set_pending`].
    _system_prompt: String,
    /// Zero-based turn counter. Incremented by [`next_stage`].
    turn: usize,
    /// Operator input queued by the supervisor, consumed by the next
    /// `next_stage` call.
    pending: Option<PendingTurn>,
    /// Set when a soft interrupt ends the current turn. Cleared when the
    /// next `set_pending` call prepends the interrupt notice.
    interrupted: Option<Interruption>,
}

impl ChatDefinition {
    /// Create a fresh definition with no pending prompt.
    pub fn new(
        name: String,
        path: PathBuf,
        default_model: ModelURI,
        system_prompt: String,
    ) -> Self {
        Self {
            name,
            path,
            default_model,
            prompt_cache_key: PromptCacheKey::new(),
            compaction_state: CompactionState::new(),
            _system_prompt: system_prompt,
            turn: 0,
            pending: None,
            interrupted: None,
        }
    }

    pub(crate) fn prompt_cache_key(&self) -> PromptCacheKey {
        self.prompt_cache_key.clone()
    }

    pub(crate) fn compaction_state(&self) -> CompactionState {
        self.compaction_state.clone()
    }

    pub(crate) fn save_compaction_prompt_tokens(&self) {
        self.compaction_state.save_prompt_tokens();
    }

    pub(crate) fn restore_compaction_prompt_tokens(&self) {
        self.compaction_state.restore_prompt_tokens();
    }

    /// Store an operator prompt for consumption by the next [`next_stage`] call.
    ///
    /// The `model` and `system_prompt` are consumed by the next
    /// [`next_stage`](GremlinDefinition::next_stage) call to build the agent
    /// stage. The stored `default_model` on the definition is left unchanged.
    ///
    /// When the `interrupted` flag is set (from a preceding soft interrupt),
    /// an interrupt notice is prepended to the prompt and the flag is cleared.
    pub fn set_pending(
        &mut self,
        prompt: &str,
        model: &ModelURI,
        system_prompt: &str,
        task_models: Option<IndexMap<String, String>>,
    ) {
        self.set_pending_with_hooks(prompt, model, system_prompt, task_models, None, Vec::new())
            .expect("chat definitions support pending turns");
    }

    pub(crate) fn set_pending_with_hooks(
        &mut self,
        prompt: &str,
        model: &ModelURI,
        system_prompt: &str,
        task_models: Option<IndexMap<String, String>>,
        tool_hooks: Option<crate::config::StageHooks>,
        retained_content: Vec<RetainedContent>,
    ) -> Result<(), DefinitionError> {
        let text = if self.interrupted.take().is_some() {
            format!("Your previous response was interrupted.\n\n{prompt}")
        } else {
            prompt.to_string()
        };
        self.pending = Some(PendingTurn {
            prompt: text,
            model: model.clone(),
            system_prompt: system_prompt.to_string(),
            task_models,
            tool_hooks,
            retained_content,
        });
        Ok(())
    }

    /// Mark the definition as interrupted so the next [`set_pending`] call
    /// prepends an interrupt notice to the operator's prompt.
    pub fn mark_interrupted(&mut self) {
        self.mark_interrupted_for(None);
    }

    /// Retain the caller token so a late hard cancel only clears its own notice.
    pub(crate) fn mark_interrupted_for(&mut self, turn: Option<&str>) {
        self.interrupted = Some(Interruption {
            turn: turn.map(str::to_owned),
        });
    }

    /// Clear the interrupted flag without injecting a notice.
    /// Used when a hard cancel escalates after a soft interrupt to discard
    /// the partial turn entirely.
    pub fn clear_interrupted(&mut self) {
        self.interrupted = None;
    }

    /// Untargeted resets clear any notice; targeted resets require its exact token.
    pub(crate) fn clear_interrupted_for(&mut self, turn: Option<&str>) {
        if turn.is_none_or(|turn| {
            self.interrupted
                .as_ref()
                .is_some_and(|record| record.turn.as_deref() == Some(turn))
        }) {
            self.clear_interrupted();
        }
    }

    /// The zero-based turn counter (how many stages have been produced so far).
    pub fn turn_count(&self) -> usize {
        self.turn
    }

    /// Whether a soft interrupt left a partial turn parked for the next prompt.
    pub fn interrupted(&self) -> bool {
        self.interrupted.is_some()
    }
}

#[async_trait]
impl GremlinDefinition for ChatDefinition {
    fn name(&self) -> &str {
        &self.name
    }

    fn default_model(&self) -> Option<&ModelURI> {
        Some(&self.default_model)
    }

    fn bootstrap(&self) -> &Bootstrap {
        // Chat gremlins run no bootstrap.
        static EMPTY: LazyLock<Bootstrap> = LazyLock::new(|| Bootstrap {
            cmds: Vec::new(),
            launch_cmds: Vec::new(),
            outputs: std::collections::HashMap::new(),
            bind: std::collections::HashMap::new(),
            env: String::new(),
            source: None,
        });
        &EMPTY
    }

    fn land(&self) -> Option<ExecutorStage> {
        None
    }

    fn clean_cmds(&self) -> &[String] {
        &[]
    }

    fn is_at_start(&self) -> bool {
        self.turn == 0
    }

    /// Always `false` — chat definitions never trigger the definition-loading path
    /// in [`init_runtime`].
    fn is_stub(&self) -> bool {
        false
    }

    fn with_model(&mut self, model: &ModelURI) {
        self.default_model = model.clone();
    }

    fn prompt_cache_key(&self) -> Option<SessionCacheKey> {
        Some(SessionCacheKey(ChatDefinition::prompt_cache_key(self)))
    }

    fn compaction_state(&self) -> Option<SessionCompaction> {
        Some(SessionCompaction(ChatDefinition::compaction_state(self)))
    }

    fn interrupted(&self) -> Option<bool> {
        Some(ChatDefinition::interrupted(self))
    }

    #[cfg(test)]
    fn turn_count(&self) -> Option<usize> {
        Some(ChatDefinition::turn_count(self))
    }

    fn set_pending_with_hooks(
        &mut self,
        prompt: &str,
        model: &ModelURI,
        system_prompt: &str,
        task_models: Option<IndexMap<String, String>>,
        extras: TurnExtras,
    ) -> Result<(), DefinitionError> {
        let TurnExtras {
            tool_hooks,
            retained_content,
        } = extras;
        ChatDefinition::set_pending_with_hooks(
            self,
            prompt,
            model,
            system_prompt,
            task_models,
            tool_hooks,
            retained_content,
        )
    }

    fn clear_interrupted(&mut self) {
        ChatDefinition::clear_interrupted(self)
    }

    fn clear_interrupted_for(&mut self, turn: Option<&str>) {
        ChatDefinition::clear_interrupted_for(self, turn)
    }

    fn mark_interrupted_for(&mut self, turn: Option<&str>) {
        ChatDefinition::mark_interrupted_for(self, turn)
    }

    fn save_compaction_prompt_tokens(&self) {
        ChatDefinition::save_compaction_prompt_tokens(self)
    }

    fn restore_compaction_prompt_tokens(&self) {
        ChatDefinition::restore_compaction_prompt_tokens(self)
    }

    /// Deep-clone including the turn counter and pending state. The gremlin is
    /// taken from and re-inserted into the session map between turns; a shallow
    /// clone would lose state.
    fn clone_box(&self) -> Box<dyn GremlinDefinition> {
        Box::new(self.clone())
    }

    fn first_stage_name(&self) -> &str {
        // Chat definitions have no pre-declared stage list; the first stage
        // name is the definition name itself.  This is only used for parallel
        // child identification, which chat definitions never participate in.
        &self.name
    }

    fn path(&self) -> &Path {
        &self.path
    }

    /// Parse `chat-NNNN` to extract the turn index and reposition the counter
    /// for rollback.  Unknown names reset to turn 0.
    fn goto(&mut self, stage: &str) {
        if let Some(num_str) = stage.strip_prefix("chat-") {
            if let Ok(num) = num_str.parse::<usize>() {
                if num > 0 {
                    // Stage names are 1-based; internal counter is 0-based.
                    // `goto("chat-0003")` sets turn=3 so the *next*
                    // `next_stage` call produces `chat-0004`.
                    self.turn = num;
                    return;
                }
            }
        }
        self.turn = 0;
    }

    /// Consume the pending prompt and build an agent stage.
    ///
    /// Returns [`ExecutorStage::Done`] when no prompt has been queued.
    async fn next_stage(&mut self) -> Result<ExecutorStage, DefinitionError> {
        let PendingTurn {
            prompt,
            model,
            system_prompt,
            task_models,
            tool_hooks,
            retained_content,
        } = match self.pending.take() {
            Some(p) => p,
            None => return Ok(ExecutorStage::Done),
        };

        self.turn += 1;
        let stage_name = format!("chat-{:04}", self.turn);

        let mut options: HashMap<String, serde_json::Value> = HashMap::new();
        options.insert(
            "system_prompt".to_string(),
            serde_json::Value::String(system_prompt),
        );
        options.insert(
            SANDBOX_ALLOW_ALL_KEY.to_string(),
            serde_json::Value::Bool(true),
        );

        let agent = Agent {
            name: stage_name.clone(),
            prompts: vec![prompt],
            retained_inputs: retained_content,
            options,
            interpolation_map: HashMap::new(),
            outputs_map: HashMap::new(),
            project_guidance: self.turn == 1,
            // Chat displays the completing turn, so earlier draft text cannot satisfy Done.
            done_check: Some(require_answer_text()),
            tool_hooks,
        };

        Ok(ExecutorStage::Agent {
            skip_if_exists: String::new(),
            stage: agent,
            model: Some(model),
            task_models,
        })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn model(spec: &str) -> ModelURI {
        ModelURI::parse(spec).unwrap()
    }

    #[tokio::test]
    async fn prompt_cache_key_survives_turns_model_changes_and_cloning() {
        let mut def = ChatDefinition::new(
            "chat".into(),
            ".".into(),
            model("openai/gpt-4"),
            "sys".into(),
        );
        let key = def.prompt_cache_key();
        for spec in ["openai/gpt-4", "anthropic/claude"] {
            let selected = model(spec);
            def.with_model(&selected);
            def.set_pending("hello", &selected, "sys", None);
            def.next_stage().await.unwrap();
            assert_eq!(def.prompt_cache_key().as_str(), key.as_str());
            // Each stage reloads history into a new conversation in run_agent.
            let conversation = crate::conversation::standard::StandardConversation::new(
                "hello",
                false,
                Some(vec![rig_core::completion::Message::user("previous turn")]),
                None,
                crate::config::RunLimits::default(),
            )
            .with_prompt_cache_key(def.prompt_cache_key());
            assert_eq!(
                crate::clients::conversation::Conversation::prompt_cache_key(&conversation),
                key.as_str()
            );
        }
        def.mark_interrupted();
        def.goto("chat-0001");
        let cloned = def.clone_box();
        assert_eq!(
            cloned.prompt_cache_key().unwrap().into_inner().as_str(),
            key.as_str()
        );
    }

    #[test]
    fn new_sessions_have_fresh_prompt_cache_keys() {
        let new_session = || {
            ChatDefinition::new(
                "chat".into(),
                ".".into(),
                model("openai/gpt-4"),
                "sys".into(),
            )
        };
        assert_ne!(
            new_session().prompt_cache_key().as_str(),
            new_session().prompt_cache_key().as_str()
        );
    }

    #[tokio::test]
    async fn chat_stages_require_answer_text() {
        use crate::clients::CancelToken;
        use crate::stage_spec::done_check::{DoneContext, DoneMessage, DoneRole, DoneVerdict};

        let model = model("openai/gpt-4");
        let mut def = ChatDefinition::new("chat".into(), ".".into(), model.clone(), "sys".into());
        def.set_pending("hello", &model, "sys", None);
        let ExecutorStage::Agent { stage, .. } = def.next_stage().await.unwrap() else {
            panic!("expected agent stage");
        };
        let check = stage.done_check.expect("chat must attach an answer check");
        let mut ctx = DoneContext {
            summary: "finished".into(),
            transcript: Vec::new(),
            cwd: ".".into(),
            outputs: Vec::new(),
            cancel: CancelToken::new(),
        };
        assert_eq!(
            check.call(ctx.clone()).await,
            DoneVerdict::Retry("No answer was given. Call Done again, alone, with the complete answer in its `answer` argument.".into())
        );
        ctx.transcript.push(DoneMessage {
            role: DoneRole::Assistant,
            text: "Hello!".into(),
            reasoning: Vec::new(),
            tool_calls: Vec::new(),
            tool_results: Vec::new(),
        });
        assert_eq!(check.call(ctx).await, DoneVerdict::Accept);
    }

    #[tokio::test]
    async fn task_models_are_consumed_and_reset_per_turn() {
        let model = model("openai/gpt-4");
        let mut def = ChatDefinition::new("chat".into(), ".".into(), model.clone(), "sys".into());
        let tasks = IndexMap::from([("Scout".into(), "mock/scout".into())]);
        def.set_pending("first", &model, "sys", Some(tasks.clone()));
        let ExecutorStage::Agent { task_models, .. } = def.next_stage().await.unwrap() else {
            panic!("expected agent stage");
        };
        assert_eq!(task_models, Some(tasks));
        def.set_pending("second", &model, "sys", None);
        let ExecutorStage::Agent { task_models, .. } = def.next_stage().await.unwrap() else {
            panic!("expected agent stage");
        };
        assert_eq!(task_models, None);
    }

    #[tokio::test]
    async fn successive_turns_increment_counter() {
        let mut def = ChatDefinition::new(
            "chat".into(),
            PathBuf::from("."),
            model("openai/gpt-4"),
            "sys".into(),
        );
        let instructions = vec![RetainedContent {
            key: "skill:requested".into(),
            text: "keep these instructions".into(),
        }];
        def.set_pending_with_hooks(
            "turn 1",
            &model("openai/gpt-4"),
            "sys",
            None,
            None,
            instructions.clone(),
        )
        .unwrap();
        let first = def.next_stage().await.unwrap();
        assert_eq!(first.name(), "chat-0001");
        let ExecutorStage::Agent { stage, .. } = first else {
            unreachable!()
        };
        assert_eq!(stage.prompts, ["turn 1"]);
        assert_eq!(stage.retained_inputs, instructions);
        assert!(matches!(
            def.next_stage().await.unwrap(),
            ExecutorStage::Done
        ));

        def.set_pending("turn 2", &model("openai/gpt-4"), "sys", None);
        let second = def.next_stage().await.unwrap();
        assert_eq!(second.name(), "chat-0002");
        let ExecutorStage::Agent { stage, .. } = second else {
            unreachable!()
        };
        assert!(stage.retained_inputs.is_empty());

        def.set_pending("turn 3", &model("openai/gpt-4"), "sys", None);
        assert_eq!(def.next_stage().await.unwrap().name(), "chat-0003");
    }

    #[tokio::test]
    async fn goto_repositions_turn_counter() {
        let mut def = ChatDefinition::new(
            "chat".into(),
            PathBuf::from("."),
            model("openai/gpt-4"),
            "sys".into(),
        );
        def.goto("chat-0003");
        // counter is now 3, so next stage is chat-0004
        def.set_pending("turn 4", &model("openai/gpt-4"), "sys", None);
        assert_eq!(def.next_stage().await.unwrap().name(), "chat-0004");
    }

    #[tokio::test]
    async fn goto_unknown_resets_to_zero() {
        let mut def = ChatDefinition::new(
            "chat".into(),
            PathBuf::from("."),
            model("openai/gpt-4"),
            "sys".into(),
        );
        def.set_pending("t1", &model("openai/gpt-4"), "sys", None);
        let _ = def.next_stage().await.unwrap();

        def.goto("no-such-stage");
        assert!(def.is_at_start());

        def.set_pending("t1 again", &model("openai/gpt-4"), "sys", None);
        assert_eq!(def.next_stage().await.unwrap().name(), "chat-0001");
    }

    #[tokio::test]
    async fn clone_box_preserves_pending_state() {
        let mut def = ChatDefinition::new(
            "chat".into(),
            PathBuf::from("."),
            model("openai/gpt-4"),
            "sys".into(),
        );
        def.set_pending("hello", &model("openai/gpt-4"), "sys", None);

        let mut cloned: Box<dyn GremlinDefinition> = def.clone_box();
        // The clone should still have the pending prompt — verify by
        // checking that next_stage() produces a stage rather than Done.
        assert_eq!(cloned.name(), "chat");
        assert_eq!(
            cloned.default_model().unwrap().to_string(),
            "model://openai/gpt-4"
        );
        // is_at_start checks turn counter (0-based), which is still 0
        // because set_pending doesn't increment it.
        assert!(cloned.is_at_start());

        // The clone should produce a stage from the pending prompt.
        let stage = cloned.next_stage().await.unwrap();
        assert_eq!(stage.name(), "chat-0001");
        assert_eq!(stage.stage_type(), "agent");
        // After consuming the pending prompt, next_stage returns Done.
        let stage = cloned.next_stage().await.unwrap();
        assert!(matches!(stage, ExecutorStage::Done));
    }

    #[test]
    fn with_model_updates_default() {
        let mut def = ChatDefinition::new(
            "chat".into(),
            PathBuf::from("."),
            model("openai/gpt-4"),
            "sys".into(),
        );
        def.with_model(&model("anthropic/claude"));
        assert_eq!(
            def.default_model().unwrap().to_string(),
            "model://anthropic/claude"
        );
    }

    #[test]
    fn serialize_returns_not_implemented() {
        let def = ChatDefinition::new(
            "chat".into(),
            PathBuf::from("."),
            model("openai/gpt-4"),
            "sys".into(),
        );
        assert!(def.serialize().is_err());
    }

    /// `mark_interrupted` + `set_pending` prepends the interrupt notice
    /// exactly once and clears the flag.
    #[tokio::test]
    async fn mark_interrupted_prepends_notice_once() {
        let mut def = ChatDefinition::new(
            "chat".into(),
            PathBuf::from("."),
            model("openai/gpt-4"),
            "sys".into(),
        );
        def.mark_interrupted();
        def.set_pending("hello", &model("openai/gpt-4"), "sys", None);

        let stage = def.next_stage().await.unwrap();
        match stage {
            ExecutorStage::Agent { stage: agent, .. } => {
                let prompt = agent.prompts.join("\n");
                assert!(
                    prompt.starts_with("Your previous response was interrupted."),
                    "expected interrupt notice prefix, got: {prompt:?}"
                );
                assert!(
                    prompt.ends_with("hello"),
                    "expected original prompt suffix, got: {prompt:?}"
                );
            }
            other => panic!(
                "expected Agent stage (with notice), got: {}",
                other.stage_type()
            ),
        }

        // The flag is cleared; a second set_pending must not inject the notice.
        def.set_pending("world", &model("openai/gpt-4"), "sys", None);
        let stage = def.next_stage().await.unwrap();
        match stage {
            ExecutorStage::Agent { stage: agent, .. } => {
                assert_eq!(
                    agent.prompts.join("\n"),
                    "world",
                    "second set_pending must not repeat interrupt notice"
                );
            }
            other => panic!(
                "expected Agent stage (second turn), got: {}",
                other.stage_type()
            ),
        }
    }

    /// `set_pending` without `mark_interrupted` must leave the prompt unchanged.
    #[test]
    fn set_pending_without_interrupt_leaves_prompt_unchanged() {
        let mut def = ChatDefinition::new(
            "chat".into(),
            PathBuf::from("."),
            model("openai/gpt-4"),
            "sys".into(),
        );
        def.set_pending("hello", &model("openai/gpt-4"), "sys", None);

        let PendingTurn { prompt: text, .. } = def.pending.expect("pending must be set");
        assert_eq!(text, "hello");
        assert!(
            !text.contains("interrupted"),
            "prompt must not contain interrupt notice when not marked"
        );
    }

    /// `clear_interrupted` resets the flag so the next `set_pending`
    /// does *not* inject the interrupt notice.
    #[test]
    fn clear_interrupted_resets_flag() {
        let mut def = ChatDefinition::new(
            "chat".into(),
            PathBuf::from("."),
            model("openai/gpt-4"),
            "sys".into(),
        );
        def.mark_interrupted();
        def.clear_interrupted();
        def.set_pending("hello", &model("openai/gpt-4"), "sys", None);

        let PendingTurn { prompt: text, .. } = def.pending.expect("pending must be set");
        assert_eq!(text, "hello");
        assert!(
            !text.contains("interrupted"),
            "prompt must not contain interrupt notice after clear_interrupted"
        );
    }
}
