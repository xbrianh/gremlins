//! Compaction reports and local handoff-summary generation.
//!
//! Local compaction is a pure message transform here: it truncates tool
//! results, extracts file operations, builds a preamble, and delegates the
//! actual completion to [`crate::clients::run_naked`]. No I/O driver types
//! cross into this module.

use rig_core::completion::message::{AssistantContent, AssistantMessage, UserContent};
use rig_core::completion::Message;
use serde::Serialize;

use crate::clients::protocol::CompactionBlock;
use crate::events::CorrId;

// ── Compaction report ────────────────────────────────────────────────

/// Which compaction strategy was used.
#[derive(Debug, Clone, Copy, Serialize)]
pub(crate) enum CompactionStrategy {
    Server,
    Local,
}

/// Why server compaction was not used, or whether it succeeded.
#[derive(Debug, Clone, Serialize)]
pub(crate) enum ServerDecision {
    Skipped(String),
    Failed(String),
    Applied,
}

impl std::fmt::Display for ServerDecision {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Skipped(reason) => write!(f, "skipped: {reason}"),
            Self::Failed(reason) => write!(f, "failed: {reason}"),
            Self::Applied => f.write_str("applied"),
        }
    }
}

/// A failed compaction attempt leaves the original history intact.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct CompactionFailure {
    pub server_decision: ServerDecision,
    pub local_reason: String,
}

impl CompactionFailure {
    fn local(reason: impl Into<String>) -> Self {
        Self {
            server_decision: ServerDecision::Skipped("local summary".into()),
            local_reason: reason.into(),
        }
    }
}

impl std::fmt::Display for CompactionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "compaction failed: {}; server {}",
            self.local_reason, self.server_decision
        )
    }
}

impl std::error::Error for CompactionFailure {}

/// Result of an on-demand compaction call.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct CompactionReport {
    /// Which strategy was used.
    pub strategy: CompactionStrategy,
    /// Server outcome, including the reason for local fallback.
    pub server_decision: ServerDecision,
    /// How many messages were replaced.
    pub messages_compacted: usize,
    /// How many messages were kept verbatim.
    pub messages_kept: usize,
    /// Input tokens consumed by the compaction call itself.
    pub compaction_input_tokens: Option<u64>,
    /// Output tokens produced by the compaction call.
    pub compaction_output_tokens: Option<u64>,
    /// The signed compaction block (server compaction only).
    pub compaction_block: Option<CompactionBlock>,
}

// ── Local compaction ─────────────────────────────────────────────────

/// Default instructions for local compaction when none are configured.
const DEFAULT_LOCAL_COMPACTION_PROMPT: &str = "\
Create a self-contained handoff for an assistant continuing this conversation.
Preserve the user's current task, constraints, and latest open request; completed
work and its results; key decisions and rejected approaches with the reasons for
those decisions; relevant file paths, entity names, and interfaces; and concrete
next steps and unresolved issues. Preserve concrete facts learned from files read
or changed, including what changed and why, not just a list of paths. Include
errors encountered, their causes when known, and how they were resolved or what
remains unresolved. Distinguish completed work from planned work. Preserve
important details from the latest tool results and operator instructions.
Do not continue the task, answer open questions, or call tools. Return only the
handoff summary.";

/// The user-turn trigger that asks the model to produce the summary. The
/// conversation history is supplied separately, so this is deliberately a
/// short, fixed instruction rather than the full summarization prompt (which
/// rides in the preamble).
const LOCAL_COMPACTION_PROMPT: &str = "Write the continuation handoff for the conversation above.";

/// Maximum characters for a single tool-result text block in the
/// summarization request. Beyond this, the content is truncated with a
/// marker.
const TOOL_RESULT_MAX_CHARS: usize = 2000;

// ── File path extraction for summaries ───────────────────────────────

/// Extract file paths from tool-use content blocks in `to_compact`.
/// Returns `(read_paths, modified_paths)` (sorted, deduplicated).
fn extract_file_ops(messages: &[Message]) -> (Vec<String>, Vec<String>) {
    let mut reads: Vec<String> = Vec::new();
    let mut modified: Vec<String> = Vec::new();

    for msg in messages {
        if let Message::Assistant(ref msg) = msg {
            for block in &msg.content {
                if let AssistantContent::ToolCall(tc) = block {
                    let path = tc
                        .function
                        .arguments
                        .get("file_path")
                        .or_else(|| tc.function.arguments.get("path"))
                        .and_then(|v| v.as_str())
                        .map(String::from);
                    if let Some(p) = path {
                        match tc.function.name.as_str() {
                            "Read" | "Glob" | "Grep" | "Landscape" => {
                                if !reads.contains(&p) {
                                    reads.push(p);
                                }
                            }
                            "Write" | "Edit" if !modified.contains(&p) => {
                                modified.push(p);
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
    }

    reads.sort();
    reads.dedup();
    modified.sort();
    modified.dedup();

    (reads, modified)
}

/// Format extracted file paths as a structured annotation block for the
/// summary. `read_files` and `modified_files` are expected to be
/// pre-sorted and deduplicated by [`extract_file_ops`].
fn format_file_ops(read_files: &[String], modified_files: &[String]) -> String {
    let mut parts: Vec<String> = Vec::new();
    if !read_files.is_empty() {
        parts.push(format!("Read: {}", read_files.join(", ")));
    }
    if !modified_files.is_empty() {
        parts.push(format!("Modified: {}", modified_files.join(", ")));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!("\n\nFiles:\n{}", parts.join("\n"))
    }
}

// ── Tool-result truncation ───────────────────────────────────────────

/// Prepare a local summarization request copy: remove reasoning and truncate
/// tool results without changing the original conversation.
fn truncate_for_summarization(messages: &[Message], protected_suffix: usize) -> Vec<Message> {
    let protected_start = messages.len().saturating_sub(protected_suffix);
    messages
        .iter()
        .enumerate()
        .filter_map(|(index, msg)| match msg {
            Message::User { content } => Some(Message::User {
                content: content
                    .iter()
                    .map(|c| match c {
                        UserContent::ToolResult(tr) if index < protected_start => {
                            UserContent::ToolResult(rig_core::completion::message::ToolResult {
                                content: truncate_tool_result_content(&tr.content),
                                ..tr.clone()
                            })
                        }
                        other => other.clone(),
                    })
                    .collect(),
            }),
            Message::Assistant(turn) => {
                let mut prepared = turn.clone();
                prepared
                    .content
                    .retain(|block| !matches!(block, AssistantContent::Reasoning(_)));
                if prepared.content.is_empty() {
                    None
                } else {
                    Some(Message::Assistant(prepared))
                }
            }
            other => Some(other.clone()),
        })
        .collect()
}

/// Truncate `ToolResultContent` entries that exceed
/// `TOOL_RESULT_MAX_CHARS`. Only text content is truncated; non-text
/// blocks pass through unchanged.
fn truncate_tool_result_content(
    content: &[rig_core::completion::message::ToolResultContent],
) -> Vec<rig_core::completion::message::ToolResultContent> {
    use rig_core::completion::message::{Text, ToolResultContent};
    content
        .iter()
        .map(|c| match c {
            ToolResultContent::Text(t) => {
                if t.text.len() > TOOL_RESULT_MAX_CHARS {
                    // Find a char boundary at or before the limit to avoid
                    // a panic when the byte-index slice lands in the middle
                    // of a multi-byte UTF-8 sequence.
                    let cutoff = t.text.floor_char_boundary(TOOL_RESULT_MAX_CHARS);
                    let truncated = &t.text[..cutoff];
                    let remaining = t.text.len() - cutoff;
                    ToolResultContent::Text(Text::new(format!(
                        "{truncated}…\n[{remaining} more chars truncated]"
                    )))
                } else {
                    c.clone()
                }
            }
            other => other.clone(),
        })
        .collect()
}

// ── Local compaction ─────────────────────────────────────────────────

/// Build the local-compaction request and hand it to
/// [`crate::clients::run_naked`]. Returns the summary text with token
/// counts, or a structured failure without changing the source messages.
///
/// `system_prompt` is the conversation's active system prompt — it is
/// prepended to the summarization instructions in the preamble so the
/// model has context about its role and constraints.
///
/// `protected_suffix` trailing messages keep their tool results untruncated,
/// so an in-flight turn's final pending message is summarized in full.
pub(crate) async fn run_local_compaction(
    spec: &str,
    to_compact: &[Message],
    protected_suffix: usize,
    instructions: Option<&str>,
    system_prompt: Option<&str>,
    corr_id: &CorrId,
    limits: &crate::config::RunLimits,
) -> Result<(Message, Option<u64>, Option<u64>), CompactionFailure> {
    let summarization_instructions = instructions.unwrap_or(DEFAULT_LOCAL_COMPACTION_PROMPT);

    let preamble = match system_prompt {
        Some(sys) if !sys.is_empty() => {
            format!("{sys}\n\n{summarization_instructions}")
        }
        _ => summarization_instructions.to_string(),
    };

    let truncated = truncate_for_summarization(to_compact, protected_suffix);

    // Defense-in-depth: the coarse prompt-size ceiling is re-checked here so
    // a pathological `to_compact` that slips past the truncation floor cannot
    // reach the provider. `render_turn` enforces the same bound inside the
    // agent loop, but by then the request is already being assembled.
    let prompt_len = LOCAL_COMPACTION_PROMPT.len() as u64;
    let actual = preamble.len() as u64
        + prompt_len
        + truncated
            .iter()
            .map(crate::clients::conversation::message_text_byte_len)
            .sum::<u64>();
    let limit = limits.max_prompt_bytes;
    if actual > limit {
        return Err(CompactionFailure::local(format!(
            "request {actual} bytes exceeds configured limit of {limit} bytes"
        )));
    }

    let response = match crate::clients::run_naked(
        spec,
        truncated,
        LOCAL_COMPACTION_PROMPT,
        preamble,
        corr_id,
        limits,
    )
    .await
    {
        Ok(response) => response,
        Err(e) => {
            return Err(CompactionFailure::local(format!("request failed: {e}")));
        }
    };

    if matches!(
        response.finish_reason,
        Some(rig_core::completion::FinishReason::Length)
    ) {
        return Err(CompactionFailure::local("local summary was truncated"));
    }
    let summary_text = response.text;
    if summary_text.trim().is_empty() {
        return Err(CompactionFailure::local("empty summary"));
    }

    let (read_files, modified_files) = extract_file_ops(to_compact);
    let file_annotations = format_file_ops(&read_files, &modified_files);
    let enriched = format!("{summary_text}{file_annotations}");

    let msg = Message::Assistant(AssistantMessage::new(vec![AssistantContent::Text(
        rig_core::completion::message::Text::new(enriched),
    )]));

    Ok((msg, response.input_tokens, response.output_tokens))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clients::{
        agent::scripted::Scripted,
        backend::{Backend, ClientError, RunParams},
        protocol::CompletedRun,
        InteractiveSession,
    };
    use rig_core::{
        completion::message::{AssistantContent, AssistantMessage, Text, UserContent},
        driver::DynModel,
        operation::Completion,
        test_utils::MockStreamEvent,
    };

    #[async_trait::async_trait]
    impl Backend for Scripted {
        async fn run(
            &self,
            _: RunParams,
            _: InteractiveSession,
        ) -> Result<CompletedRun, ClientError> {
            panic!("local compaction uses make_model, not Backend::run")
        }

        fn model(&self) -> &str {
            "local-compaction-test"
        }

        fn build_model(&self, _: &str) -> Option<DynModel<Completion>> {
            Some(self.clone().erase(self.model()))
        }

        fn resolved_params(&self) -> Option<crate::clients::params::ResolvedParams> {
            Some(Default::default())
        }
    }

    #[tokio::test]
    async fn real_local_compaction_usage_retains_caller_corr_id() {
        use crate::events::{CorrId, EventKind};
        let corr_id = CorrId::new()
            .with_run(uuid::Uuid::new_v4().to_string())
            .with_stage("implement")
            .with_stage_run_id("local-compaction-owner")
            .with_turn(7)
            .with_turn_token("caller-turn");
        let spec = format!("model://anthropic/{}", corr_id.run().unwrap());
        let backend = std::sync::Arc::new(Scripted::new([vec![
            MockStreamEvent::text("A complete local handoff without terminal punctuation"),
            MockStreamEvent::final_response(
                rig_core::completion::Usage::new()
                    .input_tokens(123)
                    .output_tokens(45),
            ),
        ]]));
        crate::clients::client::install_test_backend(&spec, backend.clone());
        let run_prefix = CorrId::new().with_run(corr_id.run().unwrap());
        let mut subscriptions =
            [run_prefix.clone(), run_prefix.with_stage("implement")].map(|prefix| {
                crate::events::init_bus()
                    .subscribe(gremlins_magic_bus::SubscriberRegistration::lossless(prefix))
                    .unwrap()
            });
        let history = [Message::user("Summarize this history.")];
        let (_, input_tokens, output_tokens) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run_local_compaction(
                &spec,
                &history,
                0,
                None,
                None,
                &corr_id,
                &crate::config::RunLimits::default(),
            ),
        )
        .await
        .expect("real local compaction must finish")
        .expect("real local compaction must succeed");
        let requests = backend.requests();
        assert_eq!(requests.len(), 1);
        assert!(format!("{:?}", requests[0].chat_history)
            .contains("Preserve concrete facts learned from files read"));
        assert_eq!(input_tokens, Some(123));
        assert_eq!(output_tokens, Some(45));
        for (_subscription, receiver) in &mut subscriptions {
            let mut usage = std::iter::from_fn(|| receiver.try_recv().ok())
                .filter(|event| matches!(event.kind(), EventKind::ModelCallUsage { .. }))
                .peekable();
            assert!(usage.peek().is_some(), "missing run/stage usage");
            assert!(usage.all(|event| event.corr_id() == &corr_id));
        }
    }

    #[tokio::test]
    async fn local_compaction_rejects_length_finish_even_with_sentence_punctuation() {
        use rig_core::completion::FinishReason;
        let corr_id = CorrId::new().with_run(uuid::Uuid::new_v4().to_string());
        let spec = format!("model://anthropic/{}", corr_id.run().unwrap());
        let mut final_event = MockStreamEvent::final_response_with_default_usage();
        if let MockStreamEvent::FinalResponse(ref mut finish) = final_event {
            finish.reason = Some(FinishReason::Length);
        } else {
            panic!("expected final response fixture");
        }
        let backend = std::sync::Arc::new(Scripted::new([vec![
            MockStreamEvent::text("This looks like a complete sentence."),
            final_event,
        ]]));
        crate::clients::client::install_test_backend(&spec, backend);
        let history = vec![Message::user("Retain this original history.")];
        let original = history.clone();
        let failure = run_local_compaction(
            &spec,
            &history,
            0,
            None,
            None,
            &corr_id,
            &crate::config::RunLimits::default(),
        )
        .await
        .expect_err("length-limited summary must not replace history");
        assert!(failure.local_reason.contains("truncated"));
        assert_eq!(history, original);
    }

    /// Build a simple user message with one text block.
    fn user_msg<S: Into<String>>(s: S) -> Message {
        Message::User {
            content: vec![UserContent::Text(Text::new(s.into()))],
        }
    }

    /// Build a simple assistant message with one text block.
    fn asst_msg<S: Into<String>>(s: S) -> Message {
        Message::Assistant(AssistantMessage::new(vec![AssistantContent::Text(
            Text::new(s.into()),
        )]))
    }

    #[test]
    fn summarization_preserves_plain_messages() {
        let history = paired_history(2);
        assert_eq!(truncate_for_summarization(&history, 0), history);
    }

    #[test]
    fn summarization_removes_reasoning_and_truncates_tool_results_only_in_copy() {
        use rig_core::completion::message::{
            Api, Origin, Reasoning, ToolCall, ToolFunction, ToolName,
        };
        use serde_json::json;

        let signed =
            AssistantContent::Reasoning(Reasoning::new("private reasoning")).with_native(json!({
                "type": "thinking",
                "thinking": "private reasoning",
                "signature": "original-signature"
            }));
        let redacted = AssistantContent::Reasoning(Reasoning {
            text: String::new(),
            redacted: true,
            native: None,
        })
        .with_native(json!({"type": "redacted_thinking", "data": "encrypted-payload"}));
        let visible = AssistantContent::Text(Text::new("Reading the file."))
            .with_native(json!({"type": "text", "text": "Reading the file."}));
        let call = ToolCall::from_wire(
            "call-1",
            ToolFunction::new(ToolName::new("Read").unwrap(), json!({"file_path": "a.rs"})),
        );
        let call_block = AssistantContent::ToolCall(call.clone()).with_native(json!({
            "type": "tool_use", "id": "call-1", "name": "Read", "input": {"file_path": "a.rs"}
        }));
        let turn = AssistantMessage::new(vec![
            signed.clone(),
            visible.clone(),
            redacted.clone(),
            call_block.clone(),
        ])
        .with_origin(Origin::new(
            Api::from_static("anthropic.messages"),
            "anthropic",
            "claude-sonnet-4-6",
        ));
        let full_result = "x".repeat(TOOL_RESULT_MAX_CHARS + 37);
        let history = vec![
            user_msg("Read a.rs"),
            Message::Assistant(AssistantMessage::new(vec![signed, redacted])),
            Message::Assistant(turn.clone()),
            Message::tool_result(call.id.clone(), call.function.name.clone(), &full_result),
            asst_msg("The file has been read."),
        ];
        let original = history.clone();

        let prepared = truncate_for_summarization(&history, 0);
        let mut expected_turn = turn;
        expected_turn.content = vec![visible, call_block];
        let expected = vec![
            history[0].clone(),
            Message::Assistant(expected_turn),
            Message::tool_result(
                call.id,
                call.function.name,
                format!(
                    "{}…\n[37 more chars truncated]",
                    "x".repeat(TOOL_RESULT_MAX_CHARS)
                ),
            ),
            history[4].clone(),
        ];
        assert_eq!(prepared, expected);
        // Equality includes native signatures/payloads and the full tool result.
        assert_eq!(history, original);
    }

    #[test]
    fn summarization_preserves_protected_pending_tool_result() {
        use rig_core::completion::message::ToolName;
        let result = Message::tool_result(
            rig_core::completion::message::CallId::from_wire("call-1"),
            ToolName::new("Read").unwrap(),
            "x".repeat(TOOL_RESULT_MAX_CHARS + 37),
        );
        let history = vec![result.clone(), result];
        let prepared = truncate_for_summarization(&history, 1);
        assert_ne!(prepared[0], history[0]);
        assert_eq!(prepared[1], history[1]);
        assert_eq!(truncate_for_summarization(&history, usize::MAX), history);
    }

    /// Build a history with `pairs` user→assistant exchanges.
    fn paired_history(pairs: usize) -> Vec<Message> {
        let mut h = Vec::with_capacity(pairs * 2);
        for i in 0..pairs {
            h.push(user_msg(format!("user {i}")));
            h.push(asst_msg(format!("assistant {i}")));
        }
        h
    }
}
