//! Native, in-process assessment of an agent's proposed `Done`.
//!
//! A [`DoneCheck`] is a reusable async Rust function attached to an agent
//! stage by [`AgentBuilder::done_check`](crate::builders::AgentBuilder::done_check).
//! It lives only in the typed stage tree and is never serialized.

use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

use futures::future::BoxFuture;

use crate::clients::CancelToken;

/// A required output the stage must have written before `Done` is accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DoneOutput {
    /// The output key as declared by the stage (without a `?` suffix).
    pub key: String,
    /// The resolved artifact URI.
    pub uri: String,
    /// The local path the agent writes this output to.
    pub path: PathBuf,
}

/// The speaker of a transcript message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DoneRole {
    User,
    Assistant,
}

/// An owned tool call in the current run's transcript.
#[derive(Debug, Clone, PartialEq)]
pub struct DoneToolCall {
    pub id: String,
    pub name: String,
    pub arguments: serde_json::Value,
}

/// Text returned by a tool, identified by its originating tool-call ID.
#[derive(Debug, Clone, PartialEq)]
pub struct DoneToolResult {
    pub id: String,
    pub text: String,
}

/// An owned message, with visible text kept separate from reasoning and tools.
#[derive(Debug, Clone, PartialEq)]
pub struct DoneMessage {
    pub role: DoneRole,
    pub text: String,
    pub reasoning: Vec<String>,
    pub tool_calls: Vec<DoneToolCall>,
    /// Tool output is not user-authored text, even in a user-role message.
    pub tool_results: Vec<DoneToolResult>,
}

/// Everything a [`DoneCheck`] may observe about one proposed `Done`.
#[derive(Debug, Clone)]
pub struct DoneContext {
    /// The summary the agent passed to `Done`.
    pub summary: String,
    /// Messages from the current run's prompt through the proposed `Done`,
    /// excluding any earlier prepopulated history.
    pub transcript: Vec<DoneMessage>,
    /// The stage's working directory.
    pub cwd: PathBuf,
    /// The stage's required outputs (optional outputs are omitted).
    pub outputs: Vec<DoneOutput>,
    /// Fires when the run is cancelled; cooperative checks should return
    /// promptly once it does.
    pub cancel: Arc<CancelToken>,
}

/// The verdict of a [`DoneCheck`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DoneVerdict {
    /// The condition is met; `Done` completes.
    Accept,
    /// The condition is unmet; the diagnostic is returned to the model.
    Retry(String),
    /// The check itself failed; the run fails.
    Error(String),
}

/// Require nonblank text in the last assistant message of the current run's transcript.
/// Earlier assistant text does not count as an answer.
/// Reasoning, tool arguments, and the `Done` summary do not count as an answer.
pub fn require_answer_text() -> DoneCheck {
    DoneCheck::new(|ctx| async move {
        if ctx
            .transcript
            .iter()
            .rev()
            .find(|message| message.role == DoneRole::Assistant)
            .is_some_and(|message| !message.text.trim().is_empty())
        {
            DoneVerdict::Accept
        } else {
            DoneVerdict::Retry("No answer text was written in the reply that called Done. In your next reply, write the complete answer as ordinary assistant text and call Done in that same reply, as its only tool call.".into())
        }
    })
}

type CheckFn = dyn Fn(DoneContext) -> BoxFuture<'static, DoneVerdict> + Send + Sync;

/// A cloneable handle to a native async done-check.
#[derive(Clone)]
pub struct DoneCheck {
    check: Arc<CheckFn>,
    /// Set for checks that own child processes and reap them on cancellation.
    reaps: bool,
}

impl DoneCheck {
    /// Wrap a reusable async function.
    pub fn new<F, Fut>(check: F) -> Self
    where
        F: Fn(DoneContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = DoneVerdict> + Send + 'static,
    {
        DoneCheck {
            check: Arc::new(move |ctx| Box::pin(check(ctx))),
            reaps: false,
        }
    }

    /// Mark this check as awaiting its own cleanup once cancelled.
    pub(crate) fn reaping(mut self) -> Self {
        self.reaps = true;
        self
    }

    pub(crate) fn reaps_on_cancel(&self) -> bool {
        self.reaps
    }

    pub(crate) fn call(&self, ctx: DoneContext) -> BoxFuture<'static, DoneVerdict> {
        (self.check)(ctx)
    }
}

impl fmt::Debug for DoneCheck {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DoneCheck(..)")
    }
}

impl PartialEq for DoneCheck {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.check, &other.check)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(role: DoneRole, text: &str) -> DoneMessage {
        DoneMessage {
            role,
            text: text.into(),
            reasoning: Vec::new(),
            tool_calls: Vec::new(),
            tool_results: Vec::new(),
        }
    }

    async fn verdict(transcript: Vec<DoneMessage>) -> DoneVerdict {
        require_answer_text()
            .call(DoneContext {
                summary: "A nonblank summary is not an answer".into(),
                transcript,
                cwd: PathBuf::from("."),
                outputs: Vec::new(),
                cancel: CancelToken::new(),
            })
            .await
    }

    fn retry() -> DoneVerdict {
        DoneVerdict::Retry("No answer text was written in the reply that called Done. In your next reply, write the complete answer as ordinary assistant text and call Done in that same reply, as its only tool call.".into())
    }

    #[tokio::test]
    async fn blank_transcript_or_assistant_text_retries() {
        assert_eq!(verdict(Vec::new()).await, retry());
        for text in ["", " \n\t", "\u{2003}"] {
            assert_eq!(
                verdict(vec![message(DoneRole::Assistant, text)]).await,
                retry()
            );
        }
    }

    #[tokio::test]
    async fn user_text_is_not_an_answer() {
        assert_eq!(
            verdict(vec![message(DoneRole::User, "hello")]).await,
            retry()
        );
    }

    #[tokio::test]
    async fn reasoning_only_is_not_an_answer() {
        let mut assistant = message(DoneRole::Assistant, "");
        assistant.reasoning.push("I have solved it".into());
        assert_eq!(verdict(vec![assistant]).await, retry());
    }

    #[tokio::test]
    async fn tool_calls_do_not_count_but_accompanying_text_does() {
        let mut assistant = message(DoneRole::Assistant, "");
        assistant.tool_calls.push(DoneToolCall {
            id: "done-1".into(),
            name: "Done".into(),
            arguments: serde_json::json!({"summary": "Finished"}),
        });
        assert_eq!(verdict(vec![assistant.clone()]).await, retry());
        assistant.text = " Here is the answer. ".into();
        assert_eq!(verdict(vec![assistant]).await, DoneVerdict::Accept);
    }

    #[tokio::test]
    async fn earlier_text_with_blank_done_retries() {
        for text in ["", " \n\t", "\u{2003}"] {
            let mut done = message(DoneRole::Assistant, text);
            done.tool_calls.push(DoneToolCall {
                id: "done-1".into(),
                name: "Done".into(),
                arguments: serde_json::json!({"summary": "Finished"}),
            });
            assert_eq!(
                verdict(vec![
                    message(DoneRole::User, "question"),
                    message(DoneRole::Assistant, "earlier answer"),
                    done,
                ])
                .await,
                retry()
            );
        }
    }

    #[tokio::test]
    async fn last_assistant_text_accepts() {
        assert_eq!(
            verdict(vec![
                message(DoneRole::Assistant, ""),
                message(DoneRole::Assistant, " answer "),
                message(DoneRole::User, ""),
            ])
            .await,
            DoneVerdict::Accept
        );
    }
}
