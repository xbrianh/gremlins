//! Checked, writer-side arrangements for agent execution tests.

#[path = "execution_fixtures.rs"]
mod execution_fixtures;

use rig_core::completion::Message;
use serde_json::{json, Value};

use super::Gremlin;
use crate::executor::chat_conversation::conversation_to_json;
use crate::executor::RunError;
use gremlins_state::contracts::CheckpointWrite;
use gremlins_state::Uri;

enum AgentArrangement<'a> {
    Chat,
    ChatPromptTokens(u64),
    AttemptCursor(&'a str, Value),
}

impl Gremlin {
    async fn arrange_agent(&self, arrangement: AgentArrangement<'_>) {
        let store = self.state.as_ref();
        let snapshot = store
            .read_checkpoint()
            .await
            .expect("read agent fixture checkpoint");
        let mut candidate = snapshot
            .decode_object()
            .expect("decode agent fixture checkpoint");
        assert_eq!(
            candidate.get("id").and_then(Value::as_str),
            Some(self.id().as_str())
        );
        match arrangement {
            AgentArrangement::Chat => {
                candidate.insert("kind".into(), json!("chat"));
            }
            AgentArrangement::ChatPromptTokens(tokens) => {
                candidate.insert("kind".into(), json!("chat"));
                candidate.insert("token_usage".into(), json!({"prompt_tokens": tokens}));
            }
            AgentArrangement::AttemptCursor(attempt, cursor) => {
                candidate.insert("attempt".into(), json!(attempt));
                candidate.insert("cursor".into(), cursor);
            }
        }
        let bytes = serde_json::to_vec(&candidate).expect("encode agent fixture checkpoint");
        assert_eq!(
            store
                .replace_checkpoint(
                    snapshot.version().clone(),
                    bytes.to_vec(),
                    &crate::executor::gremlin::checkpoint_summary(&candidate)
                )
                .await
                .expect("replace agent fixture checkpoint"),
            CheckpointWrite::Applied
        );
    }

    pub(in crate::executor) async fn arrange_agent_chat(&self) {
        self.arrange_agent(AgentArrangement::Chat).await;
    }

    pub(in crate::executor) async fn arrange_agent_chat_prompt_tokens(&self, tokens: u64) {
        self.arrange_agent(AgentArrangement::ChatPromptTokens(tokens))
            .await;
    }

    pub(in crate::executor) async fn arrange_agent_attempt_cursor(
        &mut self,
        attempt: &str,
        scope: &str,
        path: &str,
    ) {
        let cursor = if path.is_empty() {
            Value::Null
        } else {
            let mut names = path.rsplit('/');
            let leaf = json!({"name": names.next().unwrap(), "type": "agent", "done": false});
            names.fold(leaf, |child, name| {
                json!({
                    "name": name, "type": "sequence", "done": false,
                    "child_index": 0, "iteration": 1, "child": child
                })
            })
        };
        self.arrange_agent(AgentArrangement::AttemptCursor(attempt, cursor))
            .await;
        self.loop_iter = scope.into();
    }

    pub(in crate::executor) async fn arrange_agent_conversation(
        &self,
        scope: &str,
        path: &str,
        messages: &[Message],
    ) {
        let bytes =
            conversation_to_json(messages, None).expect("encode agent fixture conversation");
        self.write_agent_fixture_conversation(scope, path, bytes.as_bytes())
            .await;
    }

    async fn write_agent_fixture_conversation(&self, scope: &str, path: &str, bytes: &[u8]) {
        let snapshot = self
            .state
            .as_ref()
            .read_checkpoint()
            .await
            .expect("read agent fixture identity");
        let state = snapshot
            .decode_object()
            .expect("decode agent fixture identity");
        assert_eq!(
            state.get("id").and_then(Value::as_str),
            Some(self.id().as_str())
        );
        let uri =
            Uri::parse(&super::pipeline_conversation_uri(scope, path)).expect("agent fixture URI");
        crate::executor::gremlin::publish_bytes(self.state.as_ref(), &uri, bytes)
            .await
            .expect("write agent fixture conversation");
    }

    pub(in crate::executor) async fn agent_fixture_history(
        &self,
        scope: &str,
        path: &str,
    ) -> Result<Option<Vec<Message>>, RunError> {
        let uri = super::pipeline_conversation_uri(scope, path);
        super::conversations::pipeline_history(
            &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
            &uri,
        )
        .await
    }
}

impl Gremlin {
    pub(in crate::executor) fn bind_agent_compacted_chat_assertion(
        &self,
        expected_retained: Vec<crate::clients::conversation::RetainedContent>,
        summary: &str,
    ) -> impl std::future::Future<Output = ()> + 'static {
        let store = self.state.clone();
        let id = self.id().to_string();
        let summary = summary.to_owned();
        async move {
            let checkpoint = store
                .read_checkpoint()
                .await
                .unwrap()
                .decode_object()
                .unwrap();
            assert_eq!(
                checkpoint.get("id").and_then(Value::as_str),
                Some(id.as_str())
            );
            use gremlins_state::contracts::ArtifactRead;
            let saved = ArtifactRead::content(
                &crate::executor::gremlin::ArtifactReader::new(store.as_ref()),
                &crate::executor::chat_conversation::conversation_uri(1),
                None,
            )
            .await
            .expect("read compacted agent chat backing");
            let saved: Value = serde_json::from_str(&saved).unwrap();
            assert_eq!(saved["retained_content"], json!(expected_retained));
            let (history, _, retained) =
                crate::executor::chat_conversation::read_chat_conversation_with_context(
                    &crate::executor::gremlin::ArtifactReader::new(store.as_ref()),
                    None,
                )
                .await
                .unwrap();
            assert_eq!(retained, expected_retained);
            assert_eq!(history.len(), 2);
            assert_eq!(history[0], Message::assistant(summary));
            let Message::User { content } = &history[1] else {
                panic!("expected retained content in a user message");
            };
            let contents: Vec<_> = content.iter().collect();
            let [rig_core::message::UserContent::Text(text)] = contents.as_slice() else {
                panic!("expected one user text");
            };
            for retained in expected_retained {
                assert!(text.text.contains(&retained.text));
            }
        }
    }

    async fn assert_agent_fixture_identity(&self) {
        let snapshot = self
            .state
            .as_ref()
            .read_checkpoint()
            .await
            .expect("read agent fixture identity");
        let state = snapshot
            .decode_object()
            .expect("decode agent fixture identity");
        assert_eq!(
            state.get("id").and_then(Value::as_str),
            Some(self.id().as_str())
        );
    }

    pub(in crate::executor) async fn arrange_chat_turn(
        &self,
        turn: usize,
        messages: &[Message],
        context: Option<crate::clients::compaction::ResolvedRequestContext>,
    ) {
        self.assert_agent_fixture_identity().await;
        crate::executor::chat_conversation::persist_chat_conversation_turn_with_context(
            self.state.as_ref(),
            turn,
            messages,
            context,
            &[],
        )
        .await
        .expect("write agent fixture chat turn");
    }

    pub(in crate::executor) async fn arrange_compacted_agent_chat(
        &self,
        messages: &[Message],
        context: Option<crate::clients::compaction::ResolvedRequestContext>,
    ) {
        self.assert_agent_fixture_identity().await;
        crate::executor::chat_conversation::persist_compacted_conversation_with_context(
            self.state.as_ref(),
            messages,
            context,
            &[],
        )
        .await
        .expect("write compacted agent fixture chat");
    }

    pub(in crate::executor) async fn assert_agent_chat_transcript_and_context(
        &self,
        expected_messages: &[Message],
        expected_context: Option<&crate::clients::compaction::ResolvedRequestContext>,
    ) {
        self.assert_agent_fixture_identity().await;
        self.assert_chat_transcript_with_context(|messages, context, _| {
            assert_eq!(
                serde_json::to_value(messages).unwrap(),
                serde_json::to_value(expected_messages).unwrap(),
                "committed chat transcript"
            );
            assert_eq!(
                serde_json::to_value(context).unwrap(),
                serde_json::to_value(expected_context).unwrap(),
                "committed chat request context"
            );
        })
        .await;
    }

    pub(in crate::executor) async fn assert_agent_chat_correction_count(
        &self,
        correction: &str,
        expected_count: usize,
    ) {
        self.assert_agent_fixture_identity().await;
        self.assert_chat_transcript(|messages, _| {
            let transcript = serde_json::to_string(messages).unwrap();
            assert_eq!(transcript.matches(correction).count(), expected_count);
        })
        .await;
    }
}
