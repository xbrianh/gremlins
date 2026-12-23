use super::{projection, Gremlin};
use crate::clients::conversation::{Conversation, RetainedContent};
use crate::executor::chat_conversation::{
    chat_turn_from_stage_name, conversation_to_json, messages_from_conversation,
    persist_chat_conversation_replacement_with_context,
    persist_chat_conversation_turn_with_context, restore_chat_snapshot, ChatTurnHistory,
};
use crate::executor::{stage_failed, RunError};
use rig_core::completion::Message;

pub(in crate::executor) fn pipeline_conversation_uri(loop_iter: &str, stage_path: &str) -> String {
    let key = serde_json::to_vec(&(loop_iter, stage_path)).expect("string tuple serializes");
    let key: String = if key.len() <= (255 - ".json".len()) / 2 {
        key.iter().map(|byte| format!("{byte:02x}")).collect()
    } else {
        use sha2::{Digest, Sha256};
        format!("sha256-{:x}", Sha256::digest(key))
    };
    format!("artifact://agent-conversation/{key}.json")
}

enum Scope {
    Chat,
    Pipeline(Option<String>),
}

#[derive(Default)]
struct Baseline {
    replacement: bool,
    prefix: Vec<Message>,
}

pub(in crate::executor) struct AgentConversation {
    scope: Scope,
    baseline: Baseline,
    turn: Option<usize>,
}

impl AgentConversation {
    pub(in crate::executor) fn is_chat(&self) -> bool {
        matches!(self.scope, Scope::Chat)
    }
}

pub(super) async fn pipeline_history(
    store: &dyn crate::executor::state::contracts::ArtifactRead,
    uri: &str,
) -> Result<Option<Vec<Message>>, RunError> {
    match crate::executor::gremlin::optional_content(store, uri).await {
        Ok(Some(json)) => {
            let messages = messages_from_conversation(&json).map_err(|error| {
                RunError::Message(format!("conversation artifact {uri} unparseable: {error}"))
            })?;
            Ok((!messages.is_empty()).then_some(messages))
        }
        Ok(None) => Ok(None),
        Err(error) => Err(RunError::Message(format!(
            "failed to read conversation artifact {uri}: {error}"
        ))),
    }
}

impl Gremlin {
    pub(in crate::executor) async fn begin_agent_conversation(
        &self,
        stage: &str,
    ) -> Result<AgentConversation, RunError> {
        let checkpoint = self
            .state
            .as_ref()
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
            .unwrap_or_default();
        let scope = if Self::checkpoint_is_chat(&checkpoint) {
            Scope::Chat
        } else {
            let path = projection::model_path(&checkpoint)
                .filter(|path| !path.is_empty())
                .map(|path| pipeline_conversation_uri(&self.loop_iter, &path));
            Scope::Pipeline(path)
        };
        if self.resume_cursor.is_none() {
            if let Scope::Pipeline(Some(uri)) = &scope {
                self.write_agent_conversation(uri, &[], stage).await?;
            }
        }
        Ok(AgentConversation {
            scope,
            baseline: Baseline::default(),
            turn: chat_turn_from_stage_name(stage),
        })
    }

    pub(in crate::executor) async fn restore_agent_conversation(
        &self,
        scope: &mut AgentConversation,
        stage: &str,
    ) -> Result<(Option<Vec<Message>>, Vec<RetainedContent>), RunError> {
        match &scope.scope {
            Scope::Chat => {
                let turn = scope.turn.ok_or_else(|| {
                    RunError::Message(format!(
                        "chat stage name '{stage}' does not contain a valid turn number"
                    ))
                })?;
                let (messages, prefix, retained) = restore_chat_snapshot(
                    &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
                    turn,
                )
                .await?;
                // Only committed earlier turns form the delta baseline. A current-turn
                // replacement owns the whole history and therefore has no prefix.
                scope.baseline.replacement = matches!(prefix, ChatTurnHistory::Replacement);
                scope.baseline.prefix = messages[..prefix.committed_prefix_len()].to_vec();
                Ok(((!messages.is_empty()).then_some(messages), retained))
            }
            // Some([]) still denotes resume: dispatch may have consumed every frame.
            Scope::Pipeline(Some(uri)) if self.resume_cursor.is_some() => Ok((
                pipeline_history(
                    &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
                    uri,
                )
                .await?,
                Vec::new(),
            )),
            _ => Ok((None, Vec::new())),
        }
    }

    async fn write_agent_conversation(
        &self,
        uri: &str,
        messages: &[Message],
        stage: &str,
    ) -> Result<(), RunError> {
        let json =
            conversation_to_json(messages, None).map_err(|error| stage_failed(stage, error))?;
        let uri =
            crate::artifacts::uri::Uri::parse(uri).map_err(|error| stage_failed(stage, error))?;
        crate::executor::gremlin::publish_bytes(self.state.as_ref(), &uri, json.as_bytes())
            .await
            .map_err(|error| stage_failed(stage, error))?;
        Ok(())
    }

    pub(in crate::executor) async fn persist_agent_conversation(
        &self,
        scope: &AgentConversation,
        conversation: &dyn Conversation,
        stage: &str,
    ) -> Result<(), RunError> {
        match &scope.scope {
            Scope::Chat => {
                if let Some(turn) = scope.turn {
                    let messages = conversation.messages();
                    if conversation.compacted_prefix() || scope.baseline.replacement {
                        if let Err(error) = persist_chat_conversation_replacement_with_context(
                            self.state.as_ref(),
                            turn,
                            &messages,
                            conversation.request_context(),
                            conversation.retained_content(),
                        )
                        .await
                        {
                            log::warn!("chat: failed to persist compacted conversation: {error}");
                        }
                    } else {
                        let diff = conversation_diff(&messages, &scope.baseline.prefix);
                        if let Err(error) = persist_chat_conversation_turn_with_context(
                            self.state.as_ref(),
                            turn,
                            &diff,
                            conversation.request_context(),
                            conversation.retained_content(),
                        )
                        .await
                        {
                            log::warn!("chat: failed to persist conversation turn {turn}: {error}");
                        }
                    }
                }
            }
            Scope::Pipeline(Some(uri)) => {
                self.write_agent_conversation(uri, &conversation.messages(), stage)
                    .await?
            }
            Scope::Pipeline(None) => {}
        }
        Ok(())
    }

    pub(in crate::executor) async fn cancel_agent_conversation(
        &self,
        scope: &AgentConversation,
        render_prompt: impl FnOnce() -> String,
        retained: &[RetainedContent],
    ) {
        if scope.is_chat() {
            if let Some(turn) = scope.turn {
                if let Err(error) = persist_chat_conversation_turn_with_context(
                    self.state.as_ref(),
                    turn,
                    &[Message::user(render_prompt())],
                    None,
                    retained,
                )
                .await
                {
                    log::warn!("chat: failed to persist conversation on cancel: {error}");
                }
            }
        }
    }
}

fn conversation_diff(messages: &[Message], prefix: &[Message]) -> Vec<Message> {
    if prefix.is_empty() || messages.len() < prefix.len() {
        return messages.to_vec();
    }
    if serde_json::to_string(&messages[..prefix.len()]).unwrap_or_default()
        == serde_json::to_string(prefix).unwrap_or_default()
    {
        messages[prefix.len()..].to_vec()
    } else {
        messages.to_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::artifacts::uri::Uri;
    use crate::executor::state::FileSystemStateStore;

    #[tokio::test]
    async fn saved_agent_history_is_isolated_by_stage_and_structural_iteration() {
        let store =
            FileSystemStateStore::create("gr-agent-resume", &Default::default(), true).unwrap();
        let saved = pipeline_conversation_uri("1~outer~2~inner~3", "outer/inner/check");
        crate::executor::gremlin::publish_bytes(
            &store,
            &Uri::parse(&saved).unwrap(),
            conversation_to_json(&[Message::user("saved execution only")], None)
                .unwrap()
                .as_bytes(),
        )
        .await
        .unwrap();

        let messages = pipeline_history(
            &crate::executor::gremlin::ArtifactReader::new(&store),
            &saved,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(serde_json::to_string(&messages)
            .unwrap()
            .contains("saved execution only"));

        for (scope, stage) in [
            ("1~outer~2~inner~3", "outer/inner/other"),
            ("1~outer~2~inner~4", "outer/inner/check"),
            ("1~outer~3~inner~3", "outer/inner/check"),
            ("1~outer~2~inner~3", "different/inner/check"),
        ] {
            let uri = pipeline_conversation_uri(scope, stage);
            assert_ne!(uri, saved);
            assert!(
                pipeline_history(&crate::executor::gremlin::ArtifactReader::new(&store), &uri)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn long_structural_paths_can_save_and_reload_checkpoints() {
        let store =
            FileSystemStateStore::create("gr-agent-long", &Default::default(), true).unwrap();
        let name = "a".repeat(40);
        let path = format!("{name}/{name}/{name}");
        let uri = pipeline_conversation_uri("1", &path);
        crate::executor::gremlin::publish_bytes(
            &store,
            &Uri::parse(&uri).unwrap(),
            conversation_to_json(&[Message::user("saved")], None)
                .unwrap()
                .as_bytes(),
        )
        .await
        .unwrap();
        assert!(pipeline_history(
            &crate::executor::gremlin::ArtifactReader::new(&store),
            &pipeline_conversation_uri("1", &path)
        )
        .await
        .unwrap()
        .is_some());
        assert_ne!(uri, pipeline_conversation_uri("2", &path));
        assert_ne!(uri, pipeline_conversation_uri("1", &(path + "b")));
    }

    #[tokio::test]
    async fn unsaved_agent_execution_starts_without_history() {
        let store =
            FileSystemStateStore::create("gr-agent-unsaved", &Default::default(), true).unwrap();
        let uri = pipeline_conversation_uri("1~loop~2", "loop/build");
        assert!(
            pipeline_history(&crate::executor::gremlin::ArtifactReader::new(&store), &uri)
                .await
                .unwrap()
                .is_none()
        );
        crate::executor::gremlin::publish_bytes(
            &store,
            &Uri::parse(&uri).unwrap(),
            conversation_to_json(&[], None).unwrap().as_bytes(),
        )
        .await
        .unwrap();
        assert!(
            pipeline_history(&crate::executor::gremlin::ArtifactReader::new(&store), &uri)
                .await
                .unwrap()
                .is_none()
        );
        crate::executor::gremlin::publish_bytes(&store, &Uri::parse(&uri).unwrap(), b"invalid")
            .await
            .unwrap();
        assert!(
            pipeline_history(&crate::executor::gremlin::ArtifactReader::new(&store), &uri)
                .await
                .is_err()
        );
    }
}
