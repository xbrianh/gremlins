//! Persisted chat turns, request-context decoding, and compacted-history replacement.

use crate::artifacts::uri::Uri;
use crate::clients::compaction::ResolvedRequestContext;
use crate::clients::conversation::RetainedContent;
use crate::executor::state::contracts::{optional_content, StateStore};
use rig_core::completion::Message;

type Conversation = (
    Vec<Message>,
    Option<ResolvedRequestContext>,
    Vec<RetainedContent>,
);

/// Deserialize messages from a conversation envelope.
pub(crate) fn messages_from_conversation(json: &str) -> Result<Vec<Message>, String> {
    conversation_from_json(json).map(|(messages, _, _)| messages)
}

fn conversation_from_json(json: &str) -> Result<Conversation, String> {
    if !json.trim_start().starts_with('{') {
        return Err("chat: failed to parse conversation artifact: expected JSON object".into());
    }
    let artifact: ConversationArtifact<Vec<Message>> = serde_json::from_str(json)
        .map_err(|e| format!("chat: failed to parse conversation artifact: {e}"))?;
    Ok((
        artifact.messages,
        artifact.request_context,
        artifact.retained_content,
    ))
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ConversationArtifact<M> {
    messages: M,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_context: Option<ResolvedRequestContext>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retained_content: Vec<RetainedContent>,
}

pub(crate) fn conversation_to_json(
    messages: &[Message],
    context: Option<ResolvedRequestContext>,
) -> Result<String, serde_json::Error> {
    serde_json::to_string(&ConversationArtifact {
        messages,
        request_context: context,
        retained_content: Vec::new(),
    })
}

/// Persist messages to `artifact://conversation/{turn:04}.json`.
/// Returns the canonical artifact path; write errors are propagated.
#[cfg(test)]
pub(crate) async fn persist_chat_conversation_turn(
    store: &dyn StateStore,
    turn: usize,
    messages: &[Message],
) -> Result<String, Box<dyn std::error::Error>> {
    persist_chat_conversation_turn_with_context(store, turn, messages, None, &[]).await
}

/// Bind the credential-free request context atomically with its committed messages.
pub(crate) async fn persist_chat_conversation_turn_with_context(
    store: &dyn StateStore,
    turn: usize,
    messages: &[Message],
    context: Option<ResolvedRequestContext>,
    retained_content: &[RetainedContent],
) -> Result<String, Box<dyn std::error::Error>> {
    let json = serde_json::to_string(&ConversationArtifact {
        messages,
        request_context: context,
        retained_content: retained_content.to_vec(),
    })
    .map_err(|e| format!("chat: failed to serialize conversation artifact for turn {turn}: {e}"))?;
    let uri = Uri::parse(&conversation_uri(turn))?;
    store.write_into_registry(&uri, &json).await
}

pub(crate) fn conversation_uri(turn: usize) -> String {
    format!("artifact://conversation/{turn:04}.json")
}

/// Derive a turn number from a chat stage name like `chat-0001`.
pub(crate) fn chat_turn_from_stage_name(name: &str) -> Option<usize> {
    name.strip_prefix("chat-").and_then(|s| s.parse().ok())
}

/// Best-effort clearing of partial messages from a cancelled turn.
pub(crate) async fn clear_chat_turn_artifact(store: &dyn StateStore, turn: usize) {
    if let Ok(uri) = Uri::parse(&conversation_uri(turn)) {
        if let Ok(json) = conversation_to_json(&[], None) {
            let _ = store.write_into_registry(&uri, &json).await;
        }
    }
}

#[cfg(test)]
pub(crate) async fn read_chat_conversation(
    store: &dyn StateStore,
    max_turn: Option<usize>,
) -> Vec<Message> {
    read_chat_conversation_with_context(store, max_turn).await.0
}

/// Restore a turn atomically from one ordered walk, keeping partial messages
/// outside the committed prefix. Only a missing current artifact is optional.
pub(crate) async fn restore_chat_snapshot(
    store: &dyn StateStore,
    current_turn: usize,
) -> Result<(Vec<Message>, usize, Vec<RetainedContent>), crate::executor::RunError> {
    use crate::executor::RunError;

    let mut messages = Vec::new();
    let mut prefix_len = 0;
    let mut retained_content = Vec::new();
    for turn in 1..=current_turn {
        let current = turn == current_turn;
        if current {
            prefix_len = messages.len();
        }
        let uri = conversation_uri(turn);
        let kind = if current {
            "current-turn conversation"
        } else {
            "conversation"
        };
        let json = match optional_content(store, &uri).await {
            Ok(Some(json)) => json,
            Ok(None) if current => break,
            Ok(None) => {
                return Err(RunError::Message(format!(
                    "required conversation artifact {uri} is missing"
                )))
            }
            Err(error) => {
                return Err(RunError::Message(format!(
                    "failed to read {kind} artifact {uri}: {error}"
                )))
            }
        };
        let (batch, _, retained) = conversation_from_json(&json).map_err(|error| {
            RunError::Message(format!("{kind} artifact {uri} unparseable: {error}"))
        })?;
        if !batch.is_empty() {
            retained_content = retained;
            messages.extend(batch);
        }
    }
    Ok((messages, prefix_len, retained_content))
}

/// The last nonempty committed turn owns the context; never inherit context
/// across a newer context-free turn. Empty cleared turns do not own it.
pub(crate) async fn read_chat_conversation_with_context(
    store: &dyn StateStore,
    max_turn: Option<usize>,
) -> Conversation {
    let mut retained_content = Vec::new();
    let mut all_msgs = Vec::new();
    let mut context = None;
    for t in 1.. {
        if max_turn.is_some_and(|max| t > max) {
            break;
        }
        let uri = conversation_uri(t);
        match optional_content(store, &uri).await {
            Ok(Some(json)) => match conversation_from_json(&json) {
                Ok((msgs, turn_context, turn_retained_content)) => {
                    if !msgs.is_empty() {
                        context = turn_context;
                        retained_content = turn_retained_content;
                    }
                    all_msgs.extend(msgs);
                }
                Err(_) => {
                    log::warn!("chat: conversation artifact {uri} unparseable; stopping walk");
                    break;
                }
            },
            Ok(None) => {
                break;
            }
            Err(_) => continue,
        }
    }
    (all_msgs, context, retained_content)
}

#[cfg(test)]
pub(crate) async fn persist_compacted_conversation(
    store: &dyn StateStore,
    messages: &[Message],
) -> Result<(), Box<dyn std::error::Error>> {
    persist_compacted_conversation_with_context(store, messages, None, &[]).await
}

/// Save replacement and context before clearing any old turn. Propagate both
/// replacement and cleanup failures rather than reporting lost history as saved.
pub(crate) async fn persist_compacted_conversation_with_context(
    store: &dyn StateStore,
    messages: &[Message],
    context: Option<ResolvedRequestContext>,
    retained_content: &[RetainedContent],
) -> Result<(), Box<dyn std::error::Error>> {
    persist_chat_conversation_turn_with_context(store, 1, messages, context, retained_content)
        .await?;

    // Enumerate registered artifacts: turns are unbounded and may have gaps.
    let keys = store.keys().await;
    for key in keys {
        let Some(name) = key.strip_prefix("artifact://conversation/") else {
            continue;
        };
        let Some(turn) = name
            .strip_suffix(".json")
            .and_then(|s| s.parse::<usize>().ok())
        else {
            continue;
        };
        if turn == 1 {
            continue;
        }
        let Ok(uri) = Uri::parse(&key) else {
            continue;
        };
        let json = conversation_to_json(&[], None)?;
        store.write_into_registry(&uri, &json).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn storage_round_trip_and_compaction_clear_sparse_turns() {
        let store = crate::executor::state::FileSystemStateStore::create(
            "conversation-storage",
            &serde_json::Map::new(),
            true,
        )
        .unwrap();
        assert!(restore_chat_snapshot(&store, 1).await.unwrap().0.is_empty());
        let missing = restore_chat_snapshot(&store, 2)
            .await
            .unwrap_err()
            .to_string();
        assert!(missing.contains(&conversation_uri(1)), "{missing}");
        let messages = vec![Message::user("original")];
        persist_chat_conversation_turn(&store, 1, &messages)
            .await
            .unwrap();
        let (restored, prefix_len, _) = restore_chat_snapshot(&store, 2).await.unwrap();
        assert_eq!(restored, messages);
        assert_eq!(prefix_len, messages.len());
        let damaged = Uri::parse(&conversation_uri(2)).unwrap();
        store
            .write_into_registry(&damaged, "not json")
            .await
            .unwrap();
        let error = restore_chat_snapshot(&store, 2)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(&conversation_uri(2)), "{error}");
        persist_chat_conversation_turn(&store, 1001, &messages)
            .await
            .unwrap();
        let unrelated = Uri::parse("artifact://conversation/notes.json").unwrap();
        store
            .write_into_registry(&unrelated, "retain")
            .await
            .unwrap();
        let compacted = vec![Message::assistant("summary")];
        persist_compacted_conversation(&store, &compacted)
            .await
            .unwrap();
        assert_eq!(
            store.content(&conversation_uri(1001), None).await.unwrap(),
            r#"{"messages":[]}"#
        );
        assert_eq!(
            store
                .content("artifact://conversation/notes.json", None)
                .await
                .unwrap(),
            "retain"
        );
        assert_eq!(
            serde_json::to_value(read_chat_conversation(&store, None).await).unwrap(),
            serde_json::to_value(compacted).unwrap(),
        );
        clear_chat_turn_artifact(&store, 1).await;
        assert_eq!(
            store.content(&conversation_uri(1), None).await.unwrap(),
            r#"{"messages":[]}"#
        );
    }

    #[test]
    fn conversation_decoder_rejects_invalid_artifacts() {
        for artifact in ["not json", "{}", "{\"messages\": false}", "null"] {
            assert!(conversation_from_json(artifact).is_err());
        }
    }
}
