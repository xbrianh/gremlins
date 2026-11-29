//! Persisted chat turns, request-context decoding, and compacted-history replacement.

use crate::artifacts::uri::Uri;
use crate::clients::compaction::ResolvedRequestContext;
use crate::executor::state::StateStore;
use rig_core::completion::Message;

/// Deserialize a legacy message array or a context-bearing conversation envelope.
pub(crate) fn messages_from_conversation(json: &str) -> Result<Vec<Message>, String> {
    conversation_from_json(json).map(|(messages, _)| messages)
}

fn conversation_from_json(
    json: &str,
) -> Result<(Vec<Message>, Option<ResolvedRequestContext>), String> {
    #[derive(serde::Deserialize)]
    #[serde(untagged)]
    enum ConversationArtifact {
        Legacy(Vec<Message>),
        Envelope {
            messages: Vec<Message>,
            #[serde(default)]
            request_context: Option<Box<ResolvedRequestContext>>,
        },
    }

    match serde_json::from_str(json)
        .map_err(|e| format!("chat: failed to parse conversation artifact: {e}"))?
    {
        ConversationArtifact::Legacy(messages) => Ok((messages, None)),
        ConversationArtifact::Envelope {
            messages,
            request_context,
        } => Ok((messages, request_context.map(|context| *context))),
    }
}

/// Persist messages to `artifact://conversation/{turn:04}.json`.
/// Returns the canonical artifact path; write errors are propagated.
pub(crate) async fn persist_chat_conversation_turn(
    store: &dyn StateStore,
    turn: usize,
    messages: &[Message],
) -> Result<String, Box<dyn std::error::Error>> {
    persist_chat_conversation_turn_with_context(store, turn, messages, None).await
}

/// Bind the credential-free request context atomically with its committed messages.
pub(crate) async fn persist_chat_conversation_turn_with_context(
    store: &dyn StateStore,
    turn: usize,
    messages: &[Message],
    context: Option<ResolvedRequestContext>,
) -> Result<String, Box<dyn std::error::Error>> {
    let value = match context {
        Some(context) => serde_json::json!({"messages": messages, "request_context": context}),
        None => serde_json::to_value(messages)?,
    };
    let json = serde_json::to_string(&value).map_err(|e| {
        format!("chat: failed to serialize conversation artifact for turn {turn}: {e}")
    })?;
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
        let _ = store.write_into_registry(&uri, "[]").await;
    }
}

#[cfg(test)]
pub(crate) async fn read_chat_conversation(
    store: &dyn StateStore,
    max_turn: Option<usize>,
) -> Vec<Message> {
    read_chat_conversation_with_context(store, max_turn).await.0
}

/// The last nonempty committed turn owns the context; never inherit context
/// across a newer legacy/context-free turn. Empty cleared turns do not own it.
pub(crate) async fn read_chat_conversation_with_context(
    store: &dyn StateStore,
    max_turn: Option<usize>,
) -> (Vec<Message>, Option<ResolvedRequestContext>) {
    let mut all_msgs = Vec::new();
    let mut context = None;
    for t in 1.. {
        if max_turn.is_some_and(|max| t > max) {
            break;
        }
        let uri = conversation_uri(t);
        match store.content(&uri, None).await {
            Ok(json) => match conversation_from_json(&json) {
                Ok((msgs, turn_context)) => {
                    if !msgs.is_empty() {
                        context = turn_context;
                    }
                    all_msgs.extend(msgs);
                }
                Err(_) => {
                    log::warn!("chat: conversation artifact {uri} unparseable; stopping walk");
                    break;
                }
            },
            Err(e)
                if e.downcast_ref::<crate::executor::state::MissingArtifact>()
                    .is_some() =>
            {
                break;
            }
            Err(_) => continue,
        }
    }
    (all_msgs, context)
}

#[cfg(test)]
pub(crate) async fn persist_compacted_conversation(
    store: &dyn StateStore,
    messages: &[Message],
) -> Result<(), Box<dyn std::error::Error>> {
    persist_compacted_conversation_with_context(store, messages, None).await
}

/// Save replacement and context before clearing any old turn. Propagate both
/// replacement and cleanup failures rather than reporting lost history as saved.
pub(crate) async fn persist_compacted_conversation_with_context(
    store: &dyn StateStore,
    messages: &[Message],
    context: Option<ResolvedRequestContext>,
) -> Result<(), Box<dyn std::error::Error>> {
    persist_chat_conversation_turn_with_context(store, 1, messages, context).await?;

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
        store.write_into_registry(&uri, "[]").await?;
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
        let messages = vec![Message::user("original")];
        persist_chat_conversation_turn(&store, 1, &messages)
            .await
            .unwrap();
        assert_eq!(
            store.content(&conversation_uri(1), None).await.unwrap(),
            serde_json::to_string(&serde_json::to_value(&messages).unwrap()).unwrap(),
        );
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
            "[]"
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
            "[]"
        );
    }

    #[test]
    fn conversation_decoder_accepts_legacy_arrays_and_envelopes() {
        let messages = vec![Message::user("saved history")];
        let value = serde_json::to_value(&messages).unwrap();
        for artifact in [value.clone(), serde_json::json!({"messages": value})] {
            let (restored, context) = conversation_from_json(&artifact.to_string()).unwrap();
            assert_eq!(serde_json::to_value(restored).unwrap(), value);
            assert!(context.is_none());
        }
        // Older envelopes have no provider and must remain readable.
        let artifact = serde_json::json!({
            "messages": value,
            "request_context": {
                "model": "old-model", "system": null, "tools": [],
                "extra": null, "temperature": null, "max_tokens": null
            }
        });
        let (restored, context) = conversation_from_json(&artifact.to_string()).unwrap();
        assert_eq!(serde_json::to_value(restored).unwrap(), value);
        let context = context.unwrap();
        assert!(context.provider.is_empty());
        assert!(context.system.is_none());
        assert_eq!(context.model, "old-model");
    }

    #[test]
    fn conversation_decoder_rejects_invalid_artifacts() {
        for artifact in ["not json", "{}", "{\"messages\": false}", "null"] {
            assert!(conversation_from_json(artifact).is_err());
        }
    }
}
