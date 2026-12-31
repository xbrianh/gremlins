//! Persisted chat turns, request-context decoding, and compacted-history replacement.

use crate::clients::compaction::ResolvedRequestContext;
use crate::clients::conversation::RetainedContent;
use crate::executor::gremlin::{optional_content, ArtifactReader};
use crate::executor::state::contracts::{ArtifactRead, StateStore};
use crate::executor::state::Uri;
use crate::executor::RunError;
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
    let artifact = decode_conversation_artifact(json)?;
    Ok((
        artifact.messages,
        artifact.request_context,
        artifact.retained_content,
    ))
}

fn decode_conversation_artifact(json: &str) -> Result<ConversationArtifact<Vec<Message>>, String> {
    if !json.trim_start().starts_with('{') {
        return Err("chat: failed to parse conversation artifact: expected JSON object".into());
    }
    serde_json::from_str(json)
        .map_err(|e| format!("chat: failed to parse conversation artifact: {e}"))
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ConversationArtifact<M> {
    messages: M,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_context: Option<ResolvedRequestContext>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retained_content: Vec<RetainedContent>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    replacement: bool,
}

pub(crate) fn conversation_to_json(
    messages: &[Message],
    context: Option<ResolvedRequestContext>,
) -> Result<String, serde_json::Error> {
    serde_json::to_string(&ConversationArtifact {
        messages,
        request_context: context,
        retained_content: Vec::new(),
        replacement: false,
    })
}

/// Persist messages to `artifact://conversation/{turn:04}.json`.
/// Returns the canonical artifact path; write errors are propagated.
#[cfg(test)]
pub(crate) async fn persist_chat_conversation_turn(
    store: &dyn StateStore,
    turn: usize,
    messages: &[Message],
) -> Result<(), Box<dyn std::error::Error>> {
    persist_chat_conversation_turn_with_context(store, turn, messages, None, &[]).await
}

/// Bind the credential-free request context atomically with its committed messages.
pub(crate) async fn persist_chat_conversation_turn_with_context(
    store: &dyn StateStore,
    turn: usize,
    messages: &[Message],
    context: Option<ResolvedRequestContext>,
    retained_content: &[RetainedContent],
) -> Result<(), Box<dyn std::error::Error>> {
    persist_conversation_artifact(store, turn, messages, context, retained_content, false).await
}

pub(crate) async fn persist_chat_conversation_replacement_with_context(
    store: &dyn StateStore,
    turn: usize,
    messages: &[Message],
    context: Option<ResolvedRequestContext>,
    retained_content: &[RetainedContent],
) -> Result<(), Box<dyn std::error::Error>> {
    persist_conversation_artifact(store, turn, messages, context, retained_content, true).await
}

async fn persist_conversation_artifact(
    store: &dyn StateStore,
    turn: usize,
    messages: &[Message],
    context: Option<ResolvedRequestContext>,
    retained_content: &[RetainedContent],
    replacement: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let uri_string = conversation_uri(turn);
    let json = serde_json::to_string(&ConversationArtifact {
        messages,
        request_context: context,
        retained_content: retained_content.to_vec(),
        replacement,
    })
    .map_err(|e| format!("chat: failed to serialize conversation artifact {uri_string}: {e}"))?;
    let uri = Uri::parse(&uri_string).map_err(|e| {
        format!("chat: failed to parse conversation artifact URI {uri_string}: {e}")
    })?;
    crate::executor::gremlin::publish_bytes(store, &uri, json.as_bytes())
        .await
        .map_err(|e| {
            format!("chat: failed to publish conversation artifact {uri_string}: {e}").into()
        })
}

/// Reclaim superseded payloads after a replacement turn has completed successfully.
/// Keep the numbered artifacts so snapshot readers can still walk the full sequence.
pub(crate) async fn finalize_chat_conversation_turn(
    store: &dyn StateStore,
    turn: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(json) = optional_content(&ArtifactReader::new(store), &conversation_uri(turn)).await?
    else {
        return Ok(());
    };
    if !decode_conversation_artifact(&json)?.replacement {
        return Ok(());
    }

    let empty = conversation_to_json(&[], None)?;
    for previous in 1..turn {
        let uri = Uri::parse(&conversation_uri(previous))?;
        crate::executor::gremlin::publish_bytes(store, &uri, empty.as_bytes()).await?;
    }
    Ok(())
}

pub(crate) fn conversation_uri(turn: usize) -> String {
    format!("artifact://conversation/{turn:04}.json")
}

/// Derive a turn number from a chat stage name like `chat-0001`.
pub(crate) fn chat_turn_from_stage_name(name: &str) -> Option<usize> {
    name.strip_prefix("chat-").and_then(|s| s.parse().ok())
}

/// Clear partial messages, propagating encoding and storage failures.
pub(crate) async fn clear_chat_turn_artifact(
    store: &dyn StateStore,
    turn: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let uri = Uri::parse(&conversation_uri(turn))?;
    let json = conversation_to_json(&[], None)?;
    crate::executor::gremlin::publish_bytes(store, &uri, json.as_bytes()).await?;
    Ok(())
}

#[cfg(test)]
pub(crate) async fn read_chat_conversation(
    store: &dyn ArtifactRead,
    max_turn: Option<usize>,
) -> Vec<Message> {
    read_chat_conversation_with_context(store, max_turn)
        .await
        .unwrap()
        .0
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ChatTurnHistory {
    Delta { committed_prefix_len: usize },
    Replacement,
}

impl ChatTurnHistory {
    pub(crate) fn committed_prefix_len(&self) -> usize {
        match self {
            Self::Delta {
                committed_prefix_len,
            } => *committed_prefix_len,
            Self::Replacement => 0,
        }
    }
}

/// Restore a turn from one ordered walk, keeping partial messages outside the
/// committed prefix. Only a missing current artifact is optional.
pub(crate) async fn restore_chat_snapshot(
    store: &dyn ArtifactRead,
    current_turn: usize,
) -> Result<(Vec<Message>, ChatTurnHistory, Vec<RetainedContent>), crate::executor::RunError> {
    use crate::executor::RunError;

    let mut messages = Vec::new();
    let mut history = ChatTurnHistory::Delta {
        committed_prefix_len: 0,
    };
    let mut retained_content = Vec::new();
    for turn in 1..=current_turn {
        let current = turn == current_turn;
        if current {
            history = ChatTurnHistory::Delta {
                committed_prefix_len: messages.len(),
            };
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
        let artifact = decode_conversation_artifact(&json).map_err(|error| {
            RunError::Message(format!("{kind} artifact {uri} unparseable: {error}"))
        })?;
        if artifact.replacement {
            messages.clear();
            if current {
                history = ChatTurnHistory::Replacement;
            }
        }
        if artifact.replacement || !artifact.messages.is_empty() {
            retained_content = artifact.retained_content;
            messages.extend(artifact.messages);
        }
    }
    Ok((messages, history, retained_content))
}

/// Replacements reset history and metadata. Ordinary nonempty turns append and
/// own the metadata; empty cleared turns contribute nothing.
pub(crate) async fn read_chat_conversation_with_context(
    store: &dyn ArtifactRead,
    max_turn: Option<usize>,
) -> Result<Conversation, RunError> {
    let mut retained_content = Vec::new();
    let mut all_msgs = Vec::new();
    let mut context = None;
    for t in 1.. {
        if max_turn.is_some_and(|max| t > max) {
            break;
        }
        let uri = conversation_uri(t);
        let Some(json) = optional_content(store, &uri).await.map_err(|error| {
            RunError::Message(format!(
                "failed to read conversation artifact {uri}: {error}"
            ))
        })?
        else {
            break;
        };
        let artifact = decode_conversation_artifact(&json).map_err(|error| {
            RunError::Message(format!("conversation artifact {uri} unparseable: {error}"))
        })?;
        if artifact.replacement {
            all_msgs.clear();
        }
        if artifact.replacement || !artifact.messages.is_empty() {
            context = artifact.request_context;
            retained_content = artifact.retained_content;
        }
        all_msgs.extend(artifact.messages);
    }
    Ok((all_msgs, context, retained_content))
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
    let keys = ArtifactReader::new(store).keys().await?;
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
        crate::executor::gremlin::publish_bytes(store, &uri, json.as_bytes()).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::state::contracts::ArtifactRead;

    #[tokio::test]
    async fn storage_round_trip_and_compaction_clear_sparse_turns() {
        let store = Box::new(crate::executor::state::temporary_store());
        assert!(
            restore_chat_snapshot(&ArtifactReader::new(store.as_ref()), 1)
                .await
                .unwrap()
                .0
                .is_empty()
        );
        let missing = restore_chat_snapshot(&ArtifactReader::new(store.as_ref()), 2)
            .await
            .unwrap_err()
            .to_string();
        assert!(missing.contains(&conversation_uri(1)), "{missing}");
        let messages = vec![Message::user("original")];
        persist_chat_conversation_turn(store.as_ref(), 1, &messages)
            .await
            .unwrap();
        let (restored, prefix_len, _) =
            restore_chat_snapshot(&ArtifactReader::new(store.as_ref()), 2)
                .await
                .unwrap();
        assert_eq!(restored, messages);
        assert_eq!(prefix_len.committed_prefix_len(), messages.len());
        let damaged = Uri::parse(&conversation_uri(2)).unwrap();
        crate::executor::gremlin::publish_bytes(store.as_ref(), &damaged, b"not json")
            .await
            .unwrap();
        let error = restore_chat_snapshot(&ArtifactReader::new(store.as_ref()), 2)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(&conversation_uri(2)), "{error}");
        persist_chat_conversation_turn(store.as_ref(), 1001, &messages)
            .await
            .unwrap();
        let unrelated = Uri::parse("artifact://conversation/notes.json").unwrap();
        crate::executor::gremlin::publish_bytes(store.as_ref(), &unrelated, b"retain")
            .await
            .unwrap();
        let compacted = vec![Message::assistant("summary")];
        persist_compacted_conversation(store.as_ref(), &compacted)
            .await
            .unwrap();
        assert_eq!(
            ArtifactRead::content(
                &ArtifactReader::new(store.as_ref()),
                &conversation_uri(1001),
                None
            )
            .await
            .unwrap(),
            r#"{"messages":[]}"#
        );
        assert_eq!(
            ArtifactRead::content(
                &ArtifactReader::new(store.as_ref()),
                "artifact://conversation/notes.json",
                None
            )
            .await
            .unwrap(),
            "retain"
        );
        assert_eq!(
            serde_json::to_value(
                read_chat_conversation(&ArtifactReader::new(store.as_ref()), None).await
            )
            .unwrap(),
            serde_json::to_value(compacted).unwrap(),
        );
        clear_chat_turn_artifact(store.as_ref(), 1).await.unwrap();
        assert_eq!(
            ArtifactRead::content(
                &ArtifactReader::new(store.as_ref()),
                &conversation_uri(1),
                None
            )
            .await
            .unwrap(),
            r#"{"messages":[]}"#
        );
    }

    #[tokio::test]
    async fn automatic_replacement_can_be_discarded_or_kept() {
        let store = Box::new(crate::executor::state::temporary_store());
        let original = vec![
            Message::user("original task"),
            Message::assistant("original answer"),
        ];
        let original_context: ResolvedRequestContext = serde_json::from_value(serde_json::json!({
            "usage_attribution": null, "provider": "anthropic", "model": "original-model",
            "system": "original system", "tools": [], "extra": {},
            "temperature": null, "max_tokens": 4096
        }))
        .unwrap();
        let retained = vec![RetainedContent {
            key: "instructions".into(),
            text: "original verbatim instructions".into(),
        }];
        persist_chat_conversation_turn_with_context(
            store.as_ref(),
            1,
            &original,
            Some(original_context.clone()),
            &retained,
        )
        .await
        .unwrap();
        let compacted = vec![Message::assistant("summary"), Message::user("second task")];
        persist_chat_conversation_replacement_with_context(
            store.as_ref(),
            2,
            &compacted,
            None,
            &[],
        )
        .await
        .unwrap();

        let (messages, context, content) =
            read_chat_conversation_with_context(&ArtifactReader::new(store.as_ref()), None)
                .await
                .unwrap();
        assert_eq!(messages, compacted);
        assert!(context.is_none());
        assert!(content.is_empty());
        let (messages, history, content) =
            restore_chat_snapshot(&ArtifactReader::new(store.as_ref()), 2)
                .await
                .unwrap();
        assert_eq!(messages, compacted);
        assert_eq!(history, ChatTurnHistory::Replacement);
        assert_eq!(history.committed_prefix_len(), 0);
        assert!(content.is_empty());

        clear_chat_turn_artifact(store.as_ref(), 2).await.unwrap();
        let (messages, context, content) =
            read_chat_conversation_with_context(&ArtifactReader::new(store.as_ref()), None)
                .await
                .unwrap();
        assert_eq!(messages, original);
        assert_eq!(
            serde_json::to_value(context).unwrap(),
            serde_json::to_value(Some(original_context)).unwrap()
        );
        assert_eq!(content, retained);
        let (messages, history, content) =
            restore_chat_snapshot(&ArtifactReader::new(store.as_ref()), 2)
                .await
                .unwrap();
        assert_eq!(messages, original);
        assert_eq!(history.committed_prefix_len(), original.len());
        assert_eq!(content, retained);

        persist_chat_conversation_replacement_with_context(
            store.as_ref(),
            2,
            &compacted,
            None,
            &retained,
        )
        .await
        .unwrap();
        let mut resumed = restore_chat_snapshot(&ArtifactReader::new(store.as_ref()), 2)
            .await
            .unwrap()
            .0;
        resumed.push(Message::assistant("resumed answer"));
        persist_chat_conversation_replacement_with_context(
            store.as_ref(),
            2,
            &resumed,
            None,
            &retained,
        )
        .await
        .unwrap();
        finalize_chat_conversation_turn(store.as_ref(), 2)
            .await
            .unwrap();
        assert!(ArtifactReader::new(store.as_ref())
            .keys()
            .await
            .unwrap()
            .contains(&conversation_uri(1)));
        let cleared = ArtifactRead::content(
            &ArtifactReader::new(store.as_ref()),
            &conversation_uri(1),
            None,
        )
        .await
        .unwrap();
        assert_eq!(cleared, r#"{"messages":[]}"#);
        let artifact = decode_conversation_artifact(&cleared).unwrap();
        assert!(artifact.messages.is_empty());
        assert!(artifact.request_context.is_none());
        assert!(artifact.retained_content.is_empty());
        assert!(!artifact.replacement);
        let (messages, context, content) =
            read_chat_conversation_with_context(&ArtifactReader::new(store.as_ref()), None)
                .await
                .unwrap();
        assert_eq!(messages, resumed);
        assert!(context.is_none());
        assert_eq!(content, retained);
        let (messages, history, content) =
            restore_chat_snapshot(&ArtifactReader::new(store.as_ref()), 3)
                .await
                .unwrap();
        assert_eq!(messages, resumed);
        assert_eq!(history.committed_prefix_len(), resumed.len());
        assert_eq!(content, retained);
        let next = vec![Message::user("next task")];
        persist_chat_conversation_turn_with_context(store.as_ref(), 3, &next, None, &retained)
            .await
            .unwrap();
        let replacement = ArtifactRead::content(
            &ArtifactReader::new(store.as_ref()),
            &conversation_uri(2),
            None,
        )
        .await
        .unwrap();
        finalize_chat_conversation_turn(store.as_ref(), 3)
            .await
            .unwrap();
        assert_eq!(
            ArtifactRead::content(
                &ArtifactReader::new(store.as_ref()),
                &conversation_uri(2),
                None
            )
            .await
            .unwrap(),
            replacement
        );
        let prefix_len = resumed.len();
        resumed.extend(next);
        assert_eq!(
            read_chat_conversation_with_context(&ArtifactReader::new(store.as_ref()), None)
                .await
                .unwrap()
                .0,
            resumed
        );
        let (messages, history, content) =
            restore_chat_snapshot(&ArtifactReader::new(store.as_ref()), 3)
                .await
                .unwrap();
        assert_eq!(messages, resumed);
        assert_eq!(history.committed_prefix_len(), prefix_len);
        assert_eq!(content, retained);
    }

    #[test]
    fn conversation_decoder_rejects_invalid_artifacts() {
        for artifact in ["not json", "{}", "{\"messages\": false}", "null"] {
            assert!(conversation_from_json(artifact).is_err());
        }
    }
}
