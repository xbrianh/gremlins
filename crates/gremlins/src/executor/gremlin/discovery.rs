//! Logical request admission, persisted identity selection and catalogue policy.
//! Enumeration for an ID starts only after validation.

use serde::de::{MapAccess, Visitor};
use serde::Deserializer;
use std::collections::HashMap;

use serde_json::{Map, Value};

use crate::executor::state::{
    self,
    contracts::{StateError, StateStore},
};

type Store = Box<dyn StateStore + Send + Sync>;

/// Best-effort chat observations within one captured namespace.
pub struct ChatPrefetchReader {
    namespace: state::Namespace,
}

impl ChatPrefetchReader {
    /// Capture the configured namespace once.
    pub fn capture() -> Self {
        Self {
            namespace: state::Namespace::capture(),
        }
    }

    /// Read the latest exact recorded identity, then observe its facts afresh.
    pub fn summary(&self, id: &str) -> Option<ChatAttemptSummary> {
        super::check_gremlin_id(id).ok()?;
        let (_, store) = select(&self.namespace, id).ok()??;
        let value = decode_object(store.read_checkpoint().ok()?.bytes()).ok()?;
        if !identifies(&value, id) {
            return None;
        }
        let bail_detail =
            super::stage_errors::observe_detail(&value, |slot| slot.read(store.as_ref()));
        let string = |key| value.get(key).and_then(Value::as_str).map(str::to_owned);
        Some(ChatAttemptSummary {
            status: string("status"),
            stage: string("stage"),
            error: string("error"),
            bail_detail,
        })
    }
}

/// Detached literal facts; no storage or I/O capability is retained.
pub struct ChatAttemptSummary {
    status: Option<String>,
    stage: Option<String>,
    error: Option<String>,
    bail_detail: Option<String>,
}

impl ChatAttemptSummary {
    pub fn status(&self) -> Option<&str> {
        self.status.as_deref()
    }

    pub fn stage(&self) -> Option<&str> {
        self.stage.as_deref()
    }

    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    pub fn bail_detail(&self) -> Option<&str> {
        self.bail_detail.as_deref()
    }
}

fn attempt_base(key: &str) -> Option<&str> {
    let (base, suffix) = key.rsplit_once('-')?;
    (suffix.len() == 4 && suffix.bytes().all(|byte| byte.is_ascii_digit())).then_some(base)
}

pub(super) fn attempt_keys(
    namespace: &state::Namespace,
    id: &str,
) -> Result<Vec<String>, StateError> {
    super::check_gremlin_id(id)?;
    Ok(namespace
        .list(&format!("{id}-"))?
        .into_iter()
        .filter(|key| attempt_base(key) == Some(id))
        .collect())
}

fn select(namespace: &state::Namespace, id: &str) -> Result<Option<(String, Store)>, StateError> {
    let mut keys = attempt_keys(namespace, id)?;
    keys.sort_unstable();
    for key in keys.into_iter().rev() {
        let store = namespace.open(&key)?;
        let Ok(snapshot) = store.read_checkpoint() else {
            continue;
        };
        let Ok(checkpoint) = decode_object(snapshot.bytes()) else {
            continue;
        };
        if identifies(&checkpoint, id) {
            return Ok(Some((key, store)));
        }
    }
    Ok(None)
}

fn decode_object(bytes: &[u8]) -> Result<Map<String, Value>, serde_json::Error> {
    struct Object;

    impl<'de> Visitor<'de> for Object {
        type Value = Map<String, Value>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a checkpoint object with an unambiguous id")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Self::Value, A::Error> {
            let mut object = Map::new();
            while let Some((key, value)) = entries.next_entry::<String, Value>()? {
                if key == "id" && object.contains_key("id") {
                    return Err(serde::de::Error::custom("duplicate checkpoint id"));
                }
                object.insert(key, value);
            }
            Ok(object)
        }
    }

    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    let object = decoder.deserialize_map(Object)?;
    decoder.end()?;
    Ok(object)
}

fn identifies(checkpoint: &Map<String, Value>, id: &str) -> bool {
    checkpoint.get("id").and_then(Value::as_str) == Some(id)
}

pub(super) fn confirmed_checkpoint(
    id: &super::GremlinId,
    snapshot: &state::contracts::CheckpointSnapshot,
) -> Result<Map<String, Value>, String> {
    let checkpoint = decode_object(snapshot.bytes()).map_err(|error| error.to_string())?;
    if identifies(&checkpoint, id.as_str()) {
        Ok(checkpoint)
    } else {
        Err("checkpoint does not identify the requested gremlin".into())
    }
}

pub(super) fn confirmed_store(
    id: &super::GremlinId,
) -> Result<(Store, Map<String, Value>), crate::executor::RunError> {
    let store = required(id.as_str())?;
    let checkpoint = confirmed_checkpoint(id, &store.read_checkpoint()?)
        .map_err(crate::executor::RunError::Message)?;
    Ok((store, checkpoint))
}

pub(super) fn required(id: &str) -> Result<Store, StateError> {
    optional(id)?.ok_or_else(|| StateError::Other(format!("no state directory for {id:?}")))
}

pub(super) fn optional(id: &str) -> Result<Option<Store>, StateError> {
    super::check_gremlin_id(id)?;
    select(&state::Namespace::capture(), id).map(|selected| selected.map(|(_, store)| store))
}

pub(super) struct CatalogueEntry {
    pub(super) id: String,
    pub(super) snapshot: Map<String, Value>,
    pub(super) display_state_dir: String,
    pub(super) display_artifact_dir: String,
    pub(super) display_blob: String,
    pub(super) finished_marker_absent: bool,
    pub(super) bail_info: Option<Map<String, Value>>,
}

pub(super) fn catalogue() -> Vec<CatalogueEntry> {
    let namespace = state::Namespace::capture();
    let Ok(keys) = namespace.list("") else {
        return Vec::new();
    };
    let mut latest = HashMap::new();
    for key in keys {
        let Ok(store) = namespace.open(&key) else {
            continue;
        };
        let raw = store
            .read_checkpoint()
            .ok()
            .and_then(|snapshot| decode_object(snapshot.bytes()).ok())
            .unwrap_or_default();
        let id = raw
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .or_else(|| attempt_base(&key).map(str::to_owned))
            .unwrap_or_else(|| key.clone());
        if latest
            .get(&id)
            .is_none_or(|(previous, _, _)| key > *previous)
        {
            latest.insert(id, (key, raw, store));
        }
    }
    latest
        .into_iter()
        .filter_map(|(id, (_, snapshot, store))| {
            if super::MarkerSlot::CLOSED.exists(store.as_ref()) || snapshot.is_empty() {
                return None;
            }
            let finished_marker_absent = matches!(
                super::MarkerSlot::FINISHED.try_exists(store.as_ref()),
                Ok(false)
            );
            let display_state_dir = store.state_uri_display();
            let display_artifact_dir = store.artifact_uri_display();
            let display_blob = state::contracts::AppendSlot::RUN_LOG.display(store.as_ref());
            let bail_info =
                super::stage_errors::observe(&snapshot, |slot| slot.read(store.as_ref()));
            Some(CatalogueEntry {
                id,
                snapshot,
                display_state_dir,
                display_artifact_dir,
                display_blob,
                finished_marker_absent,
                bail_info,
            })
        })
        .collect()
}

#[cfg(feature = "store-test-support")]
impl super::Gremlin {
    pub(crate) fn assert_info_active_entries_saved(expected: &Value) {
        let record = required("gr-info-active")
            .and_then(|store| store.read_checkpoint()?.decode_object())
            .expect("read info fixture record strictly");
        assert_eq!(record.get(super::ACTIVE_INVOCATIONS), Some(expected));
    }
}

#[cfg(test)]
pub(super) fn fixture_attempt_key(id: &str) -> String {
    super::check_gremlin_id(id).expect("valid fixture ID");
    select(&state::Namespace::capture(), id)
        .expect("enumerate persisted fixture attempts")
        .expect("select persisted fixture attempt")
        .0
}
