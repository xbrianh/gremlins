//! Logical request admission, persisted identity selection and catalogue policy.
//! Enumeration for an ID starts only after validation.

use serde::de::{MapAccess, Visitor};
use serde::Deserializer;
use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value};

use crate::executor::state::{
    self,
    contracts::{StateError, StateStore},
};

type Store = Box<dyn StateStore + Send + Sync>;
type ConfirmedStore = (Store, (state::Namespace, String), Map<String, Value>);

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
        let bail_detail = super::stage_errors::observe_detail(&value, |name| store.read_blob(name));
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

fn split_attempt(key: &str) -> Option<(&str, &str)> {
    let (base, suffix) = key.rsplit_once('-')?;
    (suffix.len() == 4 && suffix.bytes().all(|byte| byte.is_ascii_digit()))
        .then_some((base, suffix))
}

fn attempt_base(key: &str) -> Option<&str> {
    split_attempt(key).map(|(base, _)| base)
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

pub(super) fn first_key(id: &str) -> String {
    format!("{id}-0001")
}

pub(super) fn next_key(key: &str) -> Result<String, String> {
    let (base, suffix) = split_attempt(key).ok_or("invalid retained attempt key")?;
    let number: u32 = suffix.parse().map_err(|_| "invalid attempt")?;
    let next = number
        .checked_add(1)
        .filter(|n| *n <= 9999)
        .ok_or("namespace attempt numbering exhausted at 9999")?;
    Ok(format!("{base}-{next:04}"))
}

pub(super) fn occupied_ids(prefix: &str) -> std::io::Result<HashSet<String>> {
    Ok(state::Namespace::capture()
        .occupied_keys(prefix)?
        .into_iter()
        .filter_map(|key| attempt_base(&key).map(str::to_owned))
        .collect())
}

pub(super) fn remove_exact(
    namespace: &state::Namespace,
    key: &str,
    id: &super::GremlinId,
    proposed: Option<&Map<String, Value>>,
) {
    let result = (|| -> Result<(), String> {
        let snapshot = namespace
            .open(key)
            .and_then(|store| store.read_checkpoint())
            .map_err(|e| e.to_string())?;
        let checkpoint = confirmed_checkpoint(id, &snapshot)?;
        if proposed.is_some_and(|proposed| proposed != &checkpoint) {
            return Ok(());
        }
        namespace.delete(key).map_err(|e| e.to_string())
    })();
    if let Err(error) = result {
        log::warn!("gremlin {id}: retained namespace {key:?}: {error}");
    }
}

pub(super) fn purge(namespace: &state::Namespace, id: &super::GremlinId) {
    match attempt_keys(namespace, id.as_str()) {
        Ok(keys) => {
            for key in keys {
                remove_exact(namespace, &key, id, None);
            }
        }
        Err(error) => log::warn!("gremlin {id}: could not list purge namespace: {error}"),
    }
}

pub(super) fn required_location(
    id: &str,
) -> Result<(Store, (state::Namespace, String)), StateError> {
    let namespace = state::Namespace::capture();
    required_in(&namespace, id).map(|(store, key)| (store, (namespace, key)))
}

pub(super) fn required_in(
    namespace: &state::Namespace,
    id: &str,
) -> Result<(Store, String), StateError> {
    super::check_gremlin_id(id)?;
    select(namespace, id)?
        .map(|(key, store)| (store, key))
        .ok_or_else(|| StateError::Other(format!("no state directory for {id:?}")))
}

pub(super) fn confirmed_store(
    id: &super::GremlinId,
) -> Result<ConfirmedStore, crate::executor::RunError> {
    let (store, location) = required_location(id.as_str())?;
    let checkpoint = confirmed_checkpoint(id, &store.read_checkpoint()?)
        .map_err(crate::executor::RunError::Message)?;
    Ok((store, location, checkpoint))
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
            if store
                .as_ref()
                .exists(crate::executor::gremlin::CLOSED)
                .unwrap_or(false)
                || snapshot.is_empty()
            {
                return None;
            }
            let finished_marker_absent = matches!(
                store.as_ref().exists(crate::executor::gremlin::FINISHED),
                Ok(false)
            );
            let display_state_dir = store.state_uri_display();
            let display_artifact_dir = store.artifact_uri_display();
            let display_blob = store
                .as_ref()
                .blob_uri_display(crate::executor::run_log::RUN_LOG);
            let bail_info = super::stage_errors::observe(&snapshot, |name| store.read_blob(name));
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

#[cfg(test)]
pub(super) fn fixture_attempt_key(id: &str) -> String {
    super::check_gremlin_id(id).expect("valid fixture ID");
    select(&state::Namespace::capture(), id)
        .expect("enumerate persisted fixture attempts")
        .expect("select persisted fixture attempt")
        .0
}
