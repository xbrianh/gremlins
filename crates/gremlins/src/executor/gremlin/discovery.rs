//! Logical request admission, persisted identity selection and catalogue policy.
//! Enumeration for an ID starts only after validation.

use serde::de::{MapAccess, Visitor};
use serde::Deserializer;
use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value};

use crate::executor::RunError;
use gremlins_state::contracts::{StateError, StateStore};

type Store = Box<dyn StateStore + Send + Sync>;
type ConfirmedStore = (
    Store,
    (gremlins_state::Namespace, String),
    Map<String, Value>,
);

/// Chat observations within one captured namespace, preserving storage errors.
pub struct ChatPrefetchReader {
    namespace: gremlins_state::Namespace,
}

impl ChatPrefetchReader {
    /// Capture the configured namespace once.
    pub fn capture() -> Self {
        Self {
            namespace: crate::executor::gremlin::namespace(),
        }
    }

    /// Read the latest exact recorded identity, then observe its facts afresh.
    pub async fn summary(&self, id: &str) -> Result<Option<ChatAttemptSummary>, StateError> {
        super::check_gremlin_id(id)?;
        let Some((_, store)) = scan(&self.namespace, id, Err).await? else {
            return Ok(None);
        };
        let value = decode_object(store.read_checkpoint().await?.bytes())?;
        if !identifies(&value, id) {
            return Ok(None);
        }
        let bail_detail = super::stage_errors::observe_detail(&value, store.as_ref()).await?;
        let string = |key| value.get(key).and_then(Value::as_str).map(str::to_owned);
        Ok(Some(ChatAttemptSummary {
            status: string("status"),
            stage: string("stage"),
            error: string("error"),
            bail_detail,
        }))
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

pub(super) async fn attempt_keys(
    namespace: &gremlins_state::Namespace,
    id: &str,
) -> Result<Vec<String>, StateError> {
    super::check_gremlin_id(id)?;
    Ok(namespace
        .list(&format!("{id}-"))
        .await?
        .into_iter()
        .map(|(key, _)| key)
        .filter(|key| attempt_base(key) == Some(id))
        .collect())
}

async fn select(
    namespace: &gremlins_state::Namespace,
    id: &str,
) -> Result<Option<(String, Store)>, StateError> {
    scan(namespace, id, Err).await
}

async fn select_for_purge(
    namespace: &gremlins_state::Namespace,
    id: &str,
) -> Result<Option<(String, Store)>, StateError> {
    let mut first_error = None;
    let selected = scan(namespace, id, |error| {
        first_error.get_or_insert(error);
        Ok(())
    })
    .await?;
    match selected {
        Some(selected) => Ok(Some(selected)),
        None => first_error.map_or(Ok(None), Err),
    }
}

async fn scan(
    namespace: &gremlins_state::Namespace,
    id: &str,
    mut checkpoint_error: impl FnMut(StateError) -> Result<(), StateError>,
) -> Result<Option<(String, Store)>, StateError> {
    let mut keys = attempt_keys(namespace, id).await?;
    keys.sort_unstable_by(|left, right| right.cmp(left));
    for key in keys {
        let store = namespace.open(&key).await?;
        let checkpoint = store
            .read_checkpoint()
            .await
            .and_then(|snapshot| decode_object(snapshot.bytes()).map_err(StateError::from));
        let checkpoint = match checkpoint {
            Ok(checkpoint) => checkpoint,
            Err(error) => {
                checkpoint_error(error)?;
                continue;
            }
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
    snapshot: &gremlins_state::contracts::CheckpointSnapshot,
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

pub(super) async fn occupied_ids(prefix: &str) -> std::io::Result<HashSet<String>> {
    Ok(crate::executor::gremlin::namespace()
        .occupied_keys(prefix)
        .await?
        .into_iter()
        .filter_map(|key| attempt_base(&key).map(str::to_owned))
        .collect())
}

pub(super) async fn remove_exact(
    namespace: &gremlins_state::Namespace,
    key: &str,
    id: &super::GremlinId,
    proposed: Option<&Map<String, Value>>,
) {
    let result = async {
        let store = namespace.open(key).await.map_err(|e| e.to_string())?;
        let snapshot = store.read_checkpoint().await.map_err(|e| e.to_string())?;
        let checkpoint = confirmed_checkpoint(id, &snapshot)?;
        if proposed.is_some_and(|proposed| proposed != &checkpoint) {
            return Ok(());
        }
        namespace.delete(key).await.map_err(|e| e.to_string())
    }
    .await;
    if let Err(error) = result {
        log::warn!("gremlin {id}: retained namespace {key:?}: {error}");
    }
}

pub(super) async fn purge(namespace: &gremlins_state::Namespace, id: &super::GremlinId) {
    match attempt_keys(namespace, id.as_str()).await {
        Ok(keys) => {
            for key in keys {
                remove_exact(namespace, &key, id, None).await;
            }
        }
        Err(error) => log::warn!("gremlin {id}: could not list purge namespace: {error}"),
    }
}

pub(super) async fn required_location(
    id: &str,
) -> Result<(Store, (gremlins_state::Namespace, String)), RunError> {
    let namespace = crate::executor::gremlin::namespace();
    required_in(&namespace, id)
        .await
        .map(|(store, key)| (store, (namespace, key)))
}

pub(super) async fn required_in(
    namespace: &gremlins_state::Namespace,
    id: &str,
) -> Result<(Store, String), RunError> {
    super::check_gremlin_id(id)?;
    select(namespace, id)
        .await?
        .map(|(key, store)| (store, key))
        .ok_or_else(|| RunError::NotFound(id.to_owned()))
}

pub(super) async fn confirmed_store(
    id: &super::GremlinId,
) -> Result<ConfirmedStore, crate::executor::RunError> {
    let namespace = crate::executor::gremlin::namespace();
    let (key, store) = select_for_purge(&namespace, id.as_str())
        .await?
        .ok_or_else(|| RunError::NotFound(id.to_string()))?;
    let location = (namespace, key);
    let checkpoint = confirmed_checkpoint(id, &store.read_checkpoint().await?)
        .map_err(crate::executor::RunError::Message)?;
    Ok((store, location, checkpoint))
}

pub(super) async fn required(id: &str) -> Result<Store, RunError> {
    required_location(id).await.map(|(store, _)| store)
}

pub(super) async fn optional(id: &str) -> Result<Option<Store>, StateError> {
    super::check_gremlin_id(id)?;
    select(&crate::executor::gremlin::namespace(), id)
        .await
        .map(|selected| selected.map(|(_, store)| store))
}

pub(super) struct CatalogueEntry {
    pub(super) id: String,
    pub(super) status: Result<CatalogueStatus, StateError>,
}

pub(super) struct CatalogueStatus {
    pub(super) snapshot: Map<String, Value>,
    pub(super) display_state_dir: String,
    pub(super) display_artifact_dir: String,
    pub(super) display_blob: String,
    pub(super) finished_marker_absent: bool,
    pub(super) bail_info: Option<Map<String, Value>>,
}

pub(super) async fn catalogue() -> Result<Vec<CatalogueEntry>, StateError> {
    let namespace = crate::executor::gremlin::namespace();
    let keys = namespace.list("").await?;
    let mut latest = HashMap::new();
    for (key, labels) in keys {
        let checkpoint = match namespace.open(&key).await {
            Ok(store) => {
                let snapshot = store
                    .read_checkpoint()
                    .await
                    .and_then(|snapshot| decode_object(snapshot.bytes()).map_err(StateError::from));
                Ok((snapshot, store))
            }
            Err(error) => Err(error),
        };
        let id = match &checkpoint {
            Ok((Ok(raw), _)) => raw.get("id"),
            _ => None,
        }
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .or_else(|| attempt_base(&key).map(str::to_owned))
        .unwrap_or_else(|| key.clone());
        if latest.get(&id).is_none_or(|(previous, _)| key > *previous) {
            latest.insert(id, (key, (checkpoint, labels)));
        }
    }
    let mut entries = Vec::new();
    for (id, (_, (checkpoint, labels))) in latest {
        let status = match (labels, checkpoint) {
            (Ok(labels), _) if labels.contains(&super::closed_label()) => continue,
            (Err(error), _) => Err(error),
            (Ok(labels), Ok((snapshot, store))) => {
                catalogue_status(snapshot, store.as_ref(), &labels).await
            }
            (Ok(_), Err(error)) => Err(error),
        };
        match status {
            Ok(None) => {}
            Ok(Some(status)) => entries.push(CatalogueEntry {
                id,
                status: Ok(status),
            }),
            Err(error) => entries.push(CatalogueEntry {
                id,
                status: Err(error),
            }),
        }
    }
    Ok(entries)
}

async fn catalogue_status(
    snapshot: Result<Map<String, Value>, StateError>,
    store: &dyn StateStore,
    labels: &[gremlins_state::Label],
) -> Result<Option<CatalogueStatus>, StateError> {
    let snapshot = snapshot?;
    if snapshot.is_empty() {
        return Ok(None);
    }
    let finished_marker_absent = !labels.contains(&super::finished_label());
    let bail_info = super::stage_errors::observe(&snapshot, store).await?;
    Ok(Some(CatalogueStatus {
        snapshot,
        display_state_dir: store.state_uri_display(),
        display_artifact_dir: store.artifact_uri_display(),
        display_blob: store.blob_uri_display(crate::executor::run_log::RUN_LOG),
        finished_marker_absent,
        bail_info,
    }))
}

#[cfg(test)]
pub(super) async fn fixture_attempt_key(id: &str) -> String {
    super::check_gremlin_id(id).expect("valid fixture ID");
    select(&crate::executor::gremlin::namespace(), id)
        .await
        .expect("enumerate persisted fixture attempts")
        .expect("select persisted fixture attempt")
        .0
}
