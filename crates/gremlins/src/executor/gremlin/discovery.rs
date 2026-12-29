//! Logical request admission after scoped resolution, persisted identity selection,
//! and separate catalogue policy. Default enumeration starts only after validation.

use serde::de::{MapAccess, Visitor};
use serde::Deserializer;
use std::collections::HashMap;

use serde_json::{Map, Value};

use crate::executor::state::{
    self,
    contracts::{StateError, StateStore},
};

type Store = Box<dyn StateStore + Send + Sync>;

/// Best-effort chat observations within one captured configured disk scope.
pub struct ChatPrefetchReader {
    root: state::SummaryRoot,
}

impl ChatPrefetchReader {
    /// Capture the configured disk root, including its normal provisioning.
    pub fn capture() -> Self {
        Self {
            root: state::SummaryRoot::capture(),
        }
    }

    /// Read the latest exact recorded identity, then observe its facts afresh.
    pub fn summary(&self, id: &str) -> Option<ChatAttemptSummary> {
        super::check_gremlin_id(id).ok()?;
        let location = winner(id, self.root.observations(id))?;
        let value = decode_object(location.checkpoint_text().ok()?.as_bytes()).ok()?;
        if !identifies(&value, id) {
            return None;
        }
        let bail_detail = super::stage_errors::observe_detail(&value, |slot| {
            location.diagnostic_text(slot).map(String::into_bytes)
        });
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

fn winner<L>(id: &str, observations: impl IntoIterator<Item = (String, Vec<u8>, L)>) -> Option<L> {
    let mut best: Option<(String, L)> = None;
    for (key, raw, location) in observations {
        let Ok(checkpoint) = decode_object(&raw) else {
            continue;
        };
        if !identifies(&checkpoint, id) {
            continue;
        }
        if best.as_ref().is_none_or(|(previous, _)| key > *previous) {
            best = Some((key, location));
        }
    }
    best.map(|(_, location)| location)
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
    match state::resolve_store(id)? {
        #[cfg(test)]
        state::StoreResolution::Resolved(store) => Ok(store),
        state::StoreResolution::Default(request) => {
            super::check_gremlin_id(id)?;
            winner(id, request.candidates()?)
                .map(|location| location.into_store())
                .transpose()
        }
    }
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
    let mut latest = HashMap::new();
    for (key, base, raw, location) in state::catalogue_observations() {
        let raw = decode_object(&raw).unwrap_or_default();
        let id = raw
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .or(base)
            .unwrap_or_else(|| key.clone());
        if latest
            .get(&id)
            .is_none_or(|(previous, _, _)| key > *previous)
        {
            latest.insert(id, (key, raw, location));
        }
    }
    latest
        .into_iter()
        .filter_map(|(id, (_, snapshot, location))| {
            if location.exists(super::MarkerSlot::CLOSED) || snapshot.is_empty() {
                return None;
            }
            let finished_marker_absent =
                matches!(location.try_exists(super::MarkerSlot::FINISHED), Ok(false));
            let (display_state_dir, display_artifact_dir, display_blob) =
                location.display_locations();
            let bail_info =
                super::stage_errors::observe(&snapshot, |slot| location.diagnostic(slot));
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
    fixture_attempt(id).expect("select persisted fixture attempt")
}

/// The persisted attempt Gremlin would open for `id`, if any.
#[cfg(test)]
pub(super) fn fixture_attempt(id: &str) -> Option<String> {
    winner(
        id,
        state::fixture_family_observations(id).map(|(key, raw, _)| (key.clone(), raw, key)),
    )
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
