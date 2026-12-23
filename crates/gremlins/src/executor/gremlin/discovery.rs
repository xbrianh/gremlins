//! Logical request admission after scoped resolution, persisted identity selection,
//! and separate catalogue policy. Default enumeration starts only after validation.

use std::collections::HashMap;
use std::path::PathBuf;

use serde_json::{Map, Value};

use crate::executor::state::{
    self,
    contracts::{EditableCheckpoint, StateError, StateStore},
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
        let token = regex::Regex::new(r"\A[a-zA-Z][a-zA-Z0-9_]*[_-][a-fA-F0-9]{4}\z").ok()?;
        if !token.is_match(id) {
            return None;
        }
        let location = winner(id, self.root.observations(id))?;
        let value: Value = serde_json::from_str(&location.checkpoint_text().ok()?).ok()?;
        let bail_detail = value
            .get("attempt")
            .and_then(Value::as_str)
            .filter(|suffix| !suffix.is_empty())
            .and_then(|suffix| {
                let slot = state::DiagnosticSlot::new(suffix);
                let text = location.diagnostic_text(&slot).ok()?;
                let diagnostic: Value = serde_json::from_str(&text).ok()?;
                diagnostic.get("detail")?.as_str().map(str::to_owned)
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

fn winner<L>(
    id: &str,
    observations: impl IntoIterator<Item = (String, Map<String, Value>, L)>,
) -> Option<L> {
    let mut best: Option<(String, L)> = None;
    for (key, raw, location) in observations {
        if protected_source_id(&raw) != Some(id) {
            continue;
        }
        if best.as_ref().is_none_or(|(previous, _)| key > *previous) {
            best = Some((key, location));
        }
    }
    best.map(|(_, location)| location)
}

pub(in crate::executor) fn protected_source_id(raw: &Map<String, Value>) -> Option<&str> {
    raw.get("id").and_then(Value::as_str)
}

pub(in crate::executor) fn protected_winner(
    id: &str,
    observations: impl IntoIterator<Item = (String, Map<String, Value>, bool)>,
) -> Result<bool, StateError> {
    winner(id, observations)
        .ok_or_else(|| StateError::Other(format!("no state directory for {id:?}")))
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

pub(super) fn editable(id: &str) -> Result<Option<Box<dyn EditableCheckpoint>>, StateError> {
    match state::resolve_edit(id)? {
        #[cfg(test)]
        state::EditResolution::Resolved(edit) => Ok(edit),
        state::EditResolution::Default(request) => {
            super::check_gremlin_id(id)?;
            match winner(id, request.candidates()?) {
                Some(location) => location.into_edit(),
                None => Ok(None),
            }
        }
    }
}

pub(super) struct CatalogueEntry {
    pub(super) id: String,
    pub(super) snapshot: Map<String, Value>,
    pub(super) display_state_dir: PathBuf,
    pub(super) display_artifact_dir: PathBuf,
    pub(super) display_blob: PathBuf,
    pub(super) finished_marker_absent: bool,
}

pub(super) fn catalogue() -> Vec<CatalogueEntry> {
    let mut latest = HashMap::new();
    for (key, base, raw, location) in state::catalogue_observations() {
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
            if location.exists(super::CLOSED_SLOT) || snapshot.is_empty() {
                return None;
            }
            let finished_marker_absent =
                matches!(location.try_exists(super::FINISHED_SLOT), Ok(false));
            let (display_state_dir, display_artifact_dir, display_blob) =
                location.display_locations();
            Some(CatalogueEntry {
                id,
                snapshot,
                display_state_dir,
                display_artifact_dir,
                display_blob,
                finished_marker_absent,
            })
        })
        .collect()
}

#[cfg(any(test, feature = "store-test-support"))]
pub(in crate::executor::ownership) fn fixture_attempt_location(id: &str) -> state::FamilyLocation {
    winner(id, state::fixture_family_observations(id)).expect("select persisted fixture attempt")
}

#[cfg(test)]
impl super::Gremlin {
    pub(in crate::executor) fn corrupt_base_registry(id: &str) {
        fixture_attempt_location(id).corrupt_registry();
    }
}

#[cfg(feature = "store-test-support")]
impl super::Gremlin {
    pub(crate) fn assert_info_active_entries_saved(expected: &Value) {
        let record = fixture_attempt_location("gr-info-active").read_info_checkpoint();
        assert_eq!(record.get(super::ACTIVE_INVOCATIONS), Some(expected));
    }
}

#[cfg(test)]
pub(in crate::executor::ownership) fn required_for_fixture(id: &str) -> Result<Store, StateError> {
    required(id)
}

#[cfg(test)]
pub(in crate::executor::ownership) fn optional_for_fixture(
    id: &str,
) -> Result<Option<Store>, StateError> {
    optional(id)
}

#[cfg(test)]
pub(in crate::executor::ownership) fn catalogue_evidence() -> Vec<(String, Map<String, Value>)> {
    catalogue()
        .into_iter()
        .map(|entry| (entry.id, entry.snapshot))
        .collect()
}
