//! Physical backend construction, observation and consuming handoff boundary.
//!
//! Acquisition is confined to the private `ownership` composition subtree;
//! public `executor::state` and `executor::gremlin` paths are unchanged. State
//! owns physical construction, resolver selection and handoff. Gremlin selects
//! logical runs and retains authority behind named operations such as `open_claimed`,
//! `put_claimed_artifact` and `remove_claimed`. The registry issues inactive claims;
//! this visibility boundary neither reserves nor claims a run. Physical candidates
//! carry no identity or winner policy. Ordinary resolution returns scoped ownership
//! or a single-use default family request without capturing roots. Gremlin checks
//! logical syntax before consuming that request; state independently checks physical
//! keys before enumeration. Read-only summary and catalogue observations remain
//! executor-scoped.

#[cfg(test)]
use std::collections::BTreeMap;
#[cfg(test)]
use std::sync::{Arc, OnceLock, RwLock};

use serde_json::{Map, Value};
use std::collections::HashMap;
use std::path::PathBuf;

use super::contracts::EditableCheckpoint;
use super::contracts::{StateError, StateStore};
use super::filesystem::FileSystemStateStore;

type Store = Box<dyn StateStore + Send + Sync>;
#[cfg(test)]
type BackendResolver =
    dyn Fn(&str) -> Option<Result<Option<RegisteredStore>, StateError>> + Send + Sync;

#[cfg(test)]
fn resolvers() -> &'static RwLock<BTreeMap<String, Arc<BackendResolver>>> {
    static RESOLVERS: OnceLock<RwLock<BTreeMap<String, Arc<BackendResolver>>>> = OnceLock::new();
    RESOLVERS.get_or_init(Default::default)
}

/// Create a store using the default backend.
pub(in crate::executor::ownership) fn create(
    gremlin_id: &str,
    initial: &Map<String, Value>,
    ephemeral: bool,
) -> Result<Store, StateError> {
    Ok(Box::new(FileSystemStateStore::create(
        gremlin_id, initial, ephemeral,
    )?))
}

#[cfg(test)]
fn open_registered(gremlin_id: &str) -> Option<Result<Option<RegisteredStore>, StateError>> {
    let snapshot: Vec<_> = resolvers().read().unwrap().values().cloned().collect();
    snapshot
        .into_iter()
        .find_map(|resolver| resolver(gremlin_id))
}

/// Resolve scoped ownership before exposing default physical observations.
pub(in crate::executor::ownership) enum StoreResolution<'a> {
    #[cfg(test)]
    Resolved(Option<Store>),
    Default(DefaultStoreFamily<'a>),
}

pub(in crate::executor::ownership) enum EditResolution<'a> {
    #[cfg(test)]
    Resolved(Option<Box<dyn EditableCheckpoint>>),
    Default(DefaultEditFamily<'a>),
}

pub(in crate::executor::ownership) fn resolve_store(
    id: &str,
) -> Result<StoreResolution<'_>, StateError> {
    #[cfg(test)]
    if let Some(owned) = open_registered(id) {
        return Ok(StoreResolution::Resolved(
            owned?.map(RegisteredStore::erase),
        ));
    }
    Ok(StoreResolution::Default(DefaultStoreFamily(id)))
}

pub(in crate::executor::ownership) fn resolve_edit(
    id: &str,
) -> Result<EditResolution<'_>, StateError> {
    #[cfg(test)]
    if let Some(owned) = open_registered(id) {
        return Ok(EditResolution::Resolved(
            owned?.and_then(RegisteredStore::editable),
        ));
    }
    Ok(EditResolution::Default(DefaultEditFamily(id)))
}

/// A single-use default request bound to the resolver's borrowed storage key.
pub(in crate::executor::ownership) struct DefaultStoreFamily<'a>(&'a str);

impl DefaultStoreFamily<'_> {
    pub(in crate::executor::ownership) fn candidates(
        self,
    ) -> Result<Box<dyn Iterator<Item = FamilyObservation>>, StateError> {
        family_observations(self.0)
    }
}

/// Editable requests cannot be upgraded to a store capability.
pub(in crate::executor::ownership) struct DefaultEditFamily<'a>(&'a str);

impl DefaultEditFamily<'_> {
    pub(in crate::executor::ownership) fn candidates(
        self,
    ) -> Result<Box<dyn Iterator<Item = EditObservation>>, StateError> {
        Ok(Box::new(family_observations(self.0)?.map(
            |(key, raw, location)| (key, raw, EditLocation(location.path)),
        )))
    }
}

/// Configured disk spelling captured once, without pinning its contents.
pub(in crate::executor) struct SummaryRoot(PathBuf);

impl SummaryRoot {
    pub(in crate::executor) fn capture() -> Self {
        Self(crate::config::state_root())
    }

    pub(in crate::executor) fn observations(
        &self,
        id: &str,
    ) -> impl Iterator<Item = (String, Map<String, Value>, SummaryLocation)> {
        super::durable::physical_family_at(&self.0, id).map(|(key, path)| {
            let raw = super::durable::read_state_json(Some(&path.join("state.json")));
            (key, raw, SummaryLocation(path))
        })
    }
}

/// Read-only access to two fixed observations on the original backing.
pub(in crate::executor) struct SummaryLocation(PathBuf);

impl SummaryLocation {
    pub(in crate::executor) fn checkpoint_text(&self) -> std::io::Result<String> {
        std::fs::read_to_string(self.0.join("state.json"))
    }

    pub(in crate::executor) fn diagnostic_text(
        &self,
        slot: &super::blob_names::DiagnosticSlot,
    ) -> std::io::Result<String> {
        std::fs::read_to_string(self.0.join(slot.blob_name()))
    }
}

pub(in crate::executor::ownership) struct FamilyLocation {
    path: PathBuf,
    family: String,
}

pub(in crate::executor::ownership) type FamilyObservation =
    (String, Map<String, Value>, FamilyLocation);

pub(super) fn family_observations(
    id: &str,
) -> Result<Box<dyn Iterator<Item = FamilyObservation>>, StateError> {
    super::validate_namespace_key(id)?;
    let family = id.to_owned();
    Ok(Box::new(super::durable::physical_family(id).map(
        move |(key, path)| {
            let raw = super::durable::read_state_json(Some(&path.join("state.json")));
            (
                key,
                raw,
                FamilyLocation {
                    path,
                    family: family.clone(),
                },
            )
        },
    )))
}

impl FamilyLocation {
    pub(in crate::executor::ownership) fn into_store(self) -> Result<Store, StateError> {
        Ok(Box::new(self.into_managed_store()))
    }

    pub(super) fn into_managed_store(self) -> FileSystemStateStore {
        FileSystemStateStore::selected(self.path, Some(self.family))
    }

    #[cfg(any(test, feature = "store-test-support"))]
    pub(super) fn into_path(self) -> PathBuf {
        self.path
    }
}

pub(in crate::executor::ownership) type EditObservation =
    (String, Map<String, Value>, EditLocation);

pub(in crate::executor::ownership) struct EditLocation(PathBuf);
impl EditLocation {
    pub(in crate::executor::ownership) fn into_edit(
        self,
    ) -> Result<Option<Box<dyn EditableCheckpoint>>, StateError> {
        Ok(FileSystemStateStore::checkpoint_edit(self.0))
    }
}

pub(in crate::executor) struct CatalogueLocation(PathBuf);
impl CatalogueLocation {
    pub(in crate::executor) fn exists(&self, slot: super::contracts::MarkerSlot) -> bool {
        self.0.join(slot.blob_name()).exists()
    }
    pub(in crate::executor) fn try_exists(
        &self,
        slot: super::contracts::MarkerSlot,
    ) -> std::io::Result<bool> {
        self.0.join(slot.blob_name()).try_exists()
    }
    pub(in crate::executor) fn display_locations(&self) -> (PathBuf, PathBuf, PathBuf) {
        (
            self.0.clone(),
            self.0.join("artifacts"),
            self.0.join(super::contracts::RUN_LOG_BLOB),
        )
    }
}

pub(in crate::executor) fn catalogue_observations() -> impl Iterator<
    Item = (
        String,
        Option<String>,
        Map<String, Value>,
        CatalogueLocation,
    ),
> {
    super::durable::physical_catalogue()
        .map(|(key, base, raw, path)| (key, base, raw, CatalogueLocation(path)))
}

/// A test selection remains installed until its owner is dropped.
#[cfg(test)]
pub(super) struct Registration {
    name: String,
}

#[cfg(test)]
impl Drop for Registration {
    fn drop(&mut self) {
        resolvers().write().unwrap().remove(&self.name);
    }
}

/// Register an opener; return `None` for identities owned by another fixture.
#[cfg(test)]
pub(super) fn register(
    name: &str,
    resolver: impl Fn(&str) -> Option<Result<Option<RegisteredStore>, StateError>>
        + Send
        + Sync
        + 'static,
) -> Registration {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let name = format!("{name}-{}", NEXT.fetch_add(1, Ordering::Relaxed));
    let mut registered = resolvers().write().unwrap();
    assert!(!registered.contains_key(&name));
    registered.insert(name.clone(), Arc::new(resolver));
    Registration { name }
}

#[cfg(test)]
pub(super) fn register_memory(id: &str, memory: &super::memory_store::MemoryStore) -> Registration {
    let open = memory.fresh_opener();
    let resolver_id = id.to_owned();
    register(id, move |candidate| {
        (candidate == resolver_id).then(|| Ok(open().map(RegisteredStore::Memory)))
    })
}

/// An observed backing, whose identity and version are revalidated at handoff.
pub(in crate::executor::ownership) struct OpeningCandidate(OpeningBacking);

enum OpeningBacking {
    Filesystem(super::filesystem::OpeningCandidate),
    #[cfg(test)]
    Memory(super::memory_store::OpeningCandidate),
}

impl OpeningCandidate {
    pub(in crate::executor::ownership) fn checkpoint(
        &self,
    ) -> &super::contracts::CheckpointSnapshot {
        match &self.0 {
            OpeningBacking::Filesystem(candidate) => candidate.checkpoint(),
            #[cfg(test)]
            OpeningBacking::Memory(candidate) => candidate.checkpoint(),
        }
    }

    pub(in crate::executor::ownership) fn prepare_handoff(
        self,
    ) -> Result<OpeningHandoff, StateError> {
        match self.0 {
            OpeningBacking::Filesystem(candidate) => {
                let (base, pending) = candidate.prepare_handoff()?;
                Ok(OpeningHandoff::Capture(base, RootCapture(pending)))
            }
            #[cfg(test)]
            OpeningBacking::Memory(candidate) => candidate.into_store().map(OpeningHandoff::Ready),
        }
    }
}

/// Physical handoff after Gremlin has confirmed the observed identity.
pub(in crate::executor::ownership) enum OpeningHandoff {
    #[cfg(test)]
    Ready(Store),
    Capture(HashMap<String, String>, RootCapture),
}

/// Single-use authority to capture roots on the original observed backing.
pub(in crate::executor::ownership) struct RootCapture(super::filesystem::PendingRootCapture);

impl RootCapture {
    pub(in crate::executor::ownership) fn finish(
        self,
        bindings: HashMap<String, String>,
    ) -> Result<Store, StateError> {
        self.0.finish(bindings)
    }
}

pub(in crate::executor::ownership) fn open_candidates(
    id: &str,
) -> Box<dyn Iterator<Item = Result<OpeningCandidate, StateError>>> {
    #[cfg(test)]
    if let Some(owned) = open_registered(id) {
        return Box::new(owned.transpose().into_iter().map(|store| store?.observe()));
    }
    Box::new(super::filesystem::open_candidates(id).map(|candidate| {
        candidate.map(|candidate| OpeningCandidate(OpeningBacking::Filesystem(candidate)))
    }))
}

#[cfg(test)]
pub(super) enum RegisteredStore {
    Filesystem(FileSystemStateStore),
    Memory(super::memory_store::MemoryStore),
}

#[cfg(test)]
impl RegisteredStore {
    fn erase(self) -> Store {
        match self {
            Self::Filesystem(store) => Box::new(store),
            Self::Memory(store) => Box::new(store),
        }
    }

    fn editable(self) -> Option<Box<dyn EditableCheckpoint>> {
        match self {
            Self::Filesystem(store) => store.into_checkpoint_edit(),
            Self::Memory(store) => Some(Box::new(store)),
        }
    }

    fn observe(self) -> Result<OpeningCandidate, StateError> {
        let backing = match self {
            Self::Filesystem(store) => OpeningBacking::Filesystem(store.opening_candidate()?),
            Self::Memory(store) => OpeningBacking::Memory(store.opening_candidate()?),
        };
        Ok(OpeningCandidate(backing))
    }
}
