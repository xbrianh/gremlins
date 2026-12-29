//! Physical backend construction, observation and consuming handoff boundary.
//!
//! Acquisition is confined to the private `ownership` composition subtree;
//! public `executor::state` and `executor::gremlin` paths are unchanged. State
//! owns physical construction, resolver selection and handoff. Gremlin selects
//! logical runs and retains authority behind its own operations; run-ID exclusion
//! belongs to the run registry, never to this boundary. Physical candidates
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
use std::path::PathBuf;

use super::contracts::{StateError, StateStore};
use super::filesystem::FileSystemStateStore;

type Store = Box<dyn StateStore + Send + Sync>;
#[cfg(test)]
type BackendResolver =
    dyn Fn(&str) -> Option<Result<Option<FileSystemStateStore>, StateError>> + Send + Sync;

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
pub(super) fn open_registered(
    gremlin_id: &str,
) -> Option<Result<Option<FileSystemStateStore>, StateError>> {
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

pub(in crate::executor::ownership) fn resolve_store(
    id: &str,
) -> Result<StoreResolution<'_>, StateError> {
    #[cfg(test)]
    if let Some(owned) = open_registered(id) {
        return Ok(StoreResolution::Resolved(
            owned?.map(|store| Box::new(store) as Store),
        ));
    }
    Ok(StoreResolution::Default(DefaultStoreFamily(id)))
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

/// Configured disk spelling captured once.
pub(in crate::executor) struct SummaryRoot(PathBuf);

impl SummaryRoot {
    pub(in crate::executor) fn capture() -> Self {
        Self(crate::config::state_root())
    }

    pub(in crate::executor) fn observations(
        &self,
        id: &str,
    ) -> impl Iterator<Item = (String, Vec<u8>, SummaryLocation)> {
        super::durable::physical_family_at(&self.0, id).map(|(key, path)| {
            let raw = super::durable::read_state_bytes(&path.join("state.json"));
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

pub(in crate::executor::ownership) type FamilyObservation = (String, Vec<u8>, FamilyLocation);

pub(super) fn family_observations(
    id: &str,
) -> Result<Box<dyn Iterator<Item = FamilyObservation>>, StateError> {
    super::validate_namespace_key(id)?;
    let family = id.to_owned();
    Ok(Box::new(super::durable::physical_family(id).map(
        move |(key, path)| {
            let raw = super::durable::read_state_bytes(&path.join("state.json"));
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

    #[cfg(test)]
    pub(super) fn into_path(self) -> PathBuf {
        self.path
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
    pub(in crate::executor) fn diagnostic(
        &self,
        slot: &super::blob_names::DiagnosticSlot,
    ) -> Result<Vec<u8>, StateError> {
        super::blob_names::validate_blob_name(slot.blob_name())?;
        Ok(std::fs::read(self.0.join(slot.blob_name()))?)
    }
    pub(in crate::executor) fn display_locations(&self) -> (String, String, String) {
        (
            self.0.to_string_lossy().into_owned(),
            self.0.join("artifacts").to_string_lossy().into_owned(),
            self.0
                .join(super::contracts::RUN_LOG_BLOB)
                .to_string_lossy()
                .into_owned(),
        )
    }
}

pub(in crate::executor) fn catalogue_observations(
) -> impl Iterator<Item = (String, Option<String>, Vec<u8>, CatalogueLocation)> {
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
    resolver: impl Fn(&str) -> Option<Result<Option<FileSystemStateStore>, StateError>>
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

/// Register a clone of `store` for `id` while its checkpoint exists.
#[cfg(test)]
pub(super) fn register_store(id: &str, store: &FileSystemStateStore) -> Registration {
    let store = store.clone();
    let resolver_id = id.to_owned();
    register(id, move |candidate| {
        (candidate == resolver_id).then(|| Ok(store.state_file().is_file().then(|| store.clone())))
    })
}
