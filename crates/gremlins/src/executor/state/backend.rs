//! Composition boundary for backend construction and test-only selection.

#[cfg(test)]
use std::collections::BTreeMap;
#[cfg(test)]
use std::sync::{Arc, OnceLock, RwLock};

use serde_json::{Map, Value};
use std::collections::HashMap;

use super::contracts::{EditableCheckpoint, StateError, StateStore};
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
pub(in crate::executor) fn create(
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

/// Open the default backend (or a test-selected backing).
pub(in crate::executor) fn open(gremlin_id: &str) -> Result<Store, StateError> {
    #[cfg(test)]
    if let Some(store) = open_registered(gremlin_id) {
        return store?
            .map(RegisteredStore::erase)
            .ok_or_else(|| StateError::Other(format!("no state directory for {gremlin_id:?}")));
    }
    Ok(Box::new(FileSystemStateStore::open(gremlin_id)?))
}

/// Resolve existence using the backend's own identity selection, without reopening.
pub(in crate::executor) fn open_existing(gremlin_id: &str) -> Result<Option<Store>, StateError> {
    #[cfg(test)]
    if let Some(owned) = open_registered(gremlin_id) {
        return Ok(owned?.map(RegisteredStore::erase));
    }
    Ok(FileSystemStateStore::open_existing(gremlin_id)?.map(|store| Box::new(store) as Store))
}

/// Select once, retaining only raw observation and protected existing-object editing.
pub(in crate::executor) fn open_checkpoint_edit(
    gremlin_id: &str,
) -> Result<Option<Box<dyn EditableCheckpoint>>, StateError> {
    #[cfg(test)]
    if let Some(owned) = open_registered(gremlin_id) {
        return Ok(owned?.and_then(RegisteredStore::editable));
    }
    FileSystemStateStore::open_checkpoint_edit(gremlin_id)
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
pub(in crate::executor) struct OpeningCandidate(OpeningBacking);

enum OpeningBacking {
    Filesystem(super::filesystem::OpeningCandidate),
    #[cfg(test)]
    Memory(super::memory_store::OpeningCandidate),
}

impl OpeningCandidate {
    pub(in crate::executor) fn checkpoint(&self) -> &super::contracts::CheckpointSnapshot {
        match &self.0 {
            OpeningBacking::Filesystem(candidate) => candidate.checkpoint(),
            #[cfg(test)]
            OpeningBacking::Memory(candidate) => candidate.checkpoint(),
        }
    }

    pub(in crate::executor) fn prepare_handoff(self) -> Result<OpeningHandoff, StateError> {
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

/// Physical handoff after the executor has confirmed the observed identity.
pub(in crate::executor) enum OpeningHandoff {
    #[cfg(test)]
    Ready(Store),
    Capture(HashMap<String, String>, RootCapture),
}

/// Single-use authority to capture roots on the original observed backing.
pub(in crate::executor) struct RootCapture(super::filesystem::PendingRootCapture);

impl RootCapture {
    pub(in crate::executor) fn finish(
        self,
        bindings: HashMap<String, String>,
    ) -> Result<Store, StateError> {
        self.0.finish(bindings)
    }
}

pub(in crate::executor) fn open_candidates(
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
