//! Composition boundary for backend construction and test-only selection.

#[cfg(test)]
use std::collections::BTreeMap;
#[cfg(test)]
use std::sync::{Arc, OnceLock, RwLock};

use serde_json::{Map, Value};

use super::contracts::{StateError, StateStore};
use super::filesystem::FileSystemStateStore;

type Store = Box<dyn StateStore + Send + Sync>;
#[cfg(test)]
type BackendResolver = dyn Fn(&str) -> Option<Result<Store, StateError>> + Send + Sync;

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
fn open_registered(gremlin_id: &str) -> Option<Result<Store, StateError>> {
    let snapshot: Vec<_> = resolvers().read().unwrap().values().cloned().collect();
    snapshot
        .into_iter()
        .find_map(|resolver| resolver(gremlin_id))
}

/// Open the default backend (or a test-selected backing).
pub(in crate::executor) fn open(gremlin_id: &str) -> Result<Store, StateError> {
    #[cfg(test)]
    if let Some(store) = open_registered(gremlin_id) {
        return store;
    }
    Ok(Box::new(FileSystemStateStore::open(gremlin_id)?))
}

/// Resolve existence using the backend's own identity selection, without reopening.
pub(in crate::executor) fn open_existing(gremlin_id: &str) -> Result<Option<Store>, StateError> {
    #[cfg(test)]
    if let Some(store) = open_registered(gremlin_id) {
        return store.map(Some);
    }
    Ok(FileSystemStateStore::open_existing(gremlin_id)?.map(|store| Box::new(store) as Store))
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
    resolver: impl Fn(&str) -> Option<Result<Store, StateError>> + Send + Sync + 'static,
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
        (candidate == resolver_id).then(|| Ok(Box::new(open()) as Store))
    })
}
