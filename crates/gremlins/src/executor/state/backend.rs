//! Composition boundary for backend construction and process-wide selection.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, RwLock};

use serde_json::{Map, Value};

use super::contracts::{StateError, StateStore};
use super::filesystem::FileSystemStateStore;

type Store = Box<dyn StateStore + Send + Sync>;
type BackendResolver = dyn Fn(&str) -> Option<Result<Store, StateError>> + Send + Sync;

fn resolvers() -> &'static RwLock<BTreeMap<String, Arc<BackendResolver>>> {
    static RESOLVERS: OnceLock<RwLock<BTreeMap<String, Arc<BackendResolver>>>> = OnceLock::new();
    RESOLVERS.get_or_init(Default::default)
}

/// Create a store using the default backend.
pub(super) fn create(
    gremlin_id: &str,
    initial: &Map<String, Value>,
    ephemeral: bool,
) -> Result<Store, StateError> {
    Ok(Box::new(FileSystemStateStore::create(
        gremlin_id, initial, ephemeral,
    )?))
}

fn open_registered(gremlin_id: &str) -> Option<Result<Store, StateError>> {
    let snapshot: Vec<_> = resolvers().read().unwrap().values().cloned().collect();
    snapshot
        .into_iter()
        .find_map(|resolver| resolver(gremlin_id))
}

/// Try registered backends in name order, then the default backend.
/// An owned identity's error is returned without falling back.
pub(in crate::executor) fn open(gremlin_id: &str) -> Result<Store, StateError> {
    if let Some(store) = open_registered(gremlin_id) {
        return store;
    }
    Ok(Box::new(FileSystemStateStore::open(gremlin_id)?))
}

/// Resolve existence using the backend's own identity selection, without reopening.
pub(in crate::executor) fn open_existing(gremlin_id: &str) -> Result<Option<Store>, StateError> {
    if let Some(store) = open_registered(gremlin_id) {
        return store.map(Some);
    }
    Ok(FileSystemStateStore::open_existing(gremlin_id)?.map(|store| Box::new(store) as Store))
}

/// Register an opener; return `None` for identities owned by another backend.
pub(super) fn register(
    name: &str,
    resolver: impl Fn(&str) -> Option<Result<Store, StateError>> + Send + Sync + 'static,
) {
    resolvers()
        .write()
        .unwrap()
        .insert(name.to_owned(), Arc::new(resolver));
}

pub(super) fn unregister(name: &str) {
    resolvers().write().unwrap().remove(name);
}
