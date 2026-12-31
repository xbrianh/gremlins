//! Test-only observation of storage operations for one attempt.

use std::collections::{btree_map::Entry, BTreeMap};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};

pub(in crate::executor) type CloseWait = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(in crate::executor) trait StoreProbe: Send + Sync {
    fn publication_admitted(&self, name: &str);
    fn draining(&self);
    fn stream_closing(self: Arc<Self>, name: &str) -> CloseWait;
    fn stream_closed(&self, name: &str);
}

pub(in crate::executor) struct ProbeGuard {
    directory: PathBuf,
}

pub(in crate::executor) fn install(
    attempt: &super::RawAttempt,
    probe: Arc<dyn StoreProbe>,
) -> ProbeGuard {
    let directory = super::raw_fixture::existing_directory(attempt).to_path_buf();
    let inserted = {
        let mut table = probes().lock().unwrap();
        match table.entry(directory.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(probe);
                true
            }
            Entry::Occupied(_) => false,
        }
    };
    // A duplicate must not poison the registry.
    assert!(inserted, "attempt already has a store probe");
    ProbeGuard { directory }
}

impl Drop for ProbeGuard {
    fn drop(&mut self) {
        probes().lock().unwrap().remove(&self.directory);
    }
}

fn probes() -> &'static Mutex<BTreeMap<PathBuf, Arc<dyn StoreProbe>>> {
    static TABLE: OnceLock<Mutex<BTreeMap<PathBuf, Arc<dyn StoreProbe>>>> = OnceLock::new();
    TABLE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn probe(root: &Path) -> Option<Arc<dyn StoreProbe>> {
    probes().lock().unwrap().get(root).cloned()
}

pub(super) fn observe_publication(root: &Path, name: &str) {
    if let Some(probe) = probe(root) {
        probe.publication_admitted(name);
    }
}

pub(super) fn observe_drain(root: &Path) {
    if let Some(probe) = probe(root) {
        probe.draining();
    }
}

pub(super) struct CloseObservation {
    probe: Arc<dyn StoreProbe>,
    name: String,
}

pub(super) fn stream_close(root: &Path, name: &str) -> Option<CloseObservation> {
    Some(CloseObservation {
        probe: probe(root)?,
        name: name.to_owned(),
    })
}

impl CloseObservation {
    pub(super) async fn entering(&self) {
        self.probe.clone().stream_closing(&self.name).await;
    }

    pub(super) fn succeeded(&self) {
        self.probe.stream_closed(&self.name);
    }
}
