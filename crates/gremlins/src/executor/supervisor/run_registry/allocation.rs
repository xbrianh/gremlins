use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub(super) struct Allocations(Mutex<State>);

#[derive(Default)]
struct State {
    reserved: HashMap<String, Kind>,
    scans: HashMap<usize, HashSet<String>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Pipeline,
    Chat,
}

/// Shared lifetime only: dropping the last owner synchronously releases its ID.
pub(super) struct Hold {
    allocations: Arc<Allocations>,
    id: String,
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.allocations
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reserved
            .remove(&self.id);
    }
}

pub(super) struct Scan {
    allocations: Arc<Allocations>,
    identity: Arc<()>,
}

impl Scan {
    fn key(&self) -> usize {
        Arc::as_ptr(&self.identity) as usize
    }

    pub(super) fn select(&self, id: &str) -> Option<Arc<Hold>> {
        let mut state = self.allocations.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.scans[&self.key()].contains(id) || state.reserved.contains_key(id) {
            return None;
        }
        state.reserved.insert(id.to_owned(), Kind::Chat);
        Some(Arc::new(Hold {
            allocations: self.allocations.clone(),
            id: id.to_owned(),
        }))
    }
}

impl Drop for Scan {
    fn drop(&mut self) {
        self.allocations
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .scans
            .remove(&self.key());
    }
}

impl Allocations {
    pub(super) fn scan(self: &Arc<Self>) -> Scan {
        let scan = Scan {
            allocations: self.clone(),
            identity: Arc::new(()),
        };
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let observed = state
            .reserved
            .iter()
            .filter(|(_, kind)| **kind == Kind::Pipeline)
            .map(|(id, _)| id.clone())
            .collect();
        state.scans.insert(scan.key(), observed);
        scan
    }

    pub(super) fn contains(&self, id: &str) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reserved
            .contains_key(id)
    }

    pub(super) fn pipeline(self: &Arc<Self>, id: &str) -> Option<Arc<Hold>> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.reserved.contains_key(id) {
            return None;
        }
        state.reserved.insert(id.to_owned(), Kind::Pipeline);
        for observed in state.scans.values_mut() {
            observed.insert(id.to_owned());
        }
        Some(Arc::new(Hold {
            allocations: self.clone(),
            id: id.to_owned(),
        }))
    }
}
