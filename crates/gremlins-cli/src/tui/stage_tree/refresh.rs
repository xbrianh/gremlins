//! One reconnect window, shared by stage effects and exact invocation identities.

use super::RowKey;
use std::collections::HashSet;

#[derive(Debug, Default)]
pub(super) struct RefreshWindow {
    generation: u64,
    pending: bool,
    protected: HashSet<RowKey>,
}

impl RefreshWindow {
    pub fn supersede(&mut self) {
        self.generation += 1;
        self.pending = true;
        self.protected.clear();
    }

    pub fn take(&mut self, ready: bool) -> Option<u64> {
        if !ready || !self.pending {
            return None;
        }
        self.pending = false;
        Some(self.generation)
    }

    pub fn accepts(&self, generation: u64) -> bool {
        self.generation == generation
    }

    pub fn protect(&mut self, key: RowKey) {
        self.protected.insert(key);
    }

    pub fn protection(&self) -> &HashSet<RowKey> {
        &self.protected
    }
}
