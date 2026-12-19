//! One reconnect window, shared by stage effects and exact invocation identities.

use super::RowKey;
use std::collections::HashSet;

#[derive(Debug, Default)]
pub(super) struct RefreshWindow {
    generation: u64,
    pending: bool,
    protected: Option<HashSet<RowKey>>,
}

impl RefreshWindow {
    pub fn supersede(&mut self) {
        self.generation += 1;
        self.pending = true;
        self.protected = Some(HashSet::new());
    }

    pub fn take(&mut self, ready: bool) -> Option<u64> {
        if !ready || !self.pending {
            return None;
        }
        self.pending = false;
        Some(self.generation)
    }

    pub fn finish(&mut self, generation: u64) -> Option<HashSet<RowKey>> {
        if self.generation != generation || self.pending {
            return None;
        }
        self.protected.take()
    }

    pub fn protect(&mut self, key: RowKey) {
        if let Some(protected) = &mut self.protected {
            protected.insert(key);
        }
    }
}
