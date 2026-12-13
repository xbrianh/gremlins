use super::RowKey;
use gremlins::executor::gremlin::RunUsage;
use std::collections::HashMap;

#[derive(Debug, Default)]
pub(crate) struct UsageRefresh {
    pub(crate) totals: HashMap<RowKey, RunUsage>,
    revision: u64,
    dirty: bool,
    inflight: bool,
}

impl UsageRefresh {
    pub(super) fn request(&mut self) {
        self.dirty = true;
    }

    pub(super) fn take(&mut self, loaded: bool) -> bool {
        if !loaded || !self.dirty || self.inflight {
            return false;
        }
        self.dirty = false;
        self.inflight = true;
        true
    }

    pub(super) fn finish(&mut self) {
        self.inflight = false;
    }

    /// Install a snapshot unless a newer ledger revision has already been applied.
    pub(super) fn apply(
        &mut self,
        revision: u64,
        totals: impl IntoIterator<Item = (RowKey, RunUsage)>,
    ) -> bool {
        if revision < self.revision {
            return false;
        }
        self.revision = revision;
        self.totals = totals.into_iter().collect();
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_coalesce_and_preserve_inflight_invalidations() {
        let mut usage = UsageRefresh::default();
        usage.request();
        assert!(!usage.take(false));
        assert!(usage.take(true));
        assert!(!usage.take(true));
        usage.request();
        usage.request();
        assert!(!usage.take(true));
        usage.finish();
        assert!(usage.take(true));
        usage.finish();
        assert!(!usage.take(true));
    }

    #[test]
    fn rejects_old_revisions_but_accepts_same_revision_new_scopes() {
        let mut refresh = UsageRefresh::default();
        let usage = RunUsage {
            prompt_tokens: Some(0),
            ..RunUsage::default()
        };
        assert!(refresh.apply(2, vec![(RowKey::Root, usage)]));
        assert!(!refresh.apply(1, Vec::new()));
        assert_eq!(refresh.totals[&RowKey::Root].prompt_tokens, Some(0));
        assert!(refresh.apply(
            2,
            vec![(RowKey::Root, usage), (RowKey::Stage("new".into()), usage)]
        ));
        assert_eq!(refresh.totals.len(), 2);
    }
}
