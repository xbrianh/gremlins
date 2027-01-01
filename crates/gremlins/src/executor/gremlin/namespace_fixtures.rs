//! Namespace-backed persisted fixture acquisition.
use super::namespace;
use gremlins_state::contracts::StateStore;
use serde_json::{Map, Value};

#[cfg(test)]
pub(in crate::executor) async fn open_attempt(key: &str) -> Box<dyn StateStore + Send + Sync> {
    namespace().open(key).await.expect("open persisted attempt")
}

pub(in crate::executor) async fn persistent_fixture(
    id: &str,
    initial: &Map<String, Value>,
) -> Box<dyn StateStore + Send + Sync> {
    namespace()
        .create(
            &super::discovery::first_key(id),
            initial,
            &crate::executor::gremlin::checkpoint_summary(initial),
            &[],
        )
        .await
        .unwrap()
}

#[cfg(feature = "store-test-support")]
pub(crate) async fn persist_compact_usage_listing(initial: &Map<String, Value>) {
    persistent_fixture("gr-ls-usage", initial).await;
}
