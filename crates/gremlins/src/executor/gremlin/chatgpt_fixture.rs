use crate::executor::state::contracts::ArtifactRead;
use std::path::Path;
use std::sync::{Arc, Weak};

use super::Gremlin;
use crate::executor::state::contracts::StateStore;

pub(crate) struct ChatGptOutputObserver {
    store: Weak<dyn StateStore + Send + Sync>,
    outputs: [&'static str; 3],
}

pub(crate) struct ChatGptCheckoutAssertion {
    store: Arc<dyn StateStore + Send + Sync>,
}

impl Gremlin {
    pub(crate) fn bind_chatgpt_output_observer(
        &self,
        report: &'static str,
        empty: &'static str,
        optional: &'static str,
    ) -> ChatGptOutputObserver {
        ChatGptOutputObserver {
            store: Arc::downgrade(&self.state),
            outputs: [report, empty, optional],
        }
    }
}

impl ChatGptOutputObserver {
    pub(crate) async fn assert_unpublished(&self) -> ChatGptCheckoutAssertion {
        let store = self.store.upgrade().expect("run still owns the state");
        for uri in self.outputs {
            assert!(
                !crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                    .contains(uri)
                    .await
                    .unwrap(),
                "premature commit of {uri}"
            );
        }
        ChatGptCheckoutAssertion { store }
    }
}

impl ChatGptCheckoutAssertion {
    pub(crate) async fn assert_output_outside_backing(&self, output: &Path) {
        self.store.assert_output_outside_backing(output).await;
    }
}
