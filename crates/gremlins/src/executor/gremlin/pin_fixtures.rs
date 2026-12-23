use super::Gremlin;
use crate::executor::state::contracts::ArtifactRead;
use crate::executor::state::AttemptPin;

impl Gremlin {
    pub(in crate::executor) fn assert_attempt_pin(&self, pin: &AttemptPin) {
        pin.assert_worker_backing(self.state.as_ref());
    }

    pub(in crate::executor) fn bind_aborted_branch_publication(
        &self,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let store = self.state.clone();
        async move {
            super::publish_outputs(
                store.as_ref(),
                super::PublicationBatch::Branch(vec![(
                    "artifact://branch/out".into(),
                    "artifact://out".into(),
                    "https://output".into(),
                )]),
                &[],
                None,
            )
            .await
            .unwrap();
        }
    }

    pub(in crate::executor) fn bind_aborted_branch_assertion(
        &self,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let store = self.state.clone();
        async move {
            assert_eq!(
                super::history::materialize(store.as_ref())["cursor"]["done"],
                false
            );
            assert!(
                crate::executor::gremlin::ArtifactReader::new(store.as_ref())
                    .data_uri("artifact://branch/out")
                    .await
                    .is_err()
            );
        }
    }
}
