//! Shared backend fixtures for storage contract tests.
use crate::{contracts::StateStore, Namespace};

const SEED_KEY: &str = "seed";

#[derive(Clone, Copy)]
pub(crate) enum Backend {
    Filesystem,
    Memory,
}

pub(crate) struct Fixture {
    namespace: Namespace,
    _directory: Option<tempfile::TempDir>,
}

impl Backend {
    pub(crate) fn fixture(self) -> Fixture {
        match self {
            Self::Filesystem => {
                let directory = tempfile::tempdir().unwrap();
                Fixture {
                    namespace: Namespace::new(directory.path().to_owned()),
                    _directory: Some(directory),
                }
            }
            Self::Memory => Fixture {
                namespace: Namespace::in_memory(),
                _directory: None,
            },
        }
    }
}

impl Fixture {
    pub(crate) async fn seeded(&self) -> Box<dyn StateStore> {
        self.namespace
            .create(SEED_KEY, &serde_json::Map::new(), &serde_json::Map::new())
            .await
            .unwrap()
    }

    pub(crate) async fn seeded_pair(&self) -> (Box<dyn StateStore>, Box<dyn StateStore>) {
        let store = self.seeded().await;
        let sibling = self.namespace.open(SEED_KEY).await.unwrap();
        (store, sibling)
    }

    pub(crate) async fn empty(&self) -> Box<dyn StateStore> {
        // Staging creates a checkpointless backing through the public contract.
        self.seeded()
            .await
            .stage_binding_namespace("empty")
            .await
            .unwrap()
    }
}

/// Run each scenario as independently named backend tests.
macro_rules! test_backends {
    ($($scenario:ident),+ $(,)?) => {
        $(mod $scenario {
            #[tokio::test]
            async fn filesystem() {
                super::$scenario($crate::test_backends::Backend::Filesystem).await;
            }

            #[tokio::test]
            async fn memory() {
                super::$scenario($crate::test_backends::Backend::Memory).await;
            }
        })+
    };
}

pub(crate) use test_backends;
