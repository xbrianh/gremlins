use crate::executor::gremlin::OrphanStopScenario;
use crate::executor::supervisor::{handle_stop, run_registry::RunRegistry};
use serde_json::json;
use std::sync::Arc;

#[test]
fn control_stop_updates_only_the_selected_orphan_checkpoint() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            for prepare in [
                OrphanStopScenario::registered_memory,
                OrphanStopScenario::ordinary_disk,
            ] {
                let mut scenario = prepare();
                let (shutdown, _) = tokio::sync::watch::channel(false);
                let registry = Arc::new(RunRegistry::new(shutdown));
                let request = json!({"id": scenario.id()});
                assert_eq!(
                    handle_stop(&request, &registry).await,
                    json!({"type": "ok", "id": scenario.id(), "status": "stopped",
                        "message": "orphaned gremlin marked stopped"})
                );
                scenario.assert_first_stop();
                assert_eq!(
                    handle_stop(&request, &registry).await,
                    json!({"type": "ok", "id": scenario.id(), "status": "stopped",
                        "message": "already terminal"})
                );
                scenario.assert_repeated_stop();
            }
        });
    });
}
