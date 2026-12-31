use crate::executor::supervisor::{handle_stop, run_registry::RunRegistry};
use serde_json::json;
use std::sync::Arc;

#[test]
fn control_stop_updates_only_the_selected_orphan_checkpoint() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "orphan-stop";
            let initial = json!({
                "id": id, "status": "running", "attempt": 3,
                "stage": "worker-progress", "cost": 99,
                "progress": {"completed": ["prepare"], "current": "work"}
            });
            let store =
                crate::executor::gremlin::persistent_fixture(id, initial.as_object().unwrap())
                    .await;
            let (shutdown, _) = tokio::sync::watch::channel(false);
            let registry = Arc::new(RunRegistry::new(shutdown));
            let request = json!({"id": id});
            assert_eq!(
                handle_stop(&request, &registry).await,
                json!({"type": "ok", "id": id, "status": "stopped",
                    "message": "orphaned gremlin marked stopped"})
            );
            let stopped = store.read_checkpoint().await.unwrap();
            let stopped_object = stopped.decode_object().unwrap();
            let ended_at = stopped_object["ended_at"].as_str().unwrap();
            assert!(!ended_at.is_empty());
            let mut expected = initial.as_object().unwrap().clone();
            expected.insert("status".into(), json!("stopped"));
            expected.insert("ended_at".into(), json!(ended_at));
            assert_eq!(stopped_object, expected);
            assert_eq!(
                handle_stop(&request, &registry).await,
                json!({"type": "ok", "id": id, "status": "stopped",
                    "message": "already terminal"})
            );
            assert_eq!(
                store.read_checkpoint().await.unwrap().bytes(),
                stopped.bytes()
            );
        });
    });
}
