use crate::executor::state::{contracts::StateStore, orphan_stop_fixture as physical};
use serde_json::{json, Map, Value};
use std::sync::Arc;

pub(in crate::executor) struct OrphanStopScenario {
    id: String,
    disk: Arc<dyn StateStore>,
    initial: Map<String, Value>,
    stopped: Option<Vec<u8>>,
}

fn initial(id: &str) -> Map<String, Value> {
    json!({
        "id": id, "status": "running", "attempt": 3,
        "stage": "worker-progress", "cost": 99,
        "progress": {"completed": ["prepare"], "current": "work"}
    })
    .as_object()
    .unwrap()
    .clone()
}

impl OrphanStopScenario {
    pub(in crate::executor) fn ordinary_disk() -> Self {
        let (id, disk) = physical::ordinary_disk(initial);
        let initial = initial(&id);
        Self {
            id,
            disk,
            initial,
            stopped: None,
        }
    }

    pub(in crate::executor) fn id(&self) -> &str {
        &self.id
    }

    pub(in crate::executor) fn assert_first_stop(&mut self) {
        let stopped = self.disk.as_ref().read_checkpoint().unwrap();
        let mut expected = self.initial.clone();
        let stopped_object = stopped.decode_object().unwrap();
        let ended_at = stopped_object["ended_at"].as_str().unwrap();
        assert!(!ended_at.is_empty());
        expected.insert("status".into(), json!("stopped"));
        expected.insert("ended_at".into(), json!(ended_at));
        assert_eq!(stopped_object, expected);
        self.stopped = Some(stopped.bytes().to_vec());
    }

    pub(in crate::executor) fn assert_repeated_stop(&self) {
        assert_eq!(
            self.disk.as_ref().read_checkpoint().unwrap().bytes(),
            self.stopped.as_ref().unwrap()
        );
    }
}
