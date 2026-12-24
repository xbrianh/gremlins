use super::{
    definition_bytes_from_store, discovery, history, publication, read_planning_state, Gremlin,
    FINISHED_SLOT,
};
use crate::executor::state::{
    self,
    contracts::{self, CheckpointRecovery, CheckpointWrite, StateStore},
};
use serde_json::{Map, Value};
use std::sync::{Arc, Barrier};

fn read_definition(store: &dyn StateStore) -> Vec<u8> {
    definition_bytes_from_store(store).unwrap()
}

#[test]
fn publication_contract() {
    {
        let id = format!(
            "publication-contract-{}",
            crate::core::entropy::secure_token_hex(8).unwrap()
        );
        let (_, _registration) = state::registered_temporary_store(&id);
        let state: Arc<dyn StateStore + Send + Sync> = Arc::from(discovery::required(&id).unwrap());
        assert!(FINISHED_SLOT
            .publish_if_absent(state.as_ref(), b"original")
            .unwrap());
        let snapshot = state.read_checkpoint().unwrap();
        let predecessor = publication::predecessor(&snapshot.decode_object().unwrap()).unwrap();
        let checkpoint = b" \n{ }\n";
        let replacement = contracts::DurableCheckpointReplacement::new(
            snapshot.version().clone(),
            predecessor,
            checkpoint.to_vec(),
            None,
            None,
        );
        assert_eq!(
            state.replace_checkpoint_durably(&replacement).unwrap(),
            contracts::DurableWrite::Written(contracts::CheckpointWrite::Applied),
        );
        assert_eq!(state.read_checkpoint().unwrap().bytes(), checkpoint);
        assert_eq!(
            state::read_checkpoint_bytes(state.as_ref()).unwrap(),
            checkpoint
        );
        publication::initialize(state.as_ref(), b"initial snapshot").unwrap();
        assert!(
            FINISHED_SLOT
                .try_exists(state.as_ref())
                .expect("look up finished marker"),
            "initialization must retain marker"
        );
        let before_refresh = history::materialize(state.as_ref());
        publication::refresh(state.as_ref(), &before_refresh, b"refreshed snapshot").unwrap();
        assert!(
            FINISHED_SLOT
                .try_exists(state.as_ref())
                .expect("look up finished marker"),
            "refresh must retain marker"
        );
        assert_eq!(read_definition(state.as_ref()), b"refreshed snapshot");
        let initial = history::materialize(state.as_ref());
        for fault in ["snapshot", "metadata"] {
            let fault_guard = state::scoped_resume_write_failure(Some(fault));
            let result = publication::resume(
                state.as_ref(),
                &initial,
                &Map::new(),
                Some(b"failed snapshot"),
                &Map::new(),
            );
            drop(fault_guard);
            assert!(result.is_err(), "{fault}");
            let restarted = discovery::required(&id).unwrap();
            assert_eq!(history::materialize(restarted.as_ref()), initial);
            assert_eq!(read_definition(restarted.as_ref()), b"refreshed snapshot");
            assert!(FINISHED_SLOT
                .try_exists(restarted.as_ref())
                .expect("look up finished marker"));
        }
        let barrier = Arc::new(Barrier::new(3));
        let writers: Vec<_> = (0..2)
            .map(|index| {
                let store = Arc::clone(&state);
                let expected = initial.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    publication::resume(
                        store.as_ref(),
                        &expected,
                        &Map::new(),
                        Some(format!("winner {index}").as_bytes()),
                        &Map::new(),
                    )
                    .is_ok()
                })
            })
            .collect();
        barrier.wait();
        assert_eq!(
            writers
                .into_iter()
                .map(|thread| usize::from(thread.join().unwrap()))
                .sum::<usize>(),
            1
        );
        assert!(
            !FINISHED_SLOT
                .try_exists(state.as_ref())
                .expect("look up finished marker"),
            "successful resume retained marker"
        );
        let committed = history::materialize(state.as_ref());
        let revision = committed["definition_revision"].as_str().unwrap();
        let bytes = state::read_definition_archive(state.as_ref(), revision).unwrap();
        state.delete_blob("definition.json").unwrap();
        assert!(state
            .publish_blob_if_absent("definition.json", b"stale alias")
            .unwrap());
        drop(state);
        let restarted = discovery::required(&id).unwrap();
        assert_eq!(history::materialize(restarted.as_ref()), committed);
        assert_eq!(read_definition(restarted.as_ref()), bytes);
        assert_eq!(
            Gremlin::recover_checkpoint(restarted.as_ref()).unwrap(),
            CheckpointRecovery::Clean
        );
        assert_eq!(history::materialize(restarted.as_ref()), committed);

        let snapshot = restarted.read_checkpoint().unwrap();
        let mut seeded = snapshot.decode_object().unwrap();
        seeded.insert(
            "definition_revision".into(),
            Value::String("missing-predecessor".into()),
        );
        assert_eq!(
            restarted
                .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&seeded).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
        let baseline = restarted.read_checkpoint().unwrap();
        let expected = read_planning_state(restarted.as_ref()).unwrap();
        let fields =
            Map::from_iter([("definition_revision".into(), Value::String(revision.into()))]);
        assert!(publication::resume(
            restarted.as_ref(),
            &expected,
            &fields,
            Some(b"replacement hiding the missing predecessor"),
            &Map::new(),
        )
        .is_err());
        assert_eq!(
            restarted.read_checkpoint().unwrap().bytes(),
            baseline.bytes()
        );
        assert_eq!(
            state::snapshot_store_alias(restarted.as_ref()).unwrap(),
            b"stale alias"
        );
        assert_eq!(
            state::read_definition_archive(restarted.as_ref(), revision).unwrap(),
            bytes,
        );
    }
}

#[test]
fn snapshot_metadata_contract() {
    let legacy = b" \n{\"default_model\":\"openai/parent\"} \n";
    let selection = serde_json::json!({
        "requested": "profile/snapshot", "model": "openai/resolved"
    });
    let valid = serde_json::to_vec(&serde_json::json!({
        "default_model": "openai/resolved", "resolved_model_selection": selection
    }))
    .unwrap();
    {
        let initial = serde_json::json!({
            "attempt": 1, "model_override": "profile/parent"
        })
        .as_object()
        .unwrap()
        .clone();
        let store: Box<dyn StateStore + Send + Sync> = Box::new(state::temporary_store());
        let empty = store.read_checkpoint().unwrap();
        assert_eq!(
            store
                .replace_checkpoint(empty.version(), &serde_json::to_vec(&initial).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
        publication::initialize(store.as_ref(), legacy).unwrap();
        let initial = history::materialize(store.as_ref());
        let fields = serde_json::json!({
            "attempt": 2, "model_override": "profile/child"
        })
        .as_object()
        .unwrap()
        .clone();
        let malformed = b"\xff{not a snapshot\n";
        publication::resume(
            store.as_ref(),
            &initial,
            &fields,
            Some(malformed),
            &Map::new(),
        )
        .unwrap();
        let imported = history::materialize(store.as_ref());
        let history = imported["definition_history"].as_array().unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0]["attempt"], 1);
        assert_eq!(history[0]["requested_selection"], "profile/parent");
        assert_eq!(history[0]["resolved_selection"], "openai/parent");
        assert_eq!(history[0]["predecessor"], Value::Null);
        assert_eq!(history[1]["attempt"], 2);
        assert_eq!(history[1]["requested_selection"], "profile/child");
        assert_eq!(history[1]["predecessor"], history[0]["id"]);
        assert!(history[1].get("resolved_selection").is_none());
        for (entry, bytes) in history
            .iter()
            .zip([legacy.as_slice(), malformed.as_slice()])
        {
            assert!(entry["timestamp"]
                .as_str()
                .is_some_and(|value| !value.is_empty()));
            assert_eq!(
                state::read_definition_archive(store.as_ref(), entry["id"].as_str().unwrap())
                    .unwrap(),
                bytes
            );
        }
        let metadata = serde_json::json!({"reason": "contract"})
            .as_object()
            .unwrap()
            .clone();
        publication::resume(
            store.as_ref(),
            &imported,
            &Map::new(),
            Some(&valid),
            &metadata,
        )
        .unwrap();
        let committed = history::materialize(store.as_ref());
        let mut entry = committed["definition_history"][2]
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(entry["requested_selection"], "profile/snapshot");
        assert_eq!(entry["resolved_selection"], selection);
        assert_eq!(entry["reason"], "contract");
        assert_eq!(entry["attempt"], 2);
        assert_eq!(entry["predecessor"], history[1]["id"]);
        assert_eq!(
            state::read_definition_archive(store.as_ref(), entry["id"].as_str().unwrap()).unwrap(),
            valid
        );
        for generated in ["id", "predecessor", "timestamp"] {
            entry.remove(generated);
        }
    }
}
