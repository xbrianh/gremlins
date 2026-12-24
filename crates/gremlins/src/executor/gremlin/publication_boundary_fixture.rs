use super::{definition_bytes_from_store, discovery, history, publication, Gremlin, FINISHED_SLOT};
use crate::core::entropy::secure_token_hex;
use crate::executor::state::{
    self,
    contracts::{CheckpointRecovery, CheckpointWrite, StateStore},
    publication_boundary_fixture as physical,
};
use serde_json::{json, Map, Value};
use std::path::Path;
use std::sync::Arc;

fn initialize_resume_definition(store: &dyn StateStore, source: &Path) {
    let bytes = serde_json::to_vec(&json!({
        "default_model": "openai/true",
        "stages": [{"name": "work", "type": "agent", "prompt": ["Do not dispatch."]}]
    }))
    .unwrap();
    publication::initialize(store, &bytes).unwrap();
    let definition =
        crate::definition::r#static::StaticDefinition::deserialize_owned(&bytes).unwrap();
    let stage = definition.convert_stage(definition.stages()[0].clone());
    let predecessor = store.read_checkpoint().unwrap();
    let mut initial = history::materialize(store);
    initial.insert("definition_path".into(), json!(source));
    initial.insert("cursor".into(), super::cursor_frame(&stage));
    assert_eq!(
        store
            .replace_checkpoint(
                predecessor.version(),
                &serde_json::to_vec(&initial).unwrap()
            )
            .unwrap(),
        CheckpointWrite::Applied
    );
}

pub(super) fn registered_memory(
    source: &Path,
) -> (String, Arc<dyn StateStore>, physical::MemoryRegistration) {
    let (id, creator, registration) = physical::registered_memory(|id| {
        serde_json::to_vec(
            json!({
                "id": id, "kind": "boundary", "status": "stopped",
                "stage": "work", "attempt": "original", "stage_inputs": {},
                "ended_at": "original-end", "exit_code": 17,
                "model": "openai/true", "model_override": "openai/true",
                "model_selection_profile": ""
            })
            .as_object()
            .unwrap(),
        )
        .unwrap()
    });
    let selected = discovery::required(&id).unwrap();
    initialize_resume_definition(selected.as_ref(), source);
    assert!(FINISHED_SLOT
        .publish_if_absent(creator.as_ref(), b"original")
        .unwrap());
    (id, creator, registration)
}

pub(super) fn read_definition(store: &dyn StateStore) -> Vec<u8> {
    definition_bytes_from_store(store).unwrap()
}

pub(in crate::executor) enum BoundaryCursorCase {
    Missing,
    UnknownAgent,
    WorkAsExec,
}

pub(in crate::executor) struct MemoryBoundaryScenario {
    id: String,
    creator: Arc<dyn StateStore>,
    _registration: physical::MemoryRegistration,
    original: Map<String, Value>,
    definition: Vec<u8>,
}

impl MemoryBoundaryScenario {
    pub(in crate::executor) fn id(&self) -> &str {
        &self.id
    }

    pub(in crate::executor) fn assert_rejected(&self) {
        let selected = discovery::required(&self.id).unwrap();
        assert_eq!(history::materialize(selected.as_ref()), self.original);
        assert_eq!(read_definition(selected.as_ref()), self.definition);
        let revision = self.original["definition_revision"].as_str().unwrap();
        assert_eq!(
            state::read_definition_archive(selected.as_ref(), revision).unwrap(),
            self.definition
        );
        assert_eq!(
            FINISHED_SLOT.read(self.creator.as_ref()).unwrap(),
            b"original"
        );
    }
}

fn memory_baseline(
    id: String,
    creator: Arc<dyn StateStore>,
    registration: physical::MemoryRegistration,
    selected: &dyn StateStore,
) -> MemoryBoundaryScenario {
    let original = history::materialize(selected);
    let definition = read_definition(selected);
    original["definition_revision"].as_str().unwrap();
    MemoryBoundaryScenario {
        id,
        creator,
        _registration: registration,
        original,
        definition,
    }
}

pub(in crate::executor) fn prepare_live_memory_boundary(source: &Path) -> MemoryBoundaryScenario {
    let (id, creator, registration) = registered_memory(source);
    let selected = discovery::required(&id).unwrap();
    physical::assert_live_directoryless(
        &id,
        creator.as_ref(),
        selected.as_ref(),
        b"live directoryless backing\n",
    );
    memory_baseline(id, creator, registration, selected.as_ref())
}

pub(in crate::executor) fn prepare_cursor_memory_boundary(
    source: &Path,
    case: BoundaryCursorCase,
) -> MemoryBoundaryScenario {
    let (id, creator, registration) = registered_memory(source);
    let predecessor = creator.read_checkpoint().unwrap();
    let mut initial = history::materialize(creator.as_ref());
    match case {
        BoundaryCursorCase::Missing => {
            initial.remove("cursor");
        }
        BoundaryCursorCase::UnknownAgent => {
            initial.insert(
                "cursor".into(),
                json!({"name": "unknown", "type": "agent", "done": false}),
            );
        }
        BoundaryCursorCase::WorkAsExec => {
            initial.insert(
                "cursor".into(),
                json!({"name": "work", "type": "exec", "done": false}),
            );
        }
    }
    assert_eq!(
        creator
            .replace_checkpoint(
                predecessor.version(),
                &serde_json::to_vec(&initial).unwrap()
            )
            .unwrap(),
        CheckpointWrite::Applied
    );
    let selected = discovery::required(&id).unwrap();
    memory_baseline(id, creator, registration, selected.as_ref())
}

pub(in crate::executor) struct DiskBoundaryScenario {
    id: String,
    _creator: Arc<dyn StateStore>,
    evidence: physical::DiskEvidence,
    original: Map<String, Value>,
    _definition: Vec<u8>,
}

pub(in crate::executor) fn prepare_disk_boundary(source: &Path) -> DiskBoundaryScenario {
    let id = format!("gr-commit-sync-{}", secure_token_hex(8).unwrap());
    let initial = json!({
        "id": id, "kind": "boundary", "status": "stopped",
        "stage": "work", "attempt": 1, "stage_inputs": {},
        "ended_at": "original-end", "exit_code": 17,
        "model": "openai/true", "model_override": "openai/true",
        "model_selection_profile": "",
        "progress_history_complete": true, "progress_history": []
    });
    let (creator, evidence) = physical::disk(&id, initial.as_object().unwrap());
    initialize_resume_definition(creator.as_ref(), source);
    evidence.seed_original_marker();
    let original = history::materialize(creator.as_ref());
    let definition = read_definition(creator.as_ref());
    original["definition_revision"].as_str().unwrap();
    DiskBoundaryScenario {
        id,
        _creator: creator,
        evidence,
        original,
        _definition: definition,
    }
}

impl DiskBoundaryScenario {
    pub(in crate::executor) fn id(&self) -> &str {
        &self.id
    }
    pub(in crate::executor) fn assert_pending_journal(&self) {
        self.evidence.assert_pending_journal();
    }
    pub(in crate::executor) fn recover_and_assert_committed(&self) {
        let selected = discovery::required(&self.id).unwrap();
        assert_eq!(
            Gremlin::recover_checkpoint(selected.as_ref()).unwrap(),
            CheckpointRecovery::Recovered
        );
        let committed = selected.read_checkpoint().unwrap().decode_object().unwrap();
        assert_ne!(
            committed["definition_revision"],
            self.original["definition_revision"]
        );
        let revision = committed["definition_revision"].as_str().unwrap();
        assert_eq!(
            read_definition(selected.as_ref()),
            state::read_definition_archive(selected.as_ref(), revision).unwrap()
        );
        assert!(!FINISHED_SLOT
            .try_exists(selected.as_ref())
            .expect("look up finished marker"));
    }
}
