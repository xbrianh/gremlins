use super::{
    discovery, materialize_history, prepare_history_append, prepare_rewind_destination,
    publication, publish_rewind, read_planning_state, Gremlin,
};
use crate::executor::state::contracts::{
    CheckpointAppend, CheckpointWrite, LockedNamespace, ReservedStream, StateStore,
};
use crate::executor::state::selected_history_fixture;
use serde_json::{Map, Value};

fn install_history_bytes(store: &dyn StateStore, checkpoint: &[u8], offset: u64, bytes: &[u8]) {
    let current = store.read_checkpoint().unwrap();
    let append = CheckpointAppend::new(ReservedStream::SLOT_0, offset, bytes.to_vec());
    store
        .replace_checkpoint_with_append(current.version(), checkpoint, &append)
        .unwrap();
}

async fn initialize_readable_history(store: &dyn StateStore) -> Map<String, Value> {
    publication::initialize(store, b"committed").unwrap();
    let predecessor = store.read_checkpoint().unwrap();
    let expected = read_planning_state(store).unwrap();
    let mut unreadable = expected.clone();
    unreadable.insert("progress_history_bytes".into(), Value::from(10));
    assert_eq!(
        store
            .replace_checkpoint(
                predecessor.version(),
                &serde_json::to_vec(&unreadable).unwrap()
            )
            .unwrap(),
        CheckpointWrite::Applied
    );
    let before = store.read_checkpoint().unwrap();
    let suppressed = materialize_history(store);
    assert!(!suppressed.contains_key("progress_history"));
    let planning_error = read_planning_state(store).unwrap_err();
    let (destination, companions) =
        prepare_rewind_destination(&suppressed, &suppressed, None).unwrap();
    let error = publish_rewind(store, &suppressed, &[], &destination, &companions)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), planning_error.to_string());
    assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
    assert_eq!(
        store
            .replace_checkpoint(before.version(), &serde_json::to_vec(&expected).unwrap())
            .unwrap(),
        CheckpointWrite::Applied
    );
    expected
}

struct CommittedHistory {
    raw: Vec<u8>,
    original: Vec<u8>,
    changed: Vec<u8>,
    changed_entry: Value,
    end: u64,
    expected: Map<String, Value>,
    padded: Vec<u8>,
}

impl CommittedHistory {
    const IGNORED: &[u8] = b"ignored incomplete suffix";

    async fn setup(store: &dyn StateStore, starting: Map<String, Value>) -> Self {
        use serde_json::json;

        let entry = json!({"cursor":{"name":"work", "type":"exec", "done":true},
            "outputs":{"artifact://result":"original"}});
        let mut changed_entry = entry.clone();
        changed_entry["outputs"]["artifact://result"] = json!("modified");
        let mut changed_map = starting.clone();
        let mut recorded = starting;
        let append = prepare_history_append(&mut recorded, &entry).unwrap();
        let changed_append = prepare_history_append(&mut changed_map, &changed_entry).unwrap();
        assert_eq!(append.committed_bytes(), 0);
        assert_eq!(changed_append.committed_bytes(), 0);
        assert_eq!(append.suffix().len(), changed_append.suffix().len());
        let raw = serde_json::to_vec(&recorded).unwrap();
        let end = append.checked_end().unwrap();
        install_history_bytes(store, &raw, 0, append.suffix());
        install_history_bytes(store, &raw, end, Self::IGNORED);
        let expected = read_planning_state(store).unwrap();
        assert_eq!(expected["progress_history"], json!([entry]));
        assert!(!expected.contains_key("progress_history_bytes"));
        let (destination, _) = prepare_rewind_destination(&expected, &expected, None).unwrap();
        let mut padded = b" \n\t".to_vec();
        padded.extend_from_slice(&destination);
        padded.extend_from_slice(b"\n \t");
        let fixture = Self {
            raw,
            original: append.suffix().to_vec(),
            changed: changed_append.suffix().to_vec(),
            changed_entry,
            end,
            expected,
            padded,
        };
        fixture.verify_original(store).await;
        fixture
    }

    fn assert_observation(&self, locked: &mut dyn LockedNamespace, prefix: &[u8]) {
        assert_eq!(locked.read_checkpoint().unwrap().bytes(), self.raw);
        assert_eq!(
            locked
                .read_prefix(ReservedStream::SLOT_0, self.end)
                .unwrap(),
            prefix
        );
    }

    async fn verify_original(&self, store: &dyn StateStore) {
        let mut locked = Gremlin::acquire_namespace(store).await.unwrap();
        self.assert_observation(locked.as_mut(), &self.original);
        let mut full = self.original.clone();
        full.extend_from_slice(Self::IGNORED);
        assert_eq!(
            locked
                .read_prefix(
                    ReservedStream::SLOT_0,
                    self.end + Self::IGNORED.len() as u64
                )
                .unwrap(),
            full
        );
    }

    async fn verify_changed(&self, store: &dyn StateStore) {
        let mut locked = Gremlin::acquire_namespace(store).await.unwrap();
        self.assert_observation(locked.as_mut(), &self.changed);
    }

    async fn reject_stale_plan(&self, store: &dyn StateStore) {
        let (_, companions) =
            prepare_rewind_destination(&self.expected, &self.expected, None).unwrap();
        let error = publish_rewind(store, &self.expected, &[], &self.padded, &companions)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("conflict"));
        assert_eq!(store.read_checkpoint().unwrap().bytes(), self.raw);
    }

    async fn restore_and_publish(&self, store: &dyn StateStore) {
        install_history_bytes(store, &self.raw, 0, &self.original);
        install_history_bytes(store, &self.raw, self.end, Self::IGNORED);
        self.verify_original(store).await;
        let (_, companions) =
            prepare_rewind_destination(&self.expected, &self.expected, None).unwrap();
        let successor = publish_rewind(store, &self.expected, &[], &self.padded, &companions)
            .await
            .unwrap();
        assert_eq!(successor.read_checkpoint().unwrap().bytes(), self.padded);
        assert_eq!(store.read_checkpoint().unwrap().bytes(), self.raw);
        self.reject_stale_plan(store).await;
        assert_eq!(successor.read_checkpoint().unwrap().bytes(), self.padded);
    }
}

#[test]
fn committed_history_publication_rejects_stale_observations() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "publication-stale-fork";
            let initial = serde_json::json!({"id": id});
            let filesystem_initial = serde_json::json!({
                "id": id, "progress_history_complete": true, "progress_history": []
            });
            let (filesystem, disk) =
                selected_history_fixture::disk(id, filesystem_initial.as_object().unwrap());
            let clean = initialize_readable_history(filesystem.as_ref()).await;
            disk.assert_selected_original(discovery::fixture_attempt_location(id));
            disk.assert_successor_absent();
            let fixture = CommittedHistory::setup(filesystem.as_ref(), clean).await;
            let mut locked = Gremlin::acquire_namespace(filesystem.as_ref())
                .await
                .unwrap();
            fixture.assert_observation(locked.as_mut(), &fixture.original);
            drop(locked);
            install_history_bytes(filesystem.as_ref(), &fixture.raw, 0, &fixture.changed);
            fixture.verify_changed(filesystem.as_ref()).await;
            fixture.reject_stale_plan(filesystem.as_ref()).await;
            disk.assert_successor_absent();
            fixture.restore_and_publish(filesystem.as_ref()).await;
            disk.assert_selected_successor(discovery::fixture_attempt_location(id));
            let (memory, _registration) = selected_history_fixture::registered_memory(
                &serde_json::to_vec(initial.as_object().unwrap()).unwrap(),
            );
            let clean = initialize_readable_history(memory.as_ref()).await;
            let fixture = CommittedHistory::setup(memory.as_ref(), clean).await;
            let (_, companions) =
                prepare_rewind_destination(&fixture.expected, &fixture.expected, None).unwrap();
            let mut locked = Gremlin::acquire_namespace(memory.as_ref()).await.unwrap();
            fixture.assert_observation(locked.as_mut(), &fixture.original);
            install_history_bytes(memory.as_ref(), &fixture.raw, 0, &fixture.changed);
            assert_eq!(memory.read_checkpoint().unwrap().bytes(), fixture.raw);
            let error = Gremlin::publish_successor(
                locked
                    .begin_successor(&[], &fixture.padded, &companions)
                    .unwrap(),
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("conflict"));
            fixture.verify_changed(memory.as_ref()).await;
            let fresh = discovery::required(id).unwrap();
            assert_eq!(
                fresh.as_ref().read_checkpoint().unwrap().bytes(),
                fixture.raw
            );
            assert_eq!(
                read_planning_state(fresh.as_ref()).unwrap()["progress_history"][0],
                fixture.changed_entry
            );
            fixture.reject_stale_plan(memory.as_ref()).await;
            fixture.restore_and_publish(memory.as_ref()).await;
        });
    });
}
