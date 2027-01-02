use super::{
    discovery, materialize_history, prepare_history_append, prepare_rewind_destination,
    publish_rewind, read_planning_state, snapshot,
};
use gremlins_state::contracts::{CheckpointAppend, CheckpointWrite, StateStore};
use serde_json::{Map, Value};

async fn install_history_bytes(
    store: &dyn StateStore,
    checkpoint: &[u8],
    offset: u64,
    bytes: &[u8],
) {
    let current = store.read_checkpoint().await.unwrap();
    let append = CheckpointAppend::new(offset, bytes.to_vec());
    store
        .replace_checkpoint_with_append(
            current.version().clone(),
            checkpoint.to_vec(),
            &super::checkpoint_summary(&serde_json::from_slice(checkpoint).unwrap()),
            append.clone(),
        )
        .await
        .unwrap();
}

async fn initialize_readable_history(store: &dyn StateStore) -> Map<String, Value> {
    snapshot::save(store, b"committed").await.unwrap();
    let predecessor = store.read_checkpoint().await.unwrap();
    let expected = read_planning_state(store).await.unwrap();
    let mut unreadable = expected.clone();
    unreadable.insert("progress_history_bytes".into(), Value::from(10));
    assert_eq!(
        store
            .replace_checkpoint(
                predecessor.version().clone(),
                serde_json::to_vec(&unreadable).unwrap(),
                &crate::executor::gremlin::checkpoint_summary(&unreadable)
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    let before = store.read_checkpoint().await.unwrap();
    let suppressed = materialize_history(store).await.unwrap();
    assert!(!suppressed.contains_key("progress_history"));
    let planning_error = read_planning_state(store).await.unwrap_err();
    let destination = prepare_rewind_destination(&suppressed, &[]).unwrap();
    let error = publish_rewind(
        store,
        "publication-stale-fork-0002",
        &suppressed,
        &[],
        &destination,
    )
    .await
    .unwrap_err();
    assert_eq!(error.to_string(), planning_error.to_string());
    assert_eq!(
        store.read_checkpoint().await.unwrap().bytes(),
        before.bytes()
    );
    assert_eq!(
        store
            .replace_checkpoint(
                before.version().clone(),
                serde_json::to_vec(&expected).unwrap(),
                &crate::executor::gremlin::checkpoint_summary(&expected)
            )
            .await
            .unwrap(),
        CheckpointWrite::Applied
    );
    expected
}

struct CommittedHistory {
    raw: Vec<u8>,
    original: Vec<u8>,
    changed: Vec<u8>,
    end: u64,
    expected: Map<String, Value>,
    padded: Vec<u8>,
}

impl CommittedHistory {
    const IGNORED: &[u8] = b"ignored incomplete suffix";

    async fn setup(store: &dyn StateStore, starting: Map<String, Value>) -> Self {
        use serde_json::json;

        let entry = json!({"cursor":{"name":"work", "type":"exec", "done":true},
            "outputs":["artifact://original"]});
        let mut changed_entry = entry.clone();
        changed_entry["outputs"][0] = json!("artifact://modified");
        let mut changed_map = starting.clone();
        let mut recorded = starting;
        let append = prepare_history_append(&mut recorded, &entry).unwrap();
        let changed_append = prepare_history_append(&mut changed_map, &changed_entry).unwrap();
        assert_eq!(append.committed_bytes(), 0);
        assert_eq!(changed_append.committed_bytes(), 0);
        assert_eq!(append.suffix().len(), changed_append.suffix().len());
        let raw = serde_json::to_vec(&recorded).unwrap();
        let end = append.checked_end().unwrap();
        install_history_bytes(store, &raw, 0, append.suffix()).await;
        install_history_bytes(store, &raw, end, Self::IGNORED).await;
        let expected = read_planning_state(store).await.unwrap();
        assert_eq!(expected["progress_history"], json!([entry]));
        assert!(!expected.contains_key("progress_history_bytes"));
        let destination = prepare_rewind_destination(&expected, &[]).unwrap();
        let mut padded = b" \n\t".to_vec();
        padded.extend_from_slice(&destination);
        padded.extend_from_slice(b"\n \t");
        let fixture = Self {
            raw,
            original: append.suffix().to_vec(),
            changed: changed_append.suffix().to_vec(),
            end,
            expected,
            padded,
        };
        fixture
    }

    async fn reject_stale_plan(&self, store: &dyn StateStore) {
        let error = publish_rewind(
            store,
            "publication-stale-fork-0002",
            &self.expected,
            &[],
            &self.padded,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("conflict"));
        assert_eq!(store.read_checkpoint().await.unwrap().bytes(), self.raw);
    }

    async fn restore_and_publish(&self, store: &dyn StateStore) {
        install_history_bytes(store, &self.raw, 0, &self.original).await;
        install_history_bytes(store, &self.raw, self.end, Self::IGNORED).await;
        let successor = publish_rewind(
            store,
            "publication-stale-fork-0002",
            &self.expected,
            &[],
            &self.padded,
        )
        .await
        .unwrap();
        let checkpoint = successor
            .read_checkpoint()
            .await
            .unwrap()
            .decode_object()
            .unwrap();
        assert_eq!(
            checkpoint.get("project").and_then(Value::as_str),
            Some("history")
        );
        assert!(!checkpoint.contains_key("finished"));
        assert!(!checkpoint.contains_key("closed"));
        assert_eq!(
            successor.read_checkpoint().await.unwrap().bytes(),
            self.padded
        );
        assert_eq!(store.read_checkpoint().await.unwrap().bytes(), self.raw);
    }
}

async fn selected_checkpoint(id: &str) -> Vec<u8> {
    let selected =
        crate::executor::gremlin::open_attempt(&discovery::fixture_attempt_key(id).await).await;
    selected.read_checkpoint().await.unwrap().bytes().to_vec()
}

#[test]
fn committed_history_publication_rejects_stale_observations() {
    crate::test_support::with_sandbox(None, |_| {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let id = "publication-stale-fork";
            let filesystem_initial = serde_json::json!({
                "id": id, "project": "history", "finished": true, "closed": true,
                "progress_history_complete": true, "progress_history": []
            });
            let filesystem = crate::executor::gremlin::namespace()
                .create(
                    &format!("{id}-0001"),
                    filesystem_initial.as_object().unwrap(),
                    &super::checkpoint_summary(filesystem_initial.as_object().unwrap()),
                )
                .await
                .unwrap();
            let clean = initialize_readable_history(filesystem.as_ref()).await;
            let fixture = CommittedHistory::setup(filesystem.as_ref(), clean).await;
            install_history_bytes(filesystem.as_ref(), &fixture.raw, 0, &fixture.changed).await;
            fixture.reject_stale_plan(filesystem.as_ref()).await;
            assert_eq!(selected_checkpoint(id).await, fixture.raw);
            fixture.restore_and_publish(filesystem.as_ref()).await;
            assert_eq!(selected_checkpoint(id).await, fixture.padded);
        });
    });
}
