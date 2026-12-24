use super::{discovery, Gremlin};
use crate::executor::state::{
    self,
    contracts::{
        CheckpointWrite, DurableCheckpointReplacement, DurableWrite, NamespaceCompanions,
        StateStore,
    },
    deletion_contract_fixture as physical,
};

#[test]
fn namespace_deletion_requires_fresh_evidence_for_both_stores() {
    crate::test_support::with_sandbox(None, |_| {
        for filesystem in [false, true] {
            let recipe = |id: &str| serde_json::json!({"id":id}).as_object().unwrap().clone();
            let (id, disk, memory, registration) = if filesystem {
                let (id, disk, memory) = physical::disk_deletion_sources(recipe);
                (id, disk, memory, None)
            } else {
                let (id, disk, memory, registration) = physical::memory_deletion_sources(recipe);
                (id, disk, memory, Some(registration))
            };
            let store: &dyn StateStore = if filesystem {
                disk.as_ref()
            } else {
                memory.as_ref()
            };
            drop(store.deletion_candidates().next().unwrap().unwrap());
            assert!(discovery::optional(&id).unwrap().is_some());
            let stale = store.deletion_candidates().next().unwrap().unwrap();
            let opening = state::open_candidates(&id).next().unwrap().unwrap();
            let pending = filesystem.then(|| {
                match state::open_candidates(&id)
                    .next()
                    .unwrap()
                    .unwrap()
                    .prepare_handoff()
                    .unwrap()
                {
                    state::OpeningHandoff::Capture(base, capture) => {
                        assert!(base.is_empty());
                        (base, capture)
                    }
                    state::OpeningHandoff::Ready(_) => panic!("disk opening must capture roots"),
                }
            });
            let before = store.read_checkpoint().unwrap();
            let changed = serde_json::json!({"id":id,"changed":true});
            assert_eq!(
                store
                    .replace_checkpoint(
                        before.version(),
                        &serde_json::to_vec(changed.as_object().unwrap()).unwrap()
                    )
                    .unwrap(),
                CheckpointWrite::Applied
            );
            assert!(stale.remove().is_err());
            assert!(opening.prepare_handoff().is_err());
            if let Some((base, capture)) = pending {
                assert!(capture.finish(base).is_err());
            }
            assert!(discovery::optional(&id).unwrap().is_some());
            let fresh = store.deletion_candidates().next().unwrap().unwrap();
            fresh.remove().unwrap();
            assert!(discovery::optional(&id).unwrap().is_none());
            assert!(discovery::required(&id).is_err());
            assert!(state::open_candidates(&id).next().is_none());
            if let Some(registration) = registration {
                registration.assert_decoy_present();
                let failure = registration.install_owned_failure();
                assert!(discovery::optional(&id).is_err());
                assert!(discovery::required(&id).is_err());
                let mut candidates = state::open_candidates(&id);
                assert!(candidates.next().unwrap().is_err());
                assert!(candidates.next().is_none());
                failure.assert_three_calls_and_surviving_decoy();
            }
        }
    });
}

#[tokio::test]
async fn memory_deletion_cannot_unlink_a_promoted_successor() {
    let (memory, evidence) = physical::promotion_source();
    let candidate = memory.deletion_candidates().next().unwrap().unwrap();
    let opening = evidence.capture_opening();
    let namespace = Gremlin::acquire_namespace(memory.as_ref()).await.unwrap();
    let checkpoint = namespace.read_checkpoint().unwrap();
    let predecessor =
        super::publication::predecessor(&checkpoint.decode_object().unwrap()).unwrap();
    let successor = namespace
        .publish_successor(
            &[],
            b"{}",
            &NamespaceCompanions::new(predecessor, None, Vec::new()),
        )
        .await
        .unwrap();
    assert!(candidate.remove().is_err());
    opening.assert_successor_rejected();
    evidence.assert_original_opening_rejected();
    assert!(Gremlin::acquire_namespace(memory.as_ref()).await.is_err());
    let snapshot = memory.read_checkpoint().unwrap();
    let predecessor = super::publication::predecessor(&snapshot.decode_object().unwrap()).unwrap();
    let replacement = DurableCheckpointReplacement::new(
        snapshot.version().clone(),
        predecessor,
        b"{}".to_vec(),
        None,
        None,
    );
    assert_eq!(
        memory.replace_checkpoint_durably(&replacement).unwrap(),
        DurableWrite::Written(CheckpointWrite::Conflict),
    );
    let (reopened, reopened_evidence) = evidence.reopen();
    let successor_bytes = successor.read_checkpoint().unwrap().bytes().to_vec();
    assert_eq!(successor_bytes, reopened.read_checkpoint().unwrap().bytes());
    successor
        .deletion_candidates()
        .next()
        .unwrap()
        .unwrap()
        .remove()
        .unwrap();
    evidence.assert_fresh_open_absent();
    assert!(Gremlin::acquire_namespace(reopened.as_ref()).await.is_err());
    reopened_evidence.assert_opening_rejected();
    assert_eq!(reopened.read_checkpoint().unwrap().bytes(), successor_bytes);
}

#[tokio::test]
async fn opening_observes_without_acquiring_the_publication_gate() {
    let (memory, evidence) = physical::promotion_source();
    let busy = Gremlin::acquire_namespace(memory.as_ref()).await.unwrap();
    let opening = evidence.capture_opening();
    opening.assert_empty_and_consumable();
    drop(busy);
}
