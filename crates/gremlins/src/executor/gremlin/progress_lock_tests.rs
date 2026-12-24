use super::artifact_reads::{ArtifactReader, OUTPUTS};
use super::binding_edits::bind;
use super::history::materialize as materialize_history;
use super::progress::{commit_entry, publish_outputs, publish_sync, PublicationBatch};
use crate::executor::state::contracts::ArtifactRead;
use crate::executor::state::progress_lock_fixture;
use serde_json::{json, Map};

#[test]
fn staging_precedes_locks_and_commit_rechecks_collisions_and_done() {
    for (branch, done) in [(false, false), (true, false), (true, true)] {
        let (_temp, main, physical) = progress_lock_fixture::main_store(
            &serde_json::to_vec(&Map::<String, serde_json::Value>::new()).unwrap(),
        );
        commit_entry(main.as_ref(), &[], json!({"type":"branch","done":false})).unwrap();
        let ticket = physical.staged_source(b"staged output");
        let lock = physical.lock_registry();
        let worker = std::thread::spawn(move || {
            ticket.publish(|lease, destination, source| {
                let outputs = if branch {
                    PublicationBatch::Branch(vec![(
                        "artifact://branch/key".into(),
                        "artifact://key".into(),
                        source.to_owned(),
                    )])
                } else {
                    PublicationBatch::ResolvedPrimitive(vec![(
                        "artifact://key".into(),
                        source.to_owned(),
                    )])
                };
                publish_sync(lease, destination, outputs, &[], None)
            })
        });
        lock.witness_staged_bytes(b"staged output");
        if done {
            commit_entry(main.as_ref(), &[], json!({"type":"branch","done":true})).unwrap();
        } else {
            let key = if branch {
                "artifact://branch/key"
            } else {
                "artifact://key"
            };
            lock.write_winning_registry(
                &serde_json::to_vec(&json!({key: "https://winner"})).unwrap(),
            );
        }
        let before = materialize_history(main.as_ref());
        drop(lock);
        let result = worker.join().unwrap();
        if !branch {
            assert!(result.is_err());
            assert_eq!(materialize_history(main.as_ref()), before);
        } else {
            result.unwrap();
            let snapshot = materialize_history(main.as_ref());
            assert_eq!(snapshot["cursor"]["done"], true);
            assert!(snapshot
                .get(OUTPUTS)
                .is_none_or(|outputs| outputs.as_object().unwrap().is_empty()));
        }
    }
}

#[tokio::test]
async fn dropped_registry_write_is_drained_without_committing() {
    let (_temp, main, lock) = progress_lock_fixture::root_store(
        &serde_json::to_vec(&Map::<String, serde_json::Value>::new()).unwrap(),
    );
    let mut write = Box::pin(bind(main.as_ref(), "artifact://key", "https://output"));
    assert!(futures::poll!(&mut write).is_pending());
    let mut drain = Box::pin(main.drain_writers());
    assert!(futures::poll!(&mut drain).is_pending());
    drop(write);
    drop(lock);
    drain.await;
    assert!(ArtifactReader::new(main.as_ref())
        .data_uri("artifact://key")
        .await
        .is_err());
}

#[tokio::test]
async fn cancelled_empty_publication_preserves_cursor_after_lock_wait() {
    let (_temp, main, physical) = progress_lock_fixture::main_store(
        &serde_json::to_vec(&Map::<String, serde_json::Value>::new()).unwrap(),
    );
    commit_entry(main.as_ref(), &[], json!({"type":"exec","done":false})).unwrap();
    let before = materialize_history(main.as_ref());
    let lock = physical.lock_registry();
    let cancellation = crate::clients::CancelToken::new();
    let task = {
        let main = main.clone();
        let cancellation = cancellation.clone();
        tokio::spawn(async move {
            publish_outputs(
                main.as_ref(),
                PublicationBatch::ResolvedPrimitive(vec![]),
                &[],
                Some(cancellation),
            )
            .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    cancellation.cancel();
    drop(lock);
    assert!(task.await.unwrap().is_err());
    assert_eq!(materialize_history(main.as_ref()), before);
    physical.assert_empty_artifacts();
}

#[tokio::test]
async fn renamed_checkpoint_retains_payload_when_checkpoint_cannot_be_read() {
    let (_temp, main, physical) = progress_lock_fixture::renamed_checkpoint_store(
        &serde_json::to_vec(&Map::<String, serde_json::Value>::new()).unwrap(),
    );
    commit_entry(main.as_ref(), &[], json!({"type":"exec","done":false})).unwrap();
    physical.write_source(b"published bytes");
    let result = physical.publish_with_rename_fault(|lease, destination, source| {
        publish_sync(
            lease,
            destination,
            PublicationBatch::ResolvedPrimitive(vec![(
                "artifact://result".into(),
                source.to_owned(),
            )]),
            &[],
            None,
        )
    });
    assert!(result.is_err());
    physical.restore_checkpoint();
    assert_eq!(
        ArtifactRead::content(
            &ArtifactReader::new(main.as_ref()),
            "artifact://result",
            None
        )
        .await
        .unwrap(),
        "published bytes"
    );
}
