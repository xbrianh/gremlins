//! Cancellation of queued progress writers retains their physical owners until exit.
use super::artifact_reads::ArtifactReader;
use super::{bind, publish_outputs, PublicationBatch};
use crate::artifacts::uri::Uri;
use crate::executor::checkout::Checkout;
use crate::executor::state::contracts::{
    CheckpointReplacement, CheckpointWrite, ReservedBlob, StateStore,
};
use crate::executor::state::progress_queue_fixture as fixture;
use serde_json::{json, Map};
use std::path::PathBuf;

#[test]
fn cancelled_queued_projection_remains_registered_until_it_exits() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (parent_owner, parent, checkout, registry_checkout, publication_checkout, evidence) =
            fixture::prepare(b"{}", &Map::new());
        let mut source_checkout = Checkout::new(
            &ArtifactReader::new(parent.as_ref()),
            &["artifact://produced".into()],
        )
        .await
        .unwrap();
        let source_path = source_checkout.artifact_dir().to_owned();
        let source_binding = source_checkout
            .path_for_uri(&Uri::parse("artifact://produced").unwrap())
            .await
            .unwrap();
        std::fs::write(&source_binding, b"output").unwrap();
        source_checkout
            .commit("artifact://produced", &source_binding)
            .await
            .unwrap();
        let source_file = PathBuf::from(&source_binding);
        let outputs = vec![("artifact://produced".into(), source_binding)];
        let (memory, memory_sibling) = fixture::prepare_memory();
        let predecessor = memory.read_checkpoint().unwrap().version().clone();
        assert_eq!(
            memory
                .replace_checkpoint(
                    &predecessor,
                    &serde_json::to_vec(&json!({"original": true})).unwrap(),
                )
                .unwrap(),
            CheckpointWrite::Applied
        );
        let memory_checkpoint = memory.read_checkpoint().unwrap();
        let parent_version = parent.read_checkpoint().unwrap().version().clone();
        let checkout_version = checkout.read_checkpoint().unwrap().version().clone();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let gate = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            wait.recv().unwrap();
        });
        started.await.unwrap();
        let replacements = vec![
            CheckpointReplacement::new(ReservedBlob::SLOT_0, b"checkpoint".to_vec()),
            CheckpointReplacement::new(ReservedBlob::SLOT_1, b"rows".to_vec()),
        ];
        let mut parent_write = Box::pin(parent.replace_checkpoint_with_replacements(
            parent_version,
            br#"{"updated":true}"#.to_vec(),
            replacements.clone(),
        ));
        let mut checkout_write = Box::pin(checkout.replace_checkpoint_with_replacements(
            checkout_version,
            br#"{"updated":true}"#.to_vec(),
            replacements,
        ));
        let mut memory_write = Box::pin(memory.replace_checkpoint_with_replacements(
            memory_checkpoint.version().clone(),
            br#"{"updated":true}"#.to_vec(),
            vec![CheckpointReplacement::new(
                ReservedBlob::SLOT_0,
                b"checkpoint".to_vec(),
            )],
        ));
        assert!(futures::poll!(memory_write.as_mut()).is_pending());
        drop(memory_write);
        assert!(futures::poll!(parent_write.as_mut()).is_pending());
        assert!(futures::poll!(checkout_write.as_mut()).is_pending());
        let mut registry_write = Box::pin(bind(
            registry_checkout.as_ref(),
            "artifact://key",
            "https://output",
        ));
        let mut publication_write = Box::pin(publish_outputs(
            publication_checkout.as_ref(),
            PublicationBatch::Primitive(outputs, source_checkout),
            &[],
            None,
        ));
        assert!(futures::poll!(registry_write.as_mut()).is_pending());
        assert!(futures::poll!(publication_write.as_mut()).is_pending());
        drop(registry_write);
        drop(publication_write);
        drop(registry_checkout);
        drop(publication_checkout);
        drop(parent_write);
        drop(checkout_write);
        drop(checkout);
        let mut drain = Box::pin(parent.drain_writers());
        let mut memory_drain = Box::pin(memory_sibling.drain_writers());
        let mut checkout_drain = Box::pin(evidence.drain_checkpoint());
        let mut registry_drain = Box::pin(evidence.drain_registry());
        let mut publication_drain = Box::pin(evidence.drain_publication());
        assert!(futures::poll!(drain.as_mut()).is_pending());
        assert!(futures::poll!(memory_drain.as_mut()).is_pending());
        assert!(futures::poll!(checkout_drain.as_mut()).is_pending());
        assert!(futures::poll!(registry_drain.as_mut()).is_pending());
        assert!(futures::poll!(publication_drain.as_mut()).is_pending());
        evidence.assert_pending_roots();
        assert!(source_path.is_dir());
        assert!(source_file.is_file());
        release.send(()).unwrap();
        drain.await;
        memory_drain.await;
        checkout_drain.await;
        registry_drain.await;
        publication_drain.await;
        gate.await.unwrap();
        assert_eq!(
            memory.read_checkpoint().unwrap().bytes(),
            memory_checkpoint.bytes()
        );
        memory_sibling.assert_companion_absent();
        evidence.assert_roots_removed();
        assert!(!source_path.exists());
        parent_owner.assert_unchanged(b"{}");
    });
}
