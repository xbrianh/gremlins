//! Gremlin's publication and recovery contracts against an owned disk creator.
use super::publication::{initialize, resume};
use super::{definition_bytes_from_store, materialize_history, Gremlin, FINISHED_SLOT};
use crate::executor::protected_publication::PUBLICATION_ID;
use crate::executor::state::contracts::{CheckpointRecovery, CheckpointWrite};
use crate::executor::state::recovery_contract_fixture::{Boundary, RecoveryFixture};
use crate::executor::state::{read_definition_archive, scoped_resume_write_failure};
use serde_json::{json, Map, Value};

fn seed() -> RecoveryFixture {
    let fixture = RecoveryFixture::new(br#"{"status":"paused","cost":7}"#);
    initialize(fixture.store(), br#"{"model":"old"}"#).unwrap();
    fixture
}

#[test]
fn revisions_archive_exact_bytes_and_link_selection() {
    let fixture = RecoveryFixture::new(b"{}");
    let store = fixture.store();
    let initial = b"{ \"model\" : \"old\" }\n";
    initialize(store, initial).unwrap();
    let expected = materialize_history(store);
    let metadata = json!({"requested_selection":{"model":"new"},"resolved_selection":{"model":"provider/new"}});
    resume(
        store,
        &expected,
        &Map::new(),
        Some(b"new snapshot"),
        metadata.as_object().unwrap(),
    )
    .unwrap();
    let state = materialize_history(store);
    let history = state["definition_history"].as_array().unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(
        read_definition_archive(store, history[0]["id"].as_str().unwrap()).unwrap(),
        initial
    );
    assert_eq!(history[1]["predecessor"], history[0]["id"]);
    assert_eq!(
        history[1]["requested_selection"],
        metadata["requested_selection"]
    );
    assert_eq!(
        read_definition_archive(store, state["definition_revision"].as_str().unwrap()).unwrap(),
        b"new snapshot"
    );
    let second = materialize_history(store);
    resume(
        store,
        &second,
        &Map::new(),
        Some(b"third snapshot\n"),
        metadata.as_object().unwrap(),
    )
    .unwrap();
    let state = materialize_history(store);
    let history = state["definition_history"].as_array().unwrap();
    assert_eq!(history.len(), 3);
    assert!(history[0]["predecessor"].is_null());
    for (index, bytes) in [initial.as_slice(), b"new snapshot", b"third snapshot\n"]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            read_definition_archive(store, history[index]["id"].as_str().unwrap()).unwrap(),
            bytes
        );
        if index > 0 {
            assert_eq!(history[index]["predecessor"], history[index - 1]["id"]);
            assert_eq!(
                history[index]["requested_selection"],
                metadata["requested_selection"]
            );
            assert_eq!(
                history[index]["resolved_selection"],
                metadata["resolved_selection"]
            );
        }
    }
    assert_eq!(state["definition_revision"], history[2]["id"]);
    let before = fixture.direct_checkpoint();
    assert!(
        resume(store, &expected, &Map::new(), Some(b"stale"), &Map::new())
            .unwrap_err()
            .contains("conflict")
    );
    assert_eq!(fixture.direct_checkpoint(), before);
}

#[test]
fn conditional_success_invalidates_marker_with_or_without_definition() {
    for definition in [None, Some(b"successor".as_slice())] {
        let fixture = seed();
        let store = fixture.store();
        fixture.write_marker(b"original");
        resume(
            store,
            &materialize_history(store),
            &Map::new(),
            definition,
            &Map::new(),
        )
        .unwrap();
        assert!(!FINISHED_SLOT.exists(store));
        resume(
            store,
            &materialize_history(store),
            &Map::new(),
            None,
            &Map::new(),
        )
        .unwrap();
        assert!(!FINISHED_SLOT.exists(store));
        assert_eq!(
            Gremlin::recover_checkpoint(store).unwrap(),
            CheckpointRecovery::Clean
        );
    }
}

#[test]
fn conditional_marker_failure_is_committed_and_recovery_retries_invalidation() {
    for fault in ["terminal-marker", "terminal-marker-sync"] {
        for definition in [None, Some(b"successor".as_slice())] {
            let fixture = seed();
            let store = fixture.store();
            fixture.write_marker(b"original");
            let expected = materialize_history(store);
            let guard = scoped_resume_write_failure(Some(fault));
            let result = resume(
                store,
                &expected,
                json!({"status":"running"}).as_object().unwrap(),
                definition,
                &Map::new(),
            );
            drop(guard);
            let error = result.unwrap_err();
            assert!(error.contains("committed"), "{error}");
            assert!(error.contains("terminal marker"), "{error}");
            assert!(fixture.journal_exists());
            assert_eq!(materialize_history(store)["status"], "running");
            assert_eq!(FINISHED_SLOT.exists(store), fault == "terminal-marker");
            let snapshot = store.read_checkpoint().unwrap();
            let mut state = snapshot.decode_object().unwrap();
            state.insert("cost".into(), json!(99));
            assert_eq!(
                store
                    .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&state).unwrap())
                    .unwrap(),
                CheckpointWrite::Applied
            );
            let committed = materialize_history(store);
            let guard = scoped_resume_write_failure(Some("terminal-marker"));
            let recovery = Gremlin::recover_checkpoint(store);
            drop(guard);
            assert!(recovery.unwrap_err().to_string().contains("committed"));
            assert!(fixture.journal_exists());
            let fixture = fixture.restart();
            let reopened = fixture.store();
            assert_eq!(
                Gremlin::recover_checkpoint(reopened).unwrap(),
                CheckpointRecovery::Recovered
            );
            assert!(!FINISHED_SLOT.exists(reopened));
            assert_eq!(materialize_history(reopened), committed);
            assert_eq!(
                Gremlin::recover_checkpoint(reopened).unwrap(),
                CheckpointRecovery::Clean
            );
        }
    }
}

#[test]
fn recovery_only_invalidates_markers_for_conditional_publications() {
    enum Obstruction<'a> {
        Missing,
        Directory,
        Bytes(&'a [u8]),
    }
    for conditional in [false, true] {
        let fixture = if conditional {
            seed()
        } else {
            RecoveryFixture::new(b"{}")
        };
        let store = fixture.store();
        fixture.write_marker(b"original");
        let expected = materialize_history(store);
        let guard = scoped_resume_write_failure(Some("commit-sync"));
        let result = if conditional {
            resume(
                store,
                &expected,
                json!({"status":"running"}).as_object().unwrap(),
                Some(b"successor"),
                &Map::new(),
            )
        } else {
            initialize(store, b"successor")
        };
        drop(guard);
        assert!(result.unwrap_err().contains("indeterminate"));
        let successor = fixture.direct_checkpoint();
        let journal = fixture.direct_journal();
        assert!(!fixture.journal_committed());
        let marker = fixture.direct_marker();
        let alias = fixture.optional_alias();
        fixture.save_checkpoint();
        for fault in [
            Obstruction::Missing,
            Obstruction::Directory,
            Obstruction::Bytes(b"{malformed"),
            Obstruction::Bytes(br#"{"resume_publication_id":42}"#),
        ] {
            match fault {
                Obstruction::Missing => (),
                Obstruction::Directory => fixture.create_checkpoint_directory(),
                Obstruction::Bytes(bytes) => fixture.write_bad_checkpoint(bytes),
            }
            let error = Gremlin::recover_checkpoint(store).unwrap_err();
            assert!(
                error.to_string().contains("resume recovery indeterminate"),
                "{error}"
            );
            assert_eq!(fixture.direct_journal(), journal);
            assert_eq!(fixture.direct_marker(), marker);
            assert_eq!(fixture.optional_alias(), alias);
            assert_eq!(fixture.saved_checkpoint(), successor);
            match fault {
                Obstruction::Missing => assert!(!fixture.checkpoint_exists()),
                Obstruction::Directory => {
                    assert!(fixture.checkpoint_is_directory());
                    assert_eq!(fixture.checkpoint_entries(), 0);
                    fixture.remove_checkpoint_directory();
                }
                Obstruction::Bytes(bytes) => {
                    assert_eq!(fixture.direct_checkpoint(), bytes);
                    fixture.remove_bad_checkpoint();
                }
            }
        }
        fixture.restore_checkpoint();
        let fixture = fixture.restart();
        let reopened = fixture.store();
        assert_eq!(
            Gremlin::recover_checkpoint(reopened).unwrap(),
            CheckpointRecovery::Recovered
        );
        if conditional {
            assert_eq!(materialize_history(reopened)["status"], "running");
        }
        assert_eq!(fixture.direct_checkpoint(), successor);
        assert_eq!(fixture.direct_alias(), b"successor");
        assert_eq!(FINISHED_SLOT.exists(reopened), !conditional);
        if !conditional {
            assert_eq!(fixture.direct_marker(), marker);
        }
        assert!(!fixture.journal_exists());
        assert_eq!(
            Gremlin::recover_checkpoint(reopened).unwrap(),
            CheckpointRecovery::Clean
        );
    }
}

#[test]
fn marker_removal_io_error_retains_committed_recovery_journal() {
    let fixture = seed();
    let store = fixture.store();
    fixture.create_marker_directory();
    let error = resume(
        store,
        &materialize_history(store),
        &Map::new(),
        None,
        &Map::new(),
    )
    .unwrap_err();
    assert!(error.contains("committed"));
    assert!(fixture.journal_exists());
    fixture.remove_marker_directory();
    assert_eq!(
        Gremlin::recover_checkpoint(store).unwrap(),
        CheckpointRecovery::Recovered
    );
    assert!(!FINISHED_SLOT.exists(store));
}

#[test]
fn predecessor_read_error_aborts_without_publication() {
    let fixture = seed();
    let store = fixture.store();
    let original = fixture.direct_checkpoint();
    fixture.obstruct_alias_with_directory();
    let error = resume(
        store,
        &materialize_history(store),
        &Map::new(),
        Some(b"successor"),
        &Map::new(),
    )
    .unwrap_err();
    assert!(error.contains("predecessor definition"));
    assert_eq!(fixture.direct_checkpoint(), original);
    assert!(!fixture.journal_exists());
    assert_eq!(fixture.revision_entries(), 1);
}

#[test]
fn uncommitted_new_journal_preserves_unrelated_definition_and_state() {
    let fixture = seed();
    let store = fixture.store();
    let current = fixture.direct_checkpoint();
    fixture.write_alias(b"unrelated snapshot");
    fixture.install_uncommitted_journal("{\"resume_publication_id\":\"unpublished\"}");
    assert_eq!(
        Gremlin::recover_checkpoint(store).unwrap(),
        CheckpointRecovery::Recovered
    );
    assert_eq!(fixture.direct_checkpoint(), current);
    assert_eq!(fixture.direct_alias(), b"unrelated snapshot");
}

#[test]
fn launch_initial_revision_and_invalid_revision_id() {
    let fixture = RecoveryFixture::new(b"{}");
    let store = fixture.store();
    initialize(store, b"initial").unwrap();
    assert_eq!(
        materialize_history(store)["definition_history"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(read_definition_archive(store, "../bad").is_err());
}

#[test]
fn readers_see_matching_definition_at_publication_boundaries() {
    let fixture = seed();
    let store = fixture.store();
    let guard = fixture.observe(|boundary, reader, alias| {
        let state = materialize_history(reader);
        let bytes = definition_bytes_from_store(reader).unwrap();
        assert_eq!(alias.direct_alias(), br#"{"model":"old"}"#);
        if boundary == Boundary::BeforeCommit {
            assert_eq!(state["status"], "paused");
            assert!(state["definition_revision"].is_string());
            assert_eq!(bytes, br#"{"model":"old"}"#);
        } else {
            assert_eq!(state["status"], "running");
            assert!(state["definition_revision"].is_string());
            assert_eq!(bytes, b"new snapshot");
        }
    });
    let result = resume(
        store,
        &materialize_history(store),
        json!({"status":"running"}).as_object().unwrap(),
        Some(b"new snapshot"),
        &Map::new(),
    );
    drop(guard);
    result.unwrap();
    assert_eq!(fixture.direct_alias(), b"new snapshot");
}

#[test]
fn alias_failure_is_committed_and_repaired_on_recovery() {
    let fixture = seed();
    let store = fixture.store();
    let guard = scoped_resume_write_failure(Some("alias"));
    let result = resume(
        store,
        &materialize_history(store),
        json!({"status":"running"}).as_object().unwrap(),
        Some(b"new snapshot"),
        &Map::new(),
    );
    drop(guard);
    result.unwrap();
    assert_eq!(materialize_history(store)["status"], "running");
    assert_eq!(fixture.direct_alias(), br#"{"model":"old"}"#);
    assert_eq!(
        Gremlin::recover_checkpoint(store).unwrap(),
        CheckpointRecovery::Recovered
    );
    assert_eq!(fixture.direct_alias(), b"new snapshot");
    assert_eq!(
        Gremlin::recover_checkpoint(store).unwrap(),
        CheckpointRecovery::Clean
    );
}

#[test]
fn committed_history_and_later_update_survive_cleanup_failures_on_restart() {
    for fault in ["journal-commit", "alias", "journal-removal"] {
        committed_history_and_later_update_survive_restart(fault);
    }
}

fn committed_history_and_later_update_survive_restart(fault: &'static str) {
    let fixture = seed();
    let store = fixture.store();
    initialize(store, b"revision A").unwrap();
    let predecessor = materialize_history(store)["definition_revision"].clone();
    fixture.write_marker(b"predecessor completion");
    let guard = scoped_resume_write_failure(Some(fault));
    let result = resume(
        store,
        &materialize_history(store),
        json!({"status":"running"}).as_object().unwrap(),
        Some(b"revision B"),
        &Map::new(),
    );
    drop(guard);
    if fault == "journal-commit" {
        let error = result.unwrap_err();
        assert!(error.contains("committed"), "{error}");
        assert!(error.contains("recover before retrying"), "{error}");
    } else {
        result.unwrap();
        assert!(!FINISHED_SLOT.exists(store));
        fixture.write_marker(b"fresh worker completion\n");
    }
    let committed = materialize_history(store);
    assert_ne!(committed["definition_revision"], predecessor);
    assert_eq!(fixture.journal_committed_value(), fault != "journal-commit");
    assert_eq!(
        fixture.direct_alias(),
        if fault == "journal-removal" {
            b"revision B"
        } else {
            b"revision A"
        }
    );
    let snapshot = store.read_checkpoint().unwrap();
    let mut state = snapshot.decode_object().unwrap();
    state.insert("cost".into(), json!(99));
    state.insert("stage".into(), json!("worker-progress"));
    assert_eq!(
        store
            .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&state).unwrap())
            .unwrap(),
        CheckpointWrite::Applied
    );
    let updated = fixture.direct_checkpoint();
    let fixture = fixture.restart();
    let reopened = fixture.store();
    assert_eq!(
        Gremlin::recover_checkpoint(reopened).unwrap(),
        CheckpointRecovery::Recovered
    );
    assert_eq!(fixture.direct_checkpoint(), updated);
    if fault != "journal-commit" {
        assert_eq!(fixture.direct_marker(), b"fresh worker completion\n");
    }
    let recovered = materialize_history(reopened);
    assert_eq!(
        recovered["definition_revision"],
        committed["definition_revision"]
    );
    assert_eq!(
        recovered["definition_history"],
        committed["definition_history"]
    );
    let history = recovered["definition_history"].as_array().unwrap();
    assert_eq!(history.last().unwrap()["predecessor"], predecessor);
    assert_eq!(recovered["cost"], 99);
    assert_eq!(recovered["stage"], "worker-progress");
    assert_eq!(fixture.direct_alias(), b"revision B");
    assert_eq!(
        Gremlin::recover_checkpoint(reopened).unwrap(),
        CheckpointRecovery::Clean
    );
}

#[test]
fn uncommitted_publication_id_does_not_match_worker_update() {
    let fixture = seed();
    let store = fixture.store();
    initialize(store, b"revision A").unwrap();
    let original = fixture.checkpoint_text();
    let mut target: Value = serde_json::from_str(&original).unwrap();
    target[PUBLICATION_ID] = json!("uncommitted-publication");
    fixture.install_uncommitted_journal(&target.to_string());
    let snapshot = store.read_checkpoint().unwrap();
    let mut state = snapshot.decode_object().unwrap();
    state.insert("cost".into(), json!(99));
    assert_eq!(
        store
            .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&state).unwrap())
            .unwrap(),
        CheckpointWrite::Applied
    );
    assert_eq!(
        Gremlin::recover_checkpoint(store).unwrap(),
        CheckpointRecovery::Recovered
    );
    assert_eq!(materialize_history(store)["cost"], 99);
    assert_eq!(
        materialize_history(store)[PUBLICATION_ID],
        serde_json::from_str::<Value>(&original).unwrap()[PUBLICATION_ID]
    );
    assert_eq!(
        Gremlin::recover_checkpoint(store).unwrap(),
        CheckpointRecovery::Clean
    );
}

#[test]
fn publication_merges_fields_with_and_without_snapshot() {
    for definition in [None, Some(br#"{"model":"new"}"#.as_slice())] {
        let fixture = seed();
        let store = fixture.store();
        resume(
            store,
            &materialize_history(store),
            json!({"status":"running"}).as_object().unwrap(),
            definition,
            &Map::new(),
        )
        .unwrap();
        assert_eq!(materialize_history(store)["cost"], 7);
        assert_eq!(materialize_history(store)["status"], "running");
        assert_eq!(
            Gremlin::recover_checkpoint(store).unwrap(),
            CheckpointRecovery::Clean
        );
    }
}

#[test]
fn publication_faults_restore_original_bytes() {
    for fault in ["snapshot", "metadata"] {
        let fixture = seed();
        let store = fixture.store();
        let state = fixture.direct_checkpoint();
        let definition = fixture.direct_alias();
        let guard = scoped_resume_write_failure(Some(fault));
        let result = resume(
            store,
            &materialize_history(store),
            json!({"status":"running"}).as_object().unwrap(),
            Some(br#"{"model":"new"}"#),
            &Map::new(),
        );
        drop(guard);
        assert!(result.is_err(), "{fault}");
        assert_eq!(fixture.direct_checkpoint(), state);
        assert_eq!(fixture.direct_alias(), definition);
        assert_eq!(
            Gremlin::recover_checkpoint(store).unwrap(),
            CheckpointRecovery::Clean
        );
    }
}

#[test]
fn generic_writes_ignore_resume_metadata_fault() {
    let fixture = seed();
    let store = fixture.store();
    let predecessor = store.read_checkpoint().unwrap();
    let mut checkpoint = predecessor.decode_object().unwrap();
    checkpoint.insert("cost".into(), json!(8));
    let fields = json!({"status":"running"}).as_object().unwrap().clone();
    let guard = scoped_resume_write_failure(Some("metadata"));
    let write = store.replace_checkpoint(
        predecessor.version(),
        &serde_json::to_vec(&checkpoint).unwrap(),
    );
    let atomic = fixture.atomic_checkpoint(&serde_json::to_vec(&checkpoint).unwrap());
    let publication = resume(
        store,
        &materialize_history(store),
        &fields,
        None,
        &Map::new(),
    );
    drop(guard);
    assert_eq!(write.unwrap(), CheckpointWrite::Applied);
    atomic.unwrap();
    assert!(publication
        .unwrap_err()
        .contains("injected resume metadata write failure"));
}
