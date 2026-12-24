use crate::executor::gremlin::{
    prepare_cursor_memory_boundary, prepare_disk_boundary, prepare_live_memory_boundary,
    BoundaryCursorCase,
};
use crate::executor::state::scoped_resume_write_failure;
use crate::executor::supervisor::{handle_resume, run_registry::RunRegistry};
use crate::test_support::with_sandbox;
use serde_json::json;
use std::sync::Arc;

#[test]
fn handle_resume_memory_invalid_profile_and_publication_failure_do_not_dispatch() {
    with_sandbox(None, |sandbox| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let scenario = prepare_live_memory_boundary(
                    &sandbox.join("project/.gremlins/boundary.gremlin.md"),
                );
                let id = scenario.id();
                let (shutdown, _receiver) = tokio::sync::watch::channel(false);
                let registry = Arc::new(RunRegistry::new(shutdown));
                for (model, fault, message) in [
                    ("profile/nonexistent-boundary-profile", None, "profile"),
                    (
                        "openai/true",
                        Some("snapshot"),
                        "failed to publish resume state",
                    ),
                    (
                        "openai/true",
                        Some("metadata"),
                        "failed to publish resume state",
                    ),
                    (
                        "openai/true",
                        Some("terminal-marker"),
                        "failed to publish resume state",
                    ),
                ] {
                    let reset = scoped_resume_write_failure(fault);
                    let response =
                        handle_resume(&json!({"id": id, "model": model}), &registry).await;
                    drop(reset);
                    assert_eq!(response["type"], "error", "{response}");
                    assert!(response.to_string().contains(message), "{response}");
                    assert!(
                        !registry.contains_run(id).await,
                        "failure dispatched a worker"
                    );
                    tokio::task::yield_now().await;
                    assert!(!registry.contains_run(id).await);
                    scenario.assert_rejected();
                }
            });
    });
}

#[test]
fn handle_resume_memory_missing_or_corrupt_cursor_does_not_dispatch() {
    with_sandbox(None, |sandbox| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for case in [
                    BoundaryCursorCase::Missing,
                    BoundaryCursorCase::UnknownAgent,
                    BoundaryCursorCase::WorkAsExec,
                ] {
                    let scenario = prepare_cursor_memory_boundary(
                        &sandbox.join("project/.gremlins/boundary.gremlin.md"),
                        case,
                    );
                    let id = scenario.id();
                    let (shutdown, _receiver) = tokio::sync::watch::channel(false);
                    let registry = Arc::new(RunRegistry::new(shutdown));
                    let response =
                        handle_resume(&json!({"id": id, "model": "openai/true"}), &registry).await;
                    assert_eq!(response["type"], "error", "{response}");
                    assert!(response.to_string().contains("cursor"), "{response}");
                    assert!(
                        !registry.contains_run(id).await,
                        "rejection dispatched a worker"
                    );
                    tokio::task::yield_now().await;
                    assert!(!registry.contains_run(id).await);
                    scenario.assert_rejected();
                }
            });
    });
}

#[test]
fn handle_resume_filesystem_postcommit_failures_do_not_dispatch() {
    with_sandbox(None, |sandbox| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for fault in [
                    "commit-sync",
                    "terminal-marker",
                    "terminal-marker-sync",
                    "journal-commit",
                ] {
                    let scenario = prepare_disk_boundary(
                        &sandbox.join("project/.gremlins/boundary.gremlin.md"),
                    );
                    let id = scenario.id();
                    let (shutdown, _receiver) = tokio::sync::watch::channel(false);
                    let registry = Arc::new(RunRegistry::new(shutdown));
                    let reset = scoped_resume_write_failure(Some(fault));
                    let response =
                        handle_resume(&json!({"id": id, "model": "openai/true"}), &registry).await;
                    drop(reset);
                    assert_eq!(response["type"], "error", "{response}");
                    let message = if fault == "commit-sync" {
                        "indeterminate"
                    } else {
                        "committed"
                    };
                    assert!(response.to_string().contains(message), "{response}");
                    scenario.assert_pending_journal();
                    assert!(
                        !registry.contains_run(id).await,
                        "failed publication dispatched a worker"
                    );
                    tokio::task::yield_now().await;
                    assert!(!registry.contains_run(id).await);
                    scenario.recover_and_assert_committed();
                    assert!(!registry.contains_run(id).await);
                }
            });
    });
}
