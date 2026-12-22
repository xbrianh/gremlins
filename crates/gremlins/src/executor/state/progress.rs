//! Durable execution progress and output publication share one state snapshot.
use super::bindings;
#[cfg(test)]
use super::contracts::StateStore;
use super::contracts::{CheckpointAppend, StateError};
use super::fields::now_stamp;
use super::projection;
use crate::definition::ExecutorStage;
use serde_json::{Map, Value};

/// Durable structural frame used to reconstruct ordinary resume dispatch.
pub(crate) fn cursor_frame(stage: &ExecutorStage) -> Value {
    let kind = match stage {
        ExecutorStage::Agent { .. } => "agent",
        ExecutorStage::Exec { .. } => "exec",
        ExecutorStage::Sequence(_) => "sequence",
        ExecutorStage::Parallel { .. } => "parallel",
        ExecutorStage::Done => "done",
    };
    let mut frame = serde_json::json!({"name": stage.name(), "type": kind, "done": false});
    match stage {
        ExecutorStage::Sequence(_) => {
            frame["child_index"] = 0.into();
            frame["iteration"] = 1.into();
        }
        ExecutorStage::Parallel { .. } => frame["branches"] = serde_json::json!({}),
        _ => {}
    }
    frame
}

pub(crate) fn sequence_cursor_path(depth: usize) -> Vec<String> {
    vec!["child".into(); depth]
}

pub(crate) fn branch_cursor_path(parent: &[String], name: &str) -> Vec<String> {
    let mut path = parent.to_vec();
    path.extend(["branches".into(), name.into()]);
    path
}

pub(crate) fn branch_cursor_frame(name: &str, cursor_run_id: Option<&Value>) -> Value {
    let mut frame = serde_json::json!({"name": name, "type": "branch", "done": false});
    if let Some(reference) = cursor_run_id {
        frame["cursor_run_id"] = reference.clone();
    }
    frame
}

fn frame_mut<'a>(state: &'a mut Map<String, Value>, path: &[String]) -> Option<&'a mut Value> {
    let mut frame = state.get_mut("cursor")?;
    for key in path {
        frame = frame.get_mut(key)?;
    }
    Some(frame)
}

/// History is an occurrence index, not a transition trace. Keep only the most
/// recent structural position for each named path within its enclosing repeat
/// occurrence. Publications remain ordered and immutable because rewinds need
/// their production positions and bindings. In particular, retries and repeated
/// cursor admission must not append identical full snapshots indefinitely.
fn compact_cursor(cursor: &Value) -> Value {
    let mut compact = Map::new();
    for key in [
        "name",
        "type",
        "iteration",
        "child_index",
        "done",
        "cursor_run_id",
    ] {
        if let Some(value) = cursor.get(key) {
            compact.insert(key.into(), value.clone());
        }
    }
    if let Some(child) = cursor.get("child") {
        compact.insert("child".into(), compact_cursor(child));
    }
    if let Some(branches) = cursor.get("branches").and_then(Value::as_object) {
        compact.insert(
            "branches".into(),
            branches
                .iter()
                .map(|(name, branch)| (name.clone(), compact_cursor(branch)))
                .collect::<Map<_, _>>()
                .into(),
        );
    }
    compact.into()
}

fn occurrence_key(cursor: &Value) -> Vec<(String, Option<u64>)> {
    let mut key = Vec::new();
    let mut frame = cursor;
    while let Some(name) = frame.get("name").and_then(Value::as_str) {
        // The leaf's own iteration is deliberately excluded: its latest
        // iteration supersedes earlier structural observations. Ancestor
        // iterations remain significant when selecting a nested occurrence.
        key.push((name.to_owned(), None));
        let Some(child) = frame.get("child") else {
            break;
        };
        key.last_mut().unwrap().1 = frame.get("iteration").and_then(Value::as_u64);
        frame = child;
    }
    key
}

fn progress_entry(state: &Map<String, Value>, outputs: Map<String, Value>) -> Value {
    let cursor = compact_cursor(state.get("cursor").unwrap_or(&Value::Null));
    serde_json::json!({"cursor": cursor, "outputs": outputs})
}

pub(super) fn apply_history_entry(
    state: &mut Map<String, Value>,
    entry: Value,
) -> Result<(), StateError> {
    let history = state
        .entry("progress_history")
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or_else(|| StateError::Other("invalid progress history".into()))?;
    let key = occurrence_key(&entry["cursor"]);
    if entry["outputs"].as_object().is_some_and(Map::is_empty) {
        history.retain(|previous| {
            !previous
                .get("outputs")
                .and_then(Value::as_object)
                .is_some_and(Map::is_empty)
                || occurrence_key(&previous["cursor"]) != key
        });
    }
    history.push(entry);
    Ok(())
}

fn stage_path(state: &Map<String, Value>) -> Option<Value> {
    projection::borrowed_field(state, "model_stage_path")
}

fn update_stage_timestamp(state: &mut Map<String, Value>, previous: Option<Value>) {
    if stage_path(state) != previous {
        state.insert("stage_updated_at".into(), now_stamp().into());
    }
}

fn complete_frame(state: &mut Map<String, Value>, path: &[String]) {
    let previous = stage_path(state);
    advance_frame(state, path);
    update_stage_timestamp(state, previous);
}

fn advance_frame(state: &mut Map<String, Value>, path: &[String]) {
    let Some((last, parent_path)) = path.split_last() else {
        if let Some(frame) = frame_mut(state, &[]).and_then(Value::as_object_mut) {
            frame.insert("done".into(), Value::Bool(true));
            frame.remove("child");
        }
        return;
    };
    let sequence_child = last == "child"
        && frame_mut(state, parent_path)
            .and_then(|parent| parent.get("type"))
            .and_then(Value::as_str)
            == Some("sequence");
    if sequence_child {
        if let Some(parent) = frame_mut(state, parent_path).and_then(Value::as_object_mut) {
            let index = parent
                .get("child_index")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            parent.insert("child_index".into(), Value::from(index + 1));
            parent.remove("child");
        }
    } else if let Some(frame) = frame_mut(state, path).and_then(Value::as_object_mut) {
        frame.insert("done".into(), Value::Bool(true));
    }
}

/// Plan an entry without performing I/O or materializing history.
/// The history entry records the resulting cursor, including the entered frame.
pub(in crate::executor) fn plan_entry(
    state: &mut Map<String, Value>,
    path: &[String],
    frame: Value,
) -> Result<CheckpointAppend, StateError> {
    let previous = stage_path(state);
    if let Some((last, parent)) = path.split_last() {
        let parent = frame_mut(state, parent)
            .and_then(Value::as_object_mut)
            .ok_or_else(|| StateError::Other("cursor parent is missing".into()))?;
        parent.insert(last.clone(), frame);
    } else {
        state.insert("cursor".into(), frame);
    }
    update_stage_timestamp(state, previous);
    let entry = progress_entry(state, Map::new());
    super::history::prepare(state, &entry)
}

/// Seed a fixture through the same checked entry publication used by workers.
#[cfg(test)]
pub(in crate::executor) fn commit_entry(
    store: &dyn StateStore,
    path: &[String],
    frame: Value,
) -> Result<(), StateError> {
    let snapshot = store.read_checkpoint()?;
    let mut state = snapshot.decode_object()?;
    let append = plan_entry(&mut state, path, frame)?;
    assert!(matches!(
        store.replace_checkpoint_with_append(
            snapshot.version(),
            &serde_json::to_vec(&state)?,
            &append,
        )?,
        super::contracts::CheckpointWrite::Applied
    ));
    Ok(())
}

/// Plan a completion without performing I/O or materializing history.
/// The history entry records the cursor before its completion transition.
pub(in crate::executor) fn plan_completion(
    state: &mut Map<String, Value>,
    path: &[String],
    outputs: Map<String, Value>,
) -> Result<CheckpointAppend, StateError> {
    let entry = progress_entry(state, outputs);
    let append = super::history::prepare(state, &entry)?;
    complete_frame(state, path);
    Ok(append)
}

/// A retry may merge unrelated state changes, but never a new cursor occurrence.
pub(in crate::executor) fn same_cursor_occurrence_guard(
    first: &Map<String, Value>,
    current: &Map<String, Value>,
    path: &[String],
) -> bool {
    if first.get("id") != current.get("id") || first.get("attempt") != current.get("attempt") {
        return false;
    }
    same_cursor_occurrence(first.get("cursor"), current.get("cursor"), path)
}

fn same_cursor_occurrence(first: Option<&Value>, current: Option<&Value>, path: &[String]) -> bool {
    let Some((key, rest)) = path.split_first() else {
        // Option equality deliberately distinguishes an absent target from null.
        return first == current;
    };
    let (Some(Value::Object(first)), Some(Value::Object(current))) = (first, current) else {
        return first == current;
    };
    if first
        .iter()
        .filter(|(name, _)| *name != key && name.as_str() != "branches")
        .ne(current
            .iter()
            .filter(|(name, _)| *name != key && name.as_str() != "branches"))
    {
        return false;
    }
    if key == "branches" {
        let Some((branch, rest)) = rest.split_first() else {
            return first.get(key) == current.get(key);
        };
        match (first.get(key), current.get(key)) {
            (Some(Value::Object(first)), Some(Value::Object(current))) => {
                same_cursor_occurrence(first.get(branch), current.get(branch), rest)
            }
            (first, current) => first == current,
        }
    } else {
        same_cursor_occurrence(first.get(key), current.get(key), rest)
    }
}

/// Combine accepted bindings and completion into one encoded checkpoint candidate.
pub(in crate::executor) fn plan_publication(
    mut state: Map<String, Value>,
    registry: std::collections::HashMap<String, String>,
    targets: Vec<(String, Option<String>, String, String)>,
    path: &[String],
) -> Result<(CheckpointAppend, Vec<u8>), StateError> {
    let outputs = bindings::plan_publication(&mut state, registry, targets)?;
    let append = plan_completion(&mut state, path, outputs)?;
    Ok((append, serde_json::to_vec(&state)?))
}

#[cfg(test)]
mod tests {
    use super::super::bindings::OUTPUTS;
    use super::super::contracts::live_test_lease;
    use super::super::durable::acquire_lock;
    use super::super::filesystem::FileSystemStateStore;
    use super::*;
    use crate::artifacts::uri::Uri;
    use crate::executor::checkout::Checkout;
    use crate::executor::gremlin::{publish_outputs, publish_sync, PublicationBatch};
    use serde_json::json;
    use std::path::Path;
    use std::sync::Arc;

    fn store(root: &Path) -> FileSystemStateStore {
        std::fs::create_dir_all(root).unwrap();
        let store = FileSystemStateStore::from_path(root.to_owned());
        store.write_state(&Map::new()).unwrap();
        store
    }

    fn commit_completion(store: &dyn StateStore, path: &[String]) -> Result<(), StateError> {
        let snapshot = store.read_checkpoint()?;
        let mut state = snapshot.decode_object()?;
        let append = plan_completion(&mut state, path, Map::new())?;
        assert!(matches!(
            store.replace_checkpoint_with_append(
                snapshot.version(),
                &serde_json::to_vec(&state)?,
                &append,
            )?,
            super::super::contracts::CheckpointWrite::Applied
        ));
        Ok(())
    }

    #[test]
    fn cursor_stage_changes_persist_timestamps() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(temp.path());
        commit_entry(
            &main,
            &[],
            json!({"name":"pipeline","type":"sequence","done":false}),
        )
        .unwrap();
        assert!(!main.state_tree()["stage_updated_at"]
            .as_str()
            .unwrap()
            .is_empty());

        let child_path = ["child".into()];
        let child = json!({"name":"work","type":"exec","done":false});
        let mut snapshot = main.state_tree();
        snapshot.insert("stage_updated_at".into(), json!("previous"));
        main.write_state(&snapshot).unwrap();
        commit_entry(&main, &child_path, child.clone()).unwrap();
        let reopened = FileSystemStateStore::from_path(main.root_dir().to_owned());
        let timestamp = reopened.state_tree()["stage_updated_at"].clone();
        assert_ne!(timestamp, "previous");
        assert!(!timestamp.as_str().unwrap().is_empty());

        let mut snapshot = main.state_tree();
        snapshot.insert("stage_updated_at".into(), json!("unchanged"));
        main.write_state(&snapshot).unwrap();
        commit_entry(&main, &child_path, child).unwrap();
        assert_eq!(main.state_tree()["stage_updated_at"], "unchanged");
        commit_completion(&main, &child_path).unwrap();
        assert_ne!(reopened.state_tree()["stage_updated_at"], "unchanged");

        let mut snapshot = main.state_tree();
        snapshot.insert("stage_updated_at".into(), json!("completed"));
        main.write_state(&snapshot).unwrap();
        commit_completion(&main, &[]).unwrap();
        assert_eq!(reopened.state_tree()["stage_updated_at"], "completed");
    }

    #[test]
    fn history_retains_completed_nested_iteration_and_repeat_enters() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(temp.path());
        let prior = json!({"cursor":{"name":"prior"},"outputs":{}});
        let mut state = Map::new();
        state.insert("progress_history".into(), json!([prior.clone()]));
        main.write_state(&state).unwrap();
        let root = json!({"name":"outer","type":"sequence","iteration":3,
            "child_index":0,"scope":"outer~3","child":{
                "name":"inner","type":"sequence","iteration":7,
                "child_index":2,"scope":"outer~3/inner~7","done":false}});
        commit_entry(&main, &[], root.clone()).unwrap();
        let mut updated = root["child"].clone();
        updated["iteration"] = json!(8);
        updated["scope"] = json!("outer~3/inner~8");
        commit_entry(&main, &["child".into()], updated.clone()).unwrap();
        commit_entry(&main, &["child".into()], updated).unwrap();
        let before_complete = main.state_tree()["cursor"].clone();
        commit_completion(&main, &["child".into()]).unwrap();
        commit_completion(&main, &[]).unwrap();

        let reopened = FileSystemStateStore::from_path(main.root_dir().to_owned());
        let snapshot = reopened.state_tree();
        let history = snapshot["progress_history"].as_array().unwrap();
        assert_eq!(history.len(), 3);
        assert_eq!(history[0], prior);
        assert_eq!(history[1]["cursor"], compact_cursor(&before_complete));
        assert_eq!(history[1]["cursor"]["child"]["iteration"], 8);
        assert!(history[1]["cursor"]["child"].get("scope").is_none());
        assert_eq!(history[2]["cursor"]["iteration"], 3);
        assert!(history.iter().all(|entry| entry["outputs"] == json!({})));
        assert_eq!(snapshot["cursor"]["done"], true);
        assert!(snapshot["cursor"].get("child").is_none());
    }

    #[test]
    fn repeated_admission_has_bounded_structural_history() {
        let mut state = Map::new();
        for iteration in 1..=1000 {
            state.insert(
                "cursor".into(),
                json!({"name":"loop","type":"sequence",
                "iteration":iteration,"child_index":0}),
            );
            let entry = json!({"cursor": state["cursor"], "outputs": {}});
            apply_history_entry(&mut state, entry.clone()).unwrap();
            apply_history_entry(&mut state, entry).unwrap();
        }
        let history = state["progress_history"].as_array().unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0]["cursor"]["iteration"], 1000);
    }

    #[test]
    fn branch_named_child_is_not_a_sequence_slot() {
        let mut state = json!({"cursor":{"type":"parallel","branches":{
            "child":{"type":"exec","done":false}
        }}})
        .as_object()
        .unwrap()
        .clone();
        complete_frame(&mut state, &["branches".into(), "child".into()]);
        assert_eq!(state["cursor"]["branches"]["child"]["done"], true);
        assert!(state["cursor"]["branches"].get("child_index").is_none());
    }

    #[tokio::test]
    async fn branch_publication_handles_primary_and_alias_collisions_and_is_idempotent() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        let local = store(&temp.path().join("local"));
        let path = vec!["branches".into(), "child".into()];
        commit_entry(
            &main,
            &[],
            json!({"type":"parallel","branches":{
                "child":{"type":"branch","done":false}
            }}),
        )
        .unwrap();
        main.commit("artifact://existing", "https://old-alias")
            .await
            .unwrap();
        main.commit("artifact://child/skipped", "https://old-primary")
            .await
            .unwrap();
        let mut outputs = Vec::new();
        for key in ["fresh", "existing", "skipped"] {
            local
                .write_bound_bytes(
                    &Uri::parse(&format!("artifact://{key}")).unwrap(),
                    key.as_bytes(),
                )
                .await
                .unwrap();
            let key = format!("artifact://{key}");
            let source = local.data_uri(&key).await.unwrap();
            let primary = match key.as_str() {
                "artifact://fresh" => "artifact://selected/result",
                "artifact://existing" => "artifact://child/existing",
                "artifact://skipped" => "artifact://child/skipped",
                _ => unreachable!(),
            };
            outputs.push((primary.to_owned(), key, source));
        }
        publish_outputs(&main, PublicationBatch::Branch(outputs), &path, None)
            .await
            .unwrap();
        let snapshot = main.state_tree();
        assert_eq!(snapshot["cursor"]["branches"]["child"]["done"], true);
        assert_eq!(snapshot[OUTPUTS].as_object().unwrap().len(), 3);
        let history = snapshot["progress_history"].as_array().unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[1]["outputs"], snapshot[OUTPUTS]);
        assert_eq!(history[1]["cursor"]["branches"]["child"]["done"], false);
        assert!(history[1]["outputs"].get("artifact://skipped").is_none());
        assert!(history[1]["outputs"]
            .get("artifact://child/skipped")
            .is_none());
        assert_eq!(
            super::super::contracts::ArtifactRead::content(&main, "artifact://fresh", None)
                .await
                .unwrap(),
            "fresh"
        );
        assert_eq!(
            super::super::contracts::ArtifactRead::content(
                &main,
                "artifact://selected/result",
                None
            )
            .await
            .unwrap(),
            "fresh"
        );
        assert_eq!(
            main.data_uri("artifact://existing").await.unwrap(),
            "https://old-alias"
        );
        assert_eq!(
            super::super::contracts::ArtifactRead::content(
                &main,
                "artifact://child/existing",
                None
            )
            .await
            .unwrap(),
            "existing"
        );
        assert!(main.data_uri("artifact://skipped").await.is_err());
        assert_eq!(
            main.data_uri("artifact://child/skipped").await.unwrap(),
            "https://old-primary"
        );
        std::fs::remove_dir_all(local.root_dir()).unwrap();
        publish_outputs(&main, PublicationBatch::Branch(vec![]), &path, None)
            .await
            .unwrap();
        assert_eq!(main.state_tree(), snapshot);
        let reopened = FileSystemStateStore::from_path(main.root_dir().to_owned());
        assert_eq!(
            super::super::contracts::ArtifactRead::content(
                &reopened,
                "artifact://selected/result",
                None
            )
            .await
            .unwrap(),
            "fresh"
        );
    }

    #[test]
    fn staging_precedes_locks_and_commit_rechecks_collisions_and_done() {
        for (branch, done) in [(false, false), (true, false), (true, true)] {
            let temp = tempfile::tempdir().unwrap();
            let main = store(&temp.path().join("main"));
            commit_entry(&main, &[], json!({"type":"branch","done":false})).unwrap();
            let source = temp.path().join("source");
            std::fs::write(&source, "staged output").unwrap();
            let lock = acquire_lock(&main.registry_path()).unwrap();
            let root = main.root_dir().to_owned();
            let worker = std::thread::spawn(move || {
                let (lease, _owner) = live_test_lease();
                let source = source.to_string_lossy().into_owned();
                let outputs = if branch {
                    PublicationBatch::Branch(vec![(
                        "artifact://branch/key".into(),
                        "artifact://key".into(),
                        source,
                    )])
                } else {
                    PublicationBatch::ResolvedPrimitive(vec![("artifact://key".into(), source)])
                };
                publish_sync(
                    &lease,
                    &FileSystemStateStore::from_path(root),
                    outputs,
                    &[],
                    None,
                )
            });
            // Holding the registry lock must not prevent artifact staging.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let staged = std::fs::read_dir(main.artifact_dir())
                    .into_iter()
                    .flatten()
                    .filter_map(Result::ok)
                    .any(|entry| {
                        std::fs::read(entry.path().join("0"))
                            .is_ok_and(|bytes| bytes == b"staged output")
                    });
                if staged {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "staging waited for registry lock"
                );
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            if done {
                commit_entry(&main, &[], json!({"type":"branch","done":true})).unwrap();
            } else {
                let key = if branch {
                    "artifact://branch/key"
                } else {
                    "artifact://key"
                };
                // Simulate a registry writer committing while staging was in flight.
                std::fs::write(
                    main.registry_path(),
                    serde_json::to_vec(&json!({key: "https://winner"})).unwrap(),
                )
                .unwrap();
            }
            let before = main.state_tree();
            drop(lock);
            let result = worker.join().unwrap();
            if !branch {
                assert!(result.is_err());
                assert_eq!(main.state_tree(), before);
            } else {
                result.unwrap();
                let snapshot = main.state_tree();
                assert_eq!(snapshot["cursor"]["done"], true);
                assert!(snapshot
                    .get(OUTPUTS)
                    .is_none_or(|outputs| outputs.as_object().unwrap().is_empty()));
            }
        }
    }

    #[tokio::test]
    async fn branch_copy_failure_preserves_outputs_and_completion() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        commit_entry(&main, &[], json!({"type":"branch","done":false})).unwrap();
        let before = main.state_tree();
        assert!(publish_outputs(
            &main,
            PublicationBatch::Branch(vec![(
                "artifact://branch/missing".into(),
                "artifact://missing".into(),
                temp.path().join("absent").to_str().unwrap().to_owned(),
            )]),
            &[],
            None
        )
        .await
        .is_err());
        assert_eq!(main.state_tree(), before);
        assert!(main.keys().await.is_empty());
    }

    #[tokio::test]
    async fn dropped_registry_write_is_drained_without_committing() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(temp.path());
        let lock = acquire_lock(&main.registry_path()).unwrap();
        let mut write = Box::pin(main.commit("artifact://key", "https://output"));
        assert!(futures::poll!(&mut write).is_pending());
        let mut drain = Box::pin(main.drain_writers());
        assert!(futures::poll!(&mut drain).is_pending());
        drop(write);
        drop(lock);
        drain.await;
        assert!(main.data_uri("artifact://key").await.is_err());
    }

    #[tokio::test]
    async fn cancelled_empty_publication_preserves_cursor_after_lock_wait() {
        let temp = tempfile::tempdir().unwrap();
        let main = Arc::new(store(&temp.path().join("main")));
        commit_entry(main.as_ref(), &[], json!({"type":"exec","done":false})).unwrap();
        let before = main.state_tree();
        let lock = acquire_lock(&main.registry_path()).unwrap();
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
        // The single runtime thread must remain free while publication waits.
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        cancellation.cancel();
        drop(lock);
        assert!(task.await.unwrap().is_err());
        assert_eq!(main.state_tree(), before);
        assert_eq!(std::fs::read_dir(main.artifact_dir()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn renamed_checkpoint_retains_payload_when_checkpoint_cannot_be_read() {
        use super::super::durable::{with_replace_probe, ReplaceFault};

        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        commit_entry(&main, &[], json!({"type":"exec","done":false})).unwrap();
        let source = temp.path().join("source");
        std::fs::write(&source, "published bytes").unwrap();
        let checkpoint = main.state_file();
        let moved = temp.path().join("renamed-checkpoint");
        let (lease, _owner) = live_test_lease();
        let result = with_replace_probe(
            Box::new({
                let checkpoint = checkpoint.clone();
                let moved = moved.clone();
                move |path, point| {
                    if path == checkpoint && point == ReplaceFault::BeforeDirectorySync {
                        std::fs::rename(path, &moved)?;
                        return Err(StateError::Other(
                            "checkpoint unavailable after rename".into(),
                        ));
                    }
                    Ok(())
                }
            }),
            || {
                publish_sync(
                    &lease,
                    &main,
                    PublicationBatch::ResolvedPrimitive(vec![(
                        "artifact://result".into(),
                        source.to_string_lossy().into_owned(),
                    )]),
                    &[],
                    None,
                )
            },
        );
        assert!(result.is_err());
        std::fs::rename(moved, checkpoint).unwrap();
        assert_eq!(
            super::super::contracts::ArtifactRead::content(&main, "artifact://result", None)
                .await
                .unwrap(),
            "published bytes"
        );
    }

    #[tokio::test]
    async fn copy_failure_cleans_staged_files_and_preserves_snapshot() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        commit_entry(&main, &[], json!({"type":"exec","done":false})).unwrap();
        let before = main.state_tree();
        assert!(publish_outputs(
            &main,
            PublicationBatch::ResolvedPrimitive(vec![(
                "artifact://missing".into(),
                temp.path().join("absent").to_str().unwrap().to_owned(),
            )]),
            &[],
            None
        )
        .await
        .is_err());
        assert_eq!(main.state_tree(), before);
        assert_eq!(std::fs::read_dir(main.artifact_dir()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn duplicate_rejects_entire_publication_and_preserves_cursor() {
        for memory in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let main: Box<dyn StateStore> = if memory {
                Box::new(super::super::memory_store::MemoryStore::default())
            } else {
                Box::new(store(&temp.path().join("main")))
            };
            commit_entry(
                main.as_ref(),
                &[],
                json!({"name":"leaf", "type":"exec", "done":false}),
            )
            .unwrap();
            main.commit("artifact://duplicate", "https://old")
                .await
                .unwrap();
            let before = main.state_tree();
            assert!(publish_outputs(
                main.as_ref(),
                PublicationBatch::ResolvedPrimitive(vec![
                    ("artifact://fresh".into(), "https://fresh".into()),
                    ("artifact://duplicate".into(), "https://new".into()),
                ]),
                &[],
                None
            )
            .await
            .is_err());
            assert!(main.data_uri("artifact://fresh").await.is_err());
            assert_eq!(main.state_tree(), before);
        }
    }

    #[tokio::test]
    async fn input_only_checkout_advances_without_republishing_input() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        let input = "artifact://plan.md";
        let original = main
            .write_bound_bytes(&Uri::parse(input).unwrap(), b"plan")
            .await
            .unwrap();
        commit_entry(
            &main,
            &[],
            json!({"name":"read", "type":"exec", "done":false}),
        )
        .unwrap();
        let checkout = Checkout::new(&main, &[input.into()]).await.unwrap();
        assert_eq!(
            super::super::contracts::ArtifactRead::content(&checkout, input, None)
                .await
                .unwrap(),
            "plan"
        );
        publish_outputs(
            &main,
            PublicationBatch::Primitive(vec![], checkout),
            &[],
            None,
        )
        .await
        .unwrap();
        let snapshot = main.state_tree();
        assert_eq!(snapshot["cursor"]["done"], true);
        assert_eq!(snapshot[OUTPUTS], json!({}));
        assert_eq!(main.data_uri(input).await.unwrap(), original);
    }

    #[tokio::test]
    async fn publication_ignores_permitted_but_unproduced_checkout_keys() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        commit_entry(
            &main,
            &[],
            json!({"name":"leaf", "type":"agent", "done":false}),
        )
        .unwrap();
        let keys = vec!["artifact://produced".into(), "artifact://optional".into()];
        let mut checkout = Checkout::new(&main, &keys).await.unwrap();
        assert!(checkout.keys().await.is_empty());
        let path = checkout
            .path_for_uri(&Uri::parse(&keys[0]).unwrap())
            .await
            .unwrap();
        std::fs::write(&path, b"output").unwrap();
        checkout.commit(&keys[0], &path).await.unwrap();
        assert_eq!(checkout.keys().await, keys[..1]);
        let outputs = vec![(
            keys[0].clone(),
            super::super::contracts::ArtifactRead::data_uri(&checkout, &keys[0])
                .await
                .unwrap(),
        )];
        publish_outputs(
            &main,
            PublicationBatch::Primitive(outputs, checkout),
            &[],
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            super::super::contracts::ArtifactRead::content(&main, &keys[0], None)
                .await
                .unwrap(),
            "output"
        );
        assert!(main.data_uri(&keys[1]).await.is_err());
        assert_eq!(main.state_tree()["cursor"]["done"], true);
    }

    #[tokio::test]
    async fn all_outputs_and_sequence_advance_share_a_snapshot() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        let local = store(&temp.path().join("local"));
        commit_entry(
            &main,
            &[],
            json!({"name":"repeat", "type":"sequence", "iteration":2,
            "child_index":1,"child":{"name":"leaf","type":"agent","done":false}}),
        )
        .unwrap();
        let mut outputs = Vec::new();
        for key in ["artifact://one", "artifact://two"] {
            local
                .write_bound_bytes(&Uri::parse(key).unwrap(), key.as_bytes())
                .await
                .unwrap();
            outputs.push((key.to_owned(), local.data_uri(key).await.unwrap()));
        }
        let publishing_cursor = main.state_tree()["cursor"].clone();
        publish_outputs(
            &main,
            PublicationBatch::ResolvedPrimitive(outputs),
            &["child".into()],
            None,
        )
        .await
        .unwrap();
        let snapshot = main.state_tree();
        assert_eq!(snapshot["cursor"]["child_index"], 2);
        assert_eq!(snapshot["cursor"]["iteration"], 2);
        assert!(snapshot["cursor"].get("child").is_none());
        assert_eq!(snapshot[OUTPUTS].as_object().unwrap().len(), 2);
        let history = snapshot["progress_history"].as_array().unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[1]["cursor"], compact_cursor(&publishing_cursor));
        assert_eq!(history[1]["outputs"], snapshot[OUTPUTS]);
        for key in ["artifact://one", "artifact://two"] {
            let destination = history[1]["outputs"][key].as_str().unwrap();
            assert_eq!(destination, main.data_uri(key).await.unwrap());
            assert_eq!(std::fs::read_to_string(destination).unwrap(), key);
        }
        for key in ["artifact://one", "artifact://two"] {
            assert_eq!(
                super::super::contracts::ArtifactRead::content(&main, key, None)
                    .await
                    .unwrap(),
                key
            );
        }
        let reopened = FileSystemStateStore::from_path(main.root_dir().to_owned());
        assert_eq!(reopened.keys().await.len(), 2);
        assert_eq!(reopened.state_tree(), snapshot);
        publish_outputs(
            &main,
            PublicationBatch::ResolvedPrimitive(vec![]),
            &[],
            None,
        )
        .await
        .unwrap();
        let completed = main.state_tree();
        assert_eq!(completed["cursor"]["done"], true);
        assert_eq!(
            completed["progress_history"][2]["cursor"],
            compact_cursor(&snapshot["cursor"])
        );
        assert_eq!(completed["progress_history"][2]["outputs"], json!({}));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn independent_branches_complete_without_lost_updates() {
        for memory in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let main: Arc<dyn StateStore> = if memory {
                Arc::new(super::super::memory_store::MemoryStore::default())
            } else {
                Arc::new(store(&temp.path().join("main")))
            };
            commit_entry(
                main.as_ref(),
                &[],
                json!({"name":"fanout","type":"parallel","branches":{
            "left":{"name":"left","type":"exec","done":false},
            "right":{"name":"right","type":"agent","done":false}}}),
            )
            .unwrap();
            let mut tasks = Vec::new();
            for name in ["left", "right"] {
                let main = main.clone();
                tasks.push(tokio::spawn(async move {
                    publish_outputs(
                        main.as_ref(),
                        PublicationBatch::ResolvedPrimitive(vec![(
                            format!("artifact://{name}"),
                            format!("https://{name}"),
                        )]),
                        &["branches".into(), name.into()],
                        None,
                    )
                    .await
                    .unwrap();
                }));
            }
            for task in tasks {
                task.await.unwrap();
            }
            let snapshot = main.state_tree();
            assert_eq!(snapshot["cursor"]["branches"]["left"]["done"], true);
            assert_eq!(snapshot["cursor"]["branches"]["right"]["done"], true);
            assert_eq!(main.keys().await.len(), 2);

            let history = snapshot["progress_history"].as_array().unwrap();
            for name in ["left", "right"] {
                assert!(history
                    .iter()
                    .any(|entry| entry["outputs"].get(format!("artifact://{name}")).is_some()));
            }
        }
    }
    #[tokio::test]
    async fn memory_branch_retains_binary_payload_and_empty_retry_is_unchanged() {
        let main = super::super::memory_store::MemoryStore::default();
        commit_entry(
            &main,
            &[],
            json!({"name":"binary","type":"branch","done":false}),
        )
        .unwrap();
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("binary");
        std::fs::write(&source, [0x00, 0xFF, 0x41, 0x25]).unwrap();
        publish_outputs(
            &main,
            PublicationBatch::Branch(vec![(
                "artifact://binary/result".into(),
                "artifact://result".into(),
                source.to_string_lossy().into_owned(),
            )]),
            &[],
            None,
        )
        .await
        .unwrap();
        std::fs::remove_file(source).unwrap();
        let expected = "data:application/octet-stream,%00%FF%41%25";
        assert_eq!(
            main.data_uri("artifact://binary/result").await.unwrap(),
            expected
        );
        assert_eq!(main.data_uri("artifact://result").await.unwrap(), expected);
        for key in ["artifact://binary/result", "artifact://result"] {
            assert!(
                super::super::contracts::ArtifactRead::content(&main, key, None)
                    .await
                    .is_err()
            );
            assert_eq!(
                main.read_bound_bytes(key).await.unwrap(),
                [0x00, 0xFF, 0x41, 0x25]
            );
        }
        let before = main.read_checkpoint().unwrap();
        publish_outputs(&main, PublicationBatch::Branch(vec![]), &[], None)
            .await
            .unwrap();
        assert_eq!(main.read_checkpoint().unwrap().bytes(), before.bytes());
        assert_eq!(
            main.state_tree()["progress_history"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
    }
}
