//! Durable execution progress and primitive publication share one state snapshot.
use super::*;
use crate::definition::ExecutorStage;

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

/// A fork owns its cursor, so a primitive only traverses enclosing sequences.
pub(crate) fn primitive_cursor_path(state: &dyn StateStore) -> Vec<String> {
    let mut frame = state.read_field("cursor").unwrap_or(Value::Null);
    let mut path = Vec::new();
    while let Some(child) = frame.get("child").cloned() {
        path.push("child".into());
        frame = child;
    }
    path
}

const OUTPUTS: &str = "published_outputs";

pub(super) fn merge_outputs(state: &Map<String, Value>, registry: &mut HashMap<String, String>) {
    if let Some(outputs) = state.get(OUTPUTS).and_then(Value::as_object) {
        for (key, value) in outputs {
            if let Some(path) = value.as_str() {
                registry.insert(key.clone(), path.to_owned());
            } else if value.is_null() {
                registry.remove(key);
            }
        }
    }
}

fn frame_mut<'a>(state: &'a mut Map<String, Value>, path: &[String]) -> Option<&'a mut Value> {
    let mut frame = state.get_mut("cursor")?;
    for key in path {
        frame = frame.get_mut(key)?;
    }
    Some(frame)
}

fn complete_frame(state: &mut Map<String, Value>, path: &[String]) {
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

pub(super) fn enter(
    store: &FileSystemStateStore,
    path: &[String],
    frame: Value,
) -> Result<(), StateError> {
    let sf = store.state_file();
    let _lock = acquire_lock(&sf)?;
    let mut state = read_json_map(&sf)?;
    if let Some((last, parent)) = path.split_last() {
        let parent = frame_mut(&mut state, parent)
            .and_then(Value::as_object_mut)
            .ok_or_else(|| StateError::Other("cursor parent is missing".into()))?;
        parent.insert(last.clone(), frame);
    } else {
        state.insert("cursor".into(), frame);
    }
    durable_replace(&sf, &serde_json::to_vec(&state)?)
}

pub(super) fn complete(store: &FileSystemStateStore, path: &[String]) -> Result<(), StateError> {
    let sf = store.state_file();
    let _lock = acquire_lock(&sf)?;
    let mut state = read_json_map(&sf)?;
    complete_frame(&mut state, path);
    durable_replace(&sf, &serde_json::to_vec(&state)?)
}

pub(super) async fn publish(
    store: &FileSystemStateStore,
    local: &dyn StateStore,
    cursor_path: &[String],
    cancellation: Option<CancellationToken>,
) -> Result<(), StateError> {
    // Resolve sources before taking locks. The checkout remains alive until this
    // operation returns; its files are private and cannot change concurrently.
    let mut outputs = Vec::new();
    for key in local.keys().await {
        // A scoped checkout enumerates permitted keys, including optional
        // outputs that were never produced. Only bindings are publishable.
        if !local.is_registered(&key).await {
            continue;
        }
        let source = local
            .data_uri(&key)
            .await
            .map_err(|e| StateError::Other(e.to_string()))?;
        outputs.push((key, source));
    }

    let root = store.root_dir().to_owned();
    let cursor_path = cursor_path.to_vec();
    tokio::task::spawn_blocking(move || {
        publish_sync(
            &FileSystemStateStore::from_path(root),
            outputs,
            &cursor_path,
            cancellation,
        )
    })
    .await
    .map_err(|error| StateError::Other(error.to_string()))?
}

fn check_cancel(cancellation: &Option<CancellationToken>) -> Result<(), StateError> {
    if cancellation
        .as_ref()
        .is_some_and(|token| token.is_cancelled())
    {
        return Err(StateError::Other("stage publication cancelled".into()));
    }
    Ok(())
}

fn publish_sync(
    store: &FileSystemStateStore,
    outputs: Vec<(String, String)>,
    cursor_path: &[String],
    cancellation: Option<CancellationToken>,
) -> Result<(), StateError> {
    check_cancel(&cancellation)?;
    std::fs::create_dir_all(store.artifact_dir())?;
    // Private, uniquely named files are never overwritten. Ordinary failures remove
    // this directory. Abrupt process termination can leave unreachable publication
    // directories; they are harmless orphans, not registry bindings.
    let staging = tempfile::Builder::new()
        .prefix("publication-")
        .tempdir_in(store.artifact_dir())?;
    let mut staged = Vec::new();
    for (index, (key, source)) in outputs.into_iter().enumerate() {
        check_cancel(&cancellation)?;
        let destination = if is_file_artifact(&source) {
            let path = staging.path().join(index.to_string());
            std::fs::copy(&source, &path)?;
            File::open(&path)?.sync_all()?;
            path.to_string_lossy().into_owned()
        } else {
            source.clone()
        };
        staged.push((key, source, destination));
    }
    File::open(staging.path())?.sync_all()?;
    File::open(store.artifact_dir())?.sync_all()?;
    // All registry writers take locks in this order, entirely off the runtime.
    let rp = store.registry_path();
    if let Some(parent) = rp.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let _registry_lock = acquire_lock(&rp)?;
    let sf = store.state_file();
    let _state_lock = acquire_lock(&sf)?;
    let mut state = read_json_map(&sf)?;
    let mut registry: HashMap<String, String> = match std::fs::read(&rp) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
        Err(error) => return Err(error.into()),
    };
    merge_outputs(&state, &mut registry);
    check_cancel(&cancellation)?;
    for (key, source, _) in &staged {
        if let Some(existing) = registry.get(key) {
            return Err(StateError::Other(
                DuplicateArtifact {
                    key: key.clone(),
                    existing: existing.clone(),
                    incoming: source.clone(),
                }
                .to_string(),
            ));
        }
    }
    let published = state
        .entry(OUTPUTS)
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| StateError::Other("invalid published output map".into()))?;
    for (key, _, destination) in staged {
        published.insert(key, Value::String(destination));
    }
    complete_frame(&mut state, cursor_path);
    let bytes = serde_json::to_vec(&state)?;
    check_cancel(&cancellation)?;
    let result = durable_replace(&sf, &bytes);
    // A directory fsync can fail after the snapshot rename. Retain any files
    // already reachable from that snapshot, even when reporting the error.
    if result.is_ok() || std::fs::read(&sf).is_ok_and(|current| current == bytes) {
        let _ = staging.keep();
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn store(root: &Path) -> FileSystemStateStore {
        std::fs::create_dir_all(root).unwrap();
        let store = FileSystemStateStore::from_path(root.to_owned());
        store.write_state(&Map::new()).unwrap();
        store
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
    async fn cancelled_empty_publication_preserves_cursor_after_lock_wait() {
        let temp = tempfile::tempdir().unwrap();
        let main = Arc::new(store(&temp.path().join("main")));
        let local = store(&temp.path().join("local"));
        main.cursor_enter(&[], json!({"type":"exec","done":false}))
            .unwrap();
        let before = main.state_tree();
        let lock = acquire_lock(&main.registry_path()).unwrap();
        let cancellation = crate::clients::CancelToken::new();
        let task = {
            let main = main.clone();
            let cancellation = cancellation.clone();
            tokio::spawn(async move {
                main.publish_stage_outputs_cancellable(&local, &[], Some(cancellation))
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
    async fn copy_failure_cleans_staged_files_and_preserves_snapshot() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        let local = store(&temp.path().join("local"));
        main.cursor_enter(&[], json!({"type":"exec","done":false}))
            .unwrap();
        local
            .commit(
                "artifact://missing",
                temp.path().join("absent").to_str().unwrap(),
            )
            .await
            .unwrap();
        let before = main.state_tree();
        assert!(main.publish_stage_outputs(&local, &[]).await.is_err());
        assert_eq!(main.state_tree(), before);
        assert_eq!(std::fs::read_dir(main.artifact_dir()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn duplicate_rejects_entire_publication_and_preserves_cursor() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        let local = store(&temp.path().join("local"));
        main.cursor_enter(&[], json!({"name":"leaf", "type":"exec", "done":false}))
            .unwrap();
        main.commit("artifact://duplicate", "https://old")
            .await
            .unwrap();
        local
            .commit("artifact://fresh", "https://fresh")
            .await
            .unwrap();
        local
            .commit("artifact://duplicate", "https://new")
            .await
            .unwrap();
        let before = main.state_tree();
        assert!(main.publish_stage_outputs(&local, &[]).await.is_err());
        assert!(!main.is_registered("artifact://fresh").await);
        assert_eq!(main.state_tree(), before);
    }

    #[tokio::test]
    async fn publication_ignores_permitted_but_unproduced_checkout_keys() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        main.cursor_enter(&[], json!({"name":"leaf", "type":"agent", "done":false}))
            .unwrap();
        let keys = vec!["artifact://produced".into(), "artifact://optional".into()];
        let checkout = main.checkout_registry(&keys).await.unwrap();
        checkout
            .store
            .write_into_registry(&Uri::parse(&keys[0]).unwrap(), "output")
            .await
            .unwrap();
        main.publish_stage_outputs(checkout.store.as_ref(), &[])
            .await
            .unwrap();
        assert_eq!(main.content(&keys[0], None).await.unwrap(), "output");
        assert!(!main.is_registered(&keys[1]).await);
        assert_eq!(main.state_tree()["cursor"]["done"], true);
    }

    #[tokio::test]
    async fn all_outputs_and_sequence_advance_share_a_snapshot() {
        let temp = tempfile::tempdir().unwrap();
        let main = store(&temp.path().join("main"));
        let local = store(&temp.path().join("local"));
        main.cursor_enter(
            &[],
            json!({"name":"repeat", "type":"sequence", "iteration":2,
            "child_index":1,"child":{"name":"leaf","type":"agent","done":false}}),
        )
        .unwrap();
        for key in ["artifact://one", "artifact://two"] {
            local
                .write_into_registry(&Uri::parse(key).unwrap(), key)
                .await
                .unwrap();
        }
        main.publish_stage_outputs(&local, &["child".into()])
            .await
            .unwrap();
        let snapshot = main.state_tree();
        assert_eq!(snapshot["cursor"]["child_index"], 2);
        assert_eq!(snapshot["cursor"]["iteration"], 2);
        assert!(snapshot["cursor"].get("child").is_none());
        assert_eq!(snapshot[OUTPUTS].as_object().unwrap().len(), 2);
        for key in ["artifact://one", "artifact://two"] {
            assert_eq!(main.content(key, None).await.unwrap(), key);
        }
        let reopened = FileSystemStateStore::from_path(main.root_dir().to_owned());
        assert_eq!(reopened.keys().await.len(), 2);
        let empty = store(&temp.path().join("empty"));
        main.publish_stage_outputs(&empty, &[]).await.unwrap();
        assert_eq!(main.state_tree()["cursor"]["done"], true);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn independent_branches_complete_without_lost_updates() {
        let temp = tempfile::tempdir().unwrap();
        let main = Arc::new(store(&temp.path().join("main")));
        main.cursor_enter(
            &[],
            json!({"name":"fanout","type":"parallel","branches":{
            "left":{"name":"left","type":"exec","done":false},
            "right":{"name":"right","type":"agent","done":false}}}),
        )
        .unwrap();
        let mut tasks = Vec::new();
        for name in ["left", "right"] {
            let local = store(&temp.path().join(name));
            local
                .commit(&format!("artifact://{name}"), &format!("https://{name}"))
                .await
                .unwrap();
            let main = main.clone();
            tasks.push(tokio::spawn(async move {
                main.publish_stage_outputs(&local, &["branches".into(), name.into()])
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
    }
}
