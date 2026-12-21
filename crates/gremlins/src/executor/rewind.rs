//! Structural rewind planning against the persisted, hermetic stage tree.
use std::collections::HashSet;

use serde_json::{json, Map, Value};

use super::state::contracts::StateStore;
use super::state::FileSystemStateStore;
use crate::stage_spec::node::StageSpec;

pub(crate) struct RewindPlan {
    pub cursor: Value,
    pub keys: Vec<String>,
    pub history: Value,
}

fn children(stage: &StageSpec) -> &[StageSpec] {
    match stage {
        StageSpec::Sequence { body, .. } | StageSpec::Parallel { body, .. } => body,
        _ => &[],
    }
}

fn resolve<'a>(stages: &'a [StageSpec], path: &[&str]) -> Result<Vec<&'a StageSpec>, String> {
    let (name, rest) = path.split_first().ok_or("empty rewind path")?;
    let stage = stages
        .iter()
        .find(|s| s.name() == *name)
        .ok_or_else(|| format!("unknown rewind stage path component {name:?}"))?;
    let mut result = vec![stage];
    if !rest.is_empty() {
        result.extend(resolve(children(stage), rest)?);
    }
    Ok(result)
}

fn snapshots(state: &Map<String, Value>) -> Vec<&Value> {
    let mut result: Vec<_> = state
        .get("progress_history")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.get("cursor"))
        .collect();
    if let Some(cursor) = state.get("cursor") {
        result.push(cursor);
    }
    result
}

fn matching_frame<'a>(root: &'a Value, ancestors: &[(&str, u64)], name: &str) -> Option<&'a Value> {
    let mut frame = root;
    for (ancestor, iteration) in ancestors {
        if frame["name"].as_str() != Some(*ancestor)
            || frame["iteration"].as_u64() != Some(*iteration)
        {
            return None;
        }
        frame = frame.get("child")?;
    }
    (frame["name"].as_str() == Some(name)).then_some(frame)
}

fn latest_frame<'a>(
    state: &'a Map<String, Value>,
    ancestors: &[(&str, u64)],
    name: &str,
) -> Option<&'a Value> {
    snapshots(state)
        .into_iter()
        .rev()
        .find_map(|root| matching_frame(root, ancestors, name))
}

/// True only for structurally earlier work. Parallel branches are unordered:
/// imports from a rewound group must be republished by the new children.
fn before(stages: &[StageSpec], event: &Value, target: &Value) -> bool {
    let position = |name: &Value| stages.iter().position(|s| Some(s.name()) == name.as_str());
    let (Some(left), Some(right)) = (position(&event["name"]), position(&target["name"])) else {
        return false;
    };
    if left != right {
        return left < right;
    }
    let StageSpec::Sequence { body, .. } = &stages[right] else {
        return false;
    };
    let (Some(a), Some(b)) = (event["iteration"].as_u64(), target["iteration"].as_u64()) else {
        return false;
    };
    if a != b {
        return a < b;
    }
    let (Some(a), Some(b)) = (
        event["child_index"].as_u64(),
        target["child_index"].as_u64(),
    ) else {
        return false;
    };
    if a != b {
        return a < b;
    }
    match (event.get("child"), target.get("child")) {
        (Some(a), Some(b)) => before(body, a, b),
        _ => false,
    }
}

/// Keep only the reachable execution prefix. Discarded future occurrences must
/// not influence a later rewind's repeat or branch selection.
fn retained_history(stages: &[StageSpec], state: &Map<String, Value>, cursor: &Value) -> Value {
    Value::Array(
        state
            .get("progress_history")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|entry| before(stages, &entry["cursor"], cursor))
            .cloned()
            .collect(),
    )
}

fn target_conversation(state: &Map<String, Value>, mut cursor: &Value) -> Option<String> {
    let mut scope = state
        .get("parallel_loop_iter")
        .and_then(Value::as_str)
        .unwrap_or("1")
        .to_owned();
    let mut path = state
        .get("model_stage_prefix")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    loop {
        let name = cursor["name"].as_str()?;
        if !path.is_empty() {
            path.push('/');
        }
        path.push_str(name);
        match cursor["type"].as_str()? {
            "agent" => return Some(super::run_agent::pipeline_conversation_uri(&scope, &path)),
            "sequence" => {
                scope = format!("{scope}~{name}~{}", cursor["iteration"].as_u64()?);
                cursor = cursor.get("child")?;
            }
            _ => return None,
        }
    }
}

async fn retained_keys(
    store: &dyn StateStore,
    stages: &[StageSpec],
    state: &Map<String, Value>,
    cursor: &Value,
) -> Vec<String> {
    let registered = store.keys().await;
    let mut known = HashSet::new();
    let mut keep = HashSet::new();
    for entry in state
        .get("progress_history")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let Some(outputs) = entry.get("outputs").and_then(Value::as_object) {
            for key in outputs.keys() {
                known.insert(key.clone());
                if before(stages, &entry["cursor"], cursor) {
                    keep.insert(key.clone());
                } else {
                    keep.remove(key);
                }
            }
        }
    }
    let reset = target_conversation(state, cursor);
    let mut result: Vec<_> = registered
        .into_iter()
        // Rewinds start the targeted agent fresh; ordinary recovery keeps its history.
        .filter(|key| Some(key) != reset.as_ref())
        // Other unrecorded bindings are bootstrap inputs, regardless of their names.
        .filter(|key| !known.contains(key) || keep.contains(key))
        .collect();
    result.sort();
    result
}

pub(crate) async fn plan(
    store: &dyn StateStore,
    stages: &[StageSpec],
    state: &Map<String, Value>,
    target: &str,
) -> Result<RewindPlan, String> {
    if target.is_empty() || target.split('.').any(str::is_empty) {
        return Err("invalid rewind stage path".into());
    }
    let path = resolve(stages, &target.split('.').collect::<Vec<_>>())?;
    let existing = state.get("cursor").ok_or("no execution cursor to rewind")?;
    crate::executor::run::validate_resume_cursor(stages, existing)?;
    if state.get("progress_history_complete") != Some(&Value::Bool(true))
        || !state.get("progress_history").is_some_and(Value::is_array)
    {
        return Err("no execution publication provenance to rewind".into());
    }
    let cursor = build_cursor(store, state, &path, &[]).await?;
    crate::executor::run::validate_resume_cursor(stages, &cursor)?;
    let keys = retained_keys(store, stages, state, &cursor).await;
    let history = retained_history(stages, state, &cursor);
    Ok(RewindPlan {
        cursor,
        keys,
        history,
    })
}

async fn build_cursor(
    store: &dyn StateStore,
    state: &Map<String, Value>,
    path: &[&StageSpec],
    ancestors: &[(&str, u64)],
) -> Result<Value, String> {
    let stage = path[0];
    let kind = match stage {
        StageSpec::Agent { .. } => "agent",
        StageSpec::Exec { .. } => "exec",
        StageSpec::Sequence { .. } => "sequence",
        StageSpec::Parallel { .. } => "parallel",
    };
    let mut cursor = json!({"name": stage.name(), "type": kind, "done": false});
    match stage {
        StageSpec::Sequence {
            body,
            max_iterations,
            ..
        } => {
            let iteration = if path.len() > 1 {
                latest_frame(state, ancestors, stage.name())
                    .and_then(|f| f["iteration"].as_u64())
                    .unwrap_or(1)
            } else {
                1
            };
            if iteration == 0 || iteration > u64::from((*max_iterations).max(1)) {
                return Err("recorded rewind iteration is outside sequence bounds".into());
            }
            let index = if path.len() > 1 {
                body.iter()
                    .position(|s| s.name() == path[1].name())
                    .unwrap()
            } else {
                0
            };
            cursor["iteration"] = iteration.into();
            cursor["child_index"] = index.into();
            if path.len() > 1 {
                cursor["admitted"] = true.into();
                let mut nested = ancestors.to_vec();
                nested.push((stage.name(), iteration));
                cursor["child"] = Box::pin(build_cursor(store, state, &path[1..], &nested)).await?;
            }
        }
        StageSpec::Parallel { .. } => {
            cursor["branches"] = json!({});
            if path.len() > 1 {
                cursor["admitted"] = true.into();
                let name = path[1].name();
                let source_id = latest_frame(state, ancestors, stage.name())
                    .and_then(|f| f.get("branches"))
                    .and_then(|b| b.get(name))
                    .and_then(|f| f["cursor_run_id"].as_str());
                let (child_cursor, keys, source_snapshot) = if let Some(id) = source_id {
                    let source = FileSystemStateStore::open(id)
                        .map_err(|e| format!("rewind source child {id}: {e}"))?;
                    let snapshot = source.state_tree();
                    let existing = snapshot.get("cursor").ok_or("no source execution cursor")?;
                    crate::executor::run::validate_resume_cursor(
                        std::slice::from_ref(path[1]),
                        existing,
                    )?;
                    if snapshot.get("progress_history_complete") != Some(&Value::Bool(true))
                        || !snapshot
                            .get("progress_history")
                            .is_some_and(Value::is_array)
                    {
                        return Err("no source execution publication provenance".into());
                    }
                    let child_cursor =
                        Box::pin(build_cursor(&source, &snapshot, &path[1..], &[])).await?;
                    let keys = retained_keys(
                        &source,
                        std::slice::from_ref(path[1]),
                        &snapshot,
                        &child_cursor,
                    )
                    .await;
                    let history =
                        retained_history(std::slice::from_ref(path[1]), &snapshot, &child_cursor);
                    let mut bindings = Map::new();
                    for key in &keys {
                        let binding = source.data_uri(key).await.map_err(|e| e.to_string())?;
                        bindings.insert(key.clone(), binding.into());
                    }
                    (
                        child_cursor,
                        keys,
                        Some(json!({
                            "attempt": source.root_dir(), "bindings": bindings, "history": history
                        })),
                    )
                } else {
                    let empty = Map::new();
                    let child_cursor =
                        Box::pin(build_cursor(store, &empty, &path[1..], &[])).await?;
                    // No child has run: the new fork inherits the parent's safe inputs.
                    (child_cursor, Vec::new(), None)
                };
                let mut seed = json!({"cursor": child_cursor, "keys": keys});
                if let Some(snapshot) = source_snapshot {
                    seed["source_snapshot"] = snapshot;
                }
                cursor["branches"][name] =
                    json!({"name": name, "type": "branch", "done": false, "rewind_seed": seed});
            }
        }
        _ => {}
    }
    Ok(cursor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
    use crate::executor::state::contracts::ArtifactRead;
    use crate::executor::test_harness::exec;

    fn sequence(name: &str, body: Vec<StageSpec>) -> StageSpec {
        SequenceBuilder::new(name).stages(body).build().unwrap()
    }

    fn frame(name: &str, iteration: u64, child_index: u64, child: Value) -> Value {
        json!({"name": name, "iteration": iteration, "child_index": child_index, "child": child})
    }

    #[test]
    fn resolve_uses_exact_names_in_qualified_scopes() {
        let stages = vec![
            sequence(
                "left",
                vec![exec("check", "true"), exec("check-more", "true")],
            ),
            ParallelBuilder::new("right")
                .stage(sequence("nested", vec![exec("check", "true")]))
                .build()
                .unwrap(),
        ];
        let path = resolve(&stages, &["right", "nested", "check"]).unwrap();
        assert!(std::ptr::eq(path[0], &stages[1]));
        assert!(std::ptr::eq(path[1], &children(&stages[1])[0]));
        assert!(std::ptr::eq(path[2], &children(path[1])[0]));
        let left = resolve(&stages, &["left", "check"]).unwrap();
        assert!(std::ptr::eq(left[1], &children(&stages[0])[0]));
        assert_eq!(
            resolve(&stages, &["left", "check-more"]).unwrap()[1].name(),
            "check-more"
        );
        assert!(resolve(&stages, &["left", "chec"]).is_err());
        assert!(resolve(&stages, &["Left", "check"]).is_err());
    }

    #[test]
    fn resolve_rejects_unknown_empty_and_leaf_children() {
        let mut empty = sequence("empty", vec![exec("unused", "true")]);
        if let StageSpec::Sequence { body, .. } = &mut empty {
            body.clear();
        }
        let stages = vec![sequence("group", vec![exec("leaf", "true")]), empty];
        for path in [
            vec![],
            vec![""],
            vec!["missing"],
            vec!["leaf"],
            vec!["group", "missing"],
            vec!["group", ""],
            vec!["group", "leaf", "child"],
            vec!["empty", "child"],
        ] {
            assert!(resolve(&stages, &path).is_err(), "path: {path:?}");
        }
    }

    #[test]
    fn latest_frame_selects_latest_snapshot_in_exact_ancestor_iterations() {
        let nested = |outer, inner, iteration| {
            frame(
                "outer",
                outer,
                0,
                frame(
                    "inner",
                    inner,
                    0,
                    json!({"name":"work", "iteration":iteration}),
                ),
            )
        };
        let state = json!({
            "progress_history": [
                {"cursor": nested(2, 3, 1)},
                {"cursor": nested(2, 3, 4)},
                {"cursor": nested(1, 3, 90)},
                {"cursor": nested(2, 4, 91)},
                {"cursor": frame("other", 2, 0, frame("inner", 3, 0,
                    json!({"name":"work", "iteration":92})))},
                {"outputs": {}}
            ],
            "cursor": nested(3, 3, 93)
        });
        let state = state.as_object().unwrap();
        let scope = [("outer", 2), ("inner", 3)];
        assert_eq!(latest_frame(state, &scope, "work").unwrap()["iteration"], 4);
        assert!(latest_frame(state, &[("outer", 2), ("inner", 9)], "work").is_none());
        assert!(latest_frame(state, &scope, "missing").is_none());
        assert!(latest_frame(state, &[], "work").is_none());
    }

    #[test]
    fn latest_frame_prefers_current_cursor_and_handles_absent_frames() {
        let state = json!({
            "progress_history": [{"cursor":{"name":"work", "iteration":8}}],
            "cursor": {"name":"work", "iteration":2}
        });
        assert_eq!(
            latest_frame(state.as_object().unwrap(), &[], "work").unwrap()["iteration"],
            2
        );
        assert!(latest_frame(&Map::new(), &[], "work").is_none());
        let state = json!({"cursor":{"name":"outer", "iteration":1}});
        assert!(latest_frame(state.as_object().unwrap(), &[("outer", 1)], "work").is_none());
    }

    #[test]
    fn rewind_prefix_discards_future_repeat_and_child_occurrences() {
        let stages = vec![
            exec("gate", "true"),
            sequence("loop", vec![exec("target", "true")]),
        ];
        let state = json!({"progress_history": [
            {"cursor": {"name":"gate"}, "outputs":{}},
            {"cursor": frame("loop", 8, 0, json!({"name":"target"})), "outputs":{}}
        ]});
        let prefix = retained_history(&stages, state.as_object().unwrap(), &json!({"name":"gate"}));
        let rewound = json!({"progress_history":prefix, "cursor":{"name":"gate"}});
        assert!(latest_frame(rewound.as_object().unwrap(), &[], "loop").is_none());
    }

    #[test]
    fn before_orders_iterations_siblings_and_nested_children() {
        let stages = vec![
            exec("setup", "true"),
            sequence(
                "loop",
                vec![
                    exec("first", "true"),
                    sequence(
                        "nested",
                        vec![
                            exec("early", "true"),
                            exec("target", "true"),
                            exec("late", "true"),
                        ],
                    ),
                    exec("last", "true"),
                ],
            ),
            exec("finish", "true"),
        ];
        let target = frame(
            "loop",
            2,
            1,
            frame("nested", 3, 1, json!({"name":"target"})),
        );
        for event in [
            json!({"name":"setup"}),
            frame("loop", 1, 2, json!({"name":"last"})),
            frame("loop", 2, 0, json!({"name":"first"})),
            frame("loop", 2, 1, frame("nested", 2, 2, json!({"name":"late"}))),
            frame("loop", 2, 1, frame("nested", 3, 0, json!({"name":"early"}))),
        ] {
            assert!(before(&stages, &event, &target), "event: {event}");
            assert!(!before(&stages, &target, &event), "reverse event: {event}");
        }
        for event in [
            target.clone(),
            json!({"name":"finish"}),
            json!({"name":"unknown"}),
            frame("loop", 3, 0, json!({"name":"first"})),
            frame("loop", 2, 2, json!({"name":"last"})),
            frame("loop", 2, 1, frame("nested", 3, 2, json!({"name":"late"}))),
            json!({"name":"loop"}),
            json!({"name":"loop", "iteration":2}),
        ] {
            assert!(!before(&stages, &event, &target), "event: {event}");
        }
        assert!(!before(&stages, &target, &json!({"name":"unknown"})));
    }

    #[test]
    fn before_does_not_order_parallel_branch_imports() {
        let stages = vec![ParallelBuilder::new("group")
            .stage(exec("left", "true"))
            .stage(exec("right", "true"))
            .build()
            .unwrap()];
        let left = frame("group", 1, 0, json!({"name":"left", "done":true}));
        let right = frame("group", 2, 1, json!({"name":"right"}));
        assert!(!before(&stages, &left, &right));
        assert!(!before(&stages, &right, &left));
        assert!(!before(&stages, &left, &left));
        assert!(!before(&stages, &json!({"name":"left"}), &right));
        let leaf = vec![exec("work", "true")];
        assert!(!before(
            &leaf,
            &json!({"name":"work"}),
            &json!({"name":"work"})
        ));
    }

    #[tokio::test]
    async fn retention_uses_provenance_not_artifact_names() {
        use crate::artifacts::uri::Uri;
        use crate::executor::test_harness::GremlinBuilder;
        let stages = vec![exec("early", "true"), exec("target", "true")];
        let (_sandbox, gremlin) = GremlinBuilder::new(stages.clone()).build();
        let bootstrap = [
            "artifact://branch/out",
            "artifact://group/done/child",
            "artifact://2/target.txt",
        ];
        for key in bootstrap.into_iter().chain([
            "artifact://early",
            "artifact://target",
            "artifact://overwritten",
        ]) {
            gremlin
                .state
                .store_ref()
                .write_bound_bytes(&Uri::parse(key).unwrap(), b"bytes")
                .await
                .unwrap();
        }
        let state = json!({"progress_history": [
            {"cursor":{"name":"early"}, "outputs":{"artifact://early":{}, "artifact://overwritten":{}}},
            {"cursor":{"name":"target"}, "outputs":{"artifact://target":{}, "artifact://overwritten":{}}}
        ]});
        let keys = retained_keys(
            gremlin.state.store_ref(),
            &stages,
            state.as_object().unwrap(),
            &json!({"name":"target"}),
        )
        .await;
        for key in bootstrap.into_iter().chain(["artifact://early"]) {
            assert!(keys.contains(&key.to_owned()), "missing {key}");
        }
        assert!(!keys.contains(&"artifact://target".into()));
        assert!(!keys.contains(&"artifact://overwritten".into()));
    }

    #[tokio::test]
    async fn rewind_excludes_only_target_agent_checkpoint_from_fork() {
        use super::super::run_agent::pipeline_conversation_uri;
        use crate::artifacts::uri::Uri;
        use crate::builders::agent::AgentBuilder;
        use crate::executor::test_harness::GremlinBuilder;

        let agent = AgentBuilder::new("check").prompt("check").build().unwrap();
        let stages = vec![sequence("outer", vec![agent])];
        let (_sandbox, gremlin) = GremlinBuilder::new(stages.clone()).build();
        let state = json!({
            "cursor": {"name":"outer", "type":"sequence", "done":true, "iteration":1,"child_index":0},
            "progress_history":[], "progress_history_complete":true,
            "model_stage_prefix":"fan", "parallel_loop_iter":"1~parent~2"
        });
        let target = pipeline_conversation_uri("1~parent~2~outer~1", "fan/outer/check");
        let other = pipeline_conversation_uri("1~parent~1~outer~1", "fan/outer/check");
        let checkpoint = super::super::chat_conversation::conversation_to_json(
            &[rig_core::completion::Message::user("original checkpoint")],
            None,
        )
        .unwrap();
        for uri in [&target, &other] {
            gremlin
                .state
                .store_ref()
                .write_bound_bytes(&Uri::parse(uri).unwrap(), checkpoint.as_bytes())
                .await
                .unwrap();
        }
        let store = gremlin.state.store_ref();
        let rewind = plan(store, &stages, state.as_object().unwrap(), "outer.check")
            .await
            .unwrap();
        assert!(!rewind.keys.contains(&target));
        assert!(rewind.keys.contains(&other));
        assert_eq!(
            ArtifactRead::content(store, &target, None).await.unwrap(),
            checkpoint
        );
    }

    #[tokio::test]
    async fn plan_requires_cursor_and_publication_provenance() {
        use crate::executor::test_harness::GremlinBuilder;
        let stages = vec![sequence("outer", vec![exec("target", "true")])];
        let (_sandbox, gremlin) = GremlinBuilder::new(stages.clone()).build();
        let cursor = json!({"name":"outer", "type":"sequence", "done":false, "iteration":1, "child_index":0});
        for state in [
            json!({}),
            json!({"cursor":cursor}),
            json!({"cursor":null,"progress_history":[]}),
        ] {
            assert!(plan(
                gremlin.state.store_ref(),
                &stages,
                state.as_object().unwrap(),
                "outer.target"
            )
            .await
            .is_err());
        }
        let state = json!({"cursor":cursor,"progress_history":[],"progress_history_complete":true});
        assert!(plan(
            gremlin.state.store_ref(),
            &stages,
            state.as_object().unwrap(),
            "outer.target"
        )
        .await
        .is_ok());
        for target in ["outer/target", "outer..target", ".outer", "outer.", ""] {
            assert!(plan(
                gremlin.state.store_ref(),
                &stages,
                state.as_object().unwrap(),
                target
            )
            .await
            .is_err());
        }
    }
}
