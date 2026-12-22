use super::*;
use crate::executor::checkout::Checkout;
use crate::executor::state::contracts::{
    ArtifactRead, CancellationToken, CheckpointDestination, CheckpointSnapshot, WriterLease,
};

pub(in crate::executor) enum PublicationBatch {
    Primitive(Vec<(String, String)>, Checkout),
    #[cfg(test)]
    ResolvedPrimitive(Vec<(String, String)>),
    Branch(Vec<(String, String, String)>),
}

pub(in crate::executor) async fn publish_outputs(
    store: &dyn StateStore,
    outputs: PublicationBatch,
    cursor_path: &[String],
    cancellation: Option<CancellationToken>,
) -> Result<(), StateError> {
    let writer = store.reserve_checkpoint_writer().await?;
    let path = cursor_path.to_vec();
    writer
        .submit(move |destination, lease| {
            publish_sync(lease, destination, outputs, &path, cancellation)
        })
        .await
}

pub(super) fn cursor_done(state: &Map<String, Value>, path: &[String]) -> bool {
    path.iter()
        .fold(state.get("cursor"), |frame, key| {
            frame.and_then(|frame| frame.get(key))
        })
        .and_then(|frame| frame.get("done"))
        .and_then(Value::as_bool)
        == Some(true)
}

pub(in crate::executor) fn publish_sync(
    lease: &WriterLease,
    destination: &dyn CheckpointDestination,
    mut batch: PublicationBatch,
    cursor_path: &[String],
    cancellation: Option<CancellationToken>,
) -> Result<(), StateError> {
    let branch = matches!(&batch, PublicationBatch::Branch(_));
    let normalize_pairs = |pairs: &mut Vec<(String, String)>| {
        std::mem::take(pairs)
            .into_iter()
            .map(|(key, source)| (key, None, source))
            .collect::<Vec<_>>()
    };
    let outputs = match &mut batch {
        PublicationBatch::Primitive(outputs, _checkout) => normalize_pairs(outputs),
        #[cfg(test)]
        PublicationBatch::ResolvedPrimitive(outputs) => normalize_pairs(outputs),
        PublicationBatch::Branch(outputs) => std::mem::take(outputs)
            .into_iter()
            .map(|(primary, alias, source)| (primary, Some(alias), source))
            .collect(),
    };
    let sources: Vec<_> = outputs
        .iter()
        .map(|(_, _, source)| source.clone())
        .collect();
    let (destinations, locked) = destination.prepare(&sources, lease, &cancellation)?;
    if destinations.len() != outputs.len() {
        return Err(StateError::Other(
            "checkpoint destination count mismatch".into(),
        ));
    }
    let targets = outputs
        .into_iter()
        .zip(destinations)
        .map(|((primary, alias, source), destination)| (primary, alias, source, destination))
        .collect();
    let state = locked.read_checkpoint()?;
    if branch && cursor_done(&state, cursor_path) {
        return Ok(());
    }
    let registry = locked.read_base_registry()?;
    let (append, bytes) = state::progress::plan_publication(state, registry, targets, cursor_path)?;
    locked.install(&append, &bytes)
}

impl Gremlin {
    pub(in crate::executor) async fn publish_primitive_outputs(
        &self,
        checkout: Checkout,
        produced_keys: &[String],
        publication_error: impl FnOnce(StateError) -> RunError,
    ) -> Result<(), RunError> {
        if self
            .cancel_token
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return Err(RunError::Cancelled);
        }

        let store = self.state.store_ref();
        let mut frame = store.read_field("cursor").unwrap_or(Value::Null);
        let mut path = Vec::new();
        while frame.get("type").and_then(Value::as_str) == Some("sequence") {
            let Some(child) = frame.get("child").cloned() else {
                break;
            };
            path.push("child".into());
            frame = child;
        }
        async {
            let outputs = Self::resolve_publication_sources(&checkout, produced_keys).await?;
            publish_outputs(
                store,
                PublicationBatch::Primitive(outputs, checkout),
                &path,
                self.cancel_token.clone(),
            )
            .await
        }
        .await
        .map_err(publication_error)
    }

    pub(super) async fn resolve_publication_sources<R: ArtifactRead + ?Sized>(
        source: &R,
        keys: &[String],
    ) -> Result<Vec<(String, String)>, StateError> {
        let mut outputs = Vec::with_capacity(keys.len());
        for key in keys {
            let uri = ArtifactRead::data_uri(source, key)
                .await
                .map_err(|error| StateError::Other(error.to_string()))?;
            outputs.push((key.clone(), uri));
        }
        Ok(outputs)
    }

    pub(in crate::executor) fn complete_cursor(&self, path: &[String]) -> Result<(), StateError> {
        let (snapshot, first) = self.observe_cursor_completion()?;
        self.commit_cursor_completion(path, snapshot, first)
    }

    fn observe_cursor_completion(
        &self,
    ) -> Result<(CheckpointSnapshot, Map<String, Value>), StateError> {
        let snapshot = self.state.store_ref().read_checkpoint()?;
        let tree = snapshot.decode_object()?;
        Ok((snapshot, tree))
    }

    fn commit_cursor_completion(
        &self,
        path: &[String],
        snapshot: CheckpointSnapshot,
        first: Map<String, Value>,
    ) -> Result<(), StateError> {
        self.commit_cursor_change(
            path,
            snapshot,
            first,
            "cursor completion occurrence changed",
            |current| {
                Ok((
                    (),
                    state::progress::plan_completion(current, path, Map::new())?,
                ))
            },
            |_, _| true,
        )
    }

    pub(in crate::executor) fn enter_cursor(
        &self,
        path: &[String],
        frame: Value,
    ) -> Result<(), StateError> {
        let (snapshot, first) = self.observe_cursor_completion()?;
        self.commit_cursor_entry(path, frame, snapshot, first)
    }

    pub(in crate::executor) fn initialize_parallel_branch(
        &self,
        path: &[String],
        frame: Value,
    ) -> Result<(), StateError> {
        let (snapshot, first) = self.observe_cursor_completion()?;
        let target = path.iter().fold(first.get("cursor"), |frame, key| {
            frame.and_then(|frame| frame.get(key))
        });
        if target.is_some() {
            return Err(StateError::Other("cursor entry occurrence changed".into()));
        }
        self.commit_cursor_entry(path, frame, snapshot, first)
    }

    fn commit_cursor_entry(
        &self,
        path: &[String],
        frame: Value,
        snapshot: CheckpointSnapshot,
        first: Map<String, Value>,
    ) -> Result<(), StateError> {
        self.commit_cursor_change(
            path,
            snapshot,
            first,
            "cursor entry occurrence changed",
            |current| {
                Ok((
                    (),
                    state::progress::plan_entry(current, path, frame.clone())?,
                ))
            },
            |_, _| true,
        )
    }

    // Only the owner combines named intent with checked publication. Each plan
    // receives a fresh candidate; neither history suffixes nor decisions survive conflicts.
    fn commit_cursor_change<T, E: From<StateError>>(
        &self,
        path: &[String],
        mut snapshot: CheckpointSnapshot,
        first: Map<String, Value>,
        changed: &str,
        plan: impl Fn(&mut Map<String, Value>) -> Result<(T, state::contracts::CheckpointAppend), E>,
        unchanged: impl Fn(&Map<String, Value>, &Map<String, Value>) -> bool,
    ) -> Result<T, E> {
        let store = self.state.store_ref();
        let mut current = first.clone();
        loop {
            let (result, append) = plan(&mut current)?;
            let bytes = serde_json::to_vec(&current).map_err(StateError::from)?;
            match store.replace_checkpoint_with_append(snapshot.version(), &bytes, &append)? {
                CheckpointWrite::Applied => return Ok(result),
                CheckpointWrite::Conflict => {
                    snapshot = store.read_checkpoint()?;
                    current = snapshot.decode_object()?;
                    if !state::progress::same_cursor_occurrence_guard(&first, &current, path)
                        || !unchanged(&first, &current)
                    {
                        return Err(StateError::Other(changed.into()).into());
                    }
                }
            }
        }
    }

    pub(in crate::executor) fn finalize_parallel_group(
        &self,
        path: &[String],
    ) -> Result<(), StateError> {
        let (snapshot, first) = self.observe_cursor_completion()?;
        self.commit_cursor_change(
            path,
            snapshot,
            first,
            "cursor entry occurrence changed",
            |current| {
                let mut frame = path
                    .iter()
                    .fold(current.get("cursor"), |frame, key| {
                        frame.and_then(|frame| frame.get(key))
                    })
                    .cloned()
                    .ok_or_else(|| StateError::Other("missing parallel cursor frame".into()))?;
                frame
                    .as_object_mut()
                    .ok_or_else(|| StateError::Other("invalid parallel cursor frame".into()))?
                    .insert("finalized".into(), Value::Bool(true));
                Ok(((), state::progress::plan_entry(current, path, frame)?))
            },
            |_, _| true,
        )
    }

    pub(in crate::executor) fn resolve_parallel_try(
        &self,
        usage_scope: &str,
        path: &[String],
        group: &str,
    ) -> Result<u64, RunError> {
        let (snapshot, first) = self.observe_cursor_completion()?;
        self.commit_parallel_try(usage_scope, path, group, snapshot, first)
    }

    fn commit_parallel_try(
        &self,
        usage_scope: &str,
        path: &[String],
        group: &str,
        snapshot: CheckpointSnapshot,
        first: Map<String, Value>,
    ) -> Result<u64, RunError> {
        #[derive(serde::Serialize)]
        struct ParallelTry<'a> {
            scope: &'a str,
            group: &'a str,
            ordinal: u64,
        }
        self.commit_cursor_change(
            path,
            snapshot,
            first,
            "parallel try occurrence changed",
            |current| {
                let mut frame = path
                    .iter()
                    .fold(current.get("cursor"), |frame, key| {
                        frame.and_then(|frame| frame.get(key))
                    })
                    .filter(|frame| {
                        frame.get("type").and_then(Value::as_str) == Some("parallel")
                            && frame.get("name").and_then(Value::as_str) == Some(group)
                            && frame.get("branches").is_some_and(Value::is_object)
                    })
                    .cloned()
                    .ok_or_else(|| {
                        RunError::Message(format!(
                            "missing or invalid parallel cursor frame for {group}"
                        ))
                    })?;
                let resumed = frame
                    .get("ordinal")
                    .map(|value| {
                        value.as_u64().ok_or_else(|| {
                            RunError::Message(format!(
                                "invalid parallel cursor ordinal for {group}"
                            ))
                        })
                    })
                    .transpose()?;
                let ordinal = match resumed {
                    Some(ordinal) => ordinal,
                    None => current
                        .get("parallel_tries")
                        .and_then(Value::as_object)
                        .into_iter()
                        .flat_map(|entries| entries.values())
                        .filter(|value| value.get("group").and_then(Value::as_str) == Some(group))
                        .filter_map(|value| value.get("ordinal").and_then(Value::as_u64))
                        .max()
                        .unwrap_or(0)
                        .checked_add(1)
                        .ok_or_else(|| {
                            RunError::Message("parallel try ordinal exhausted".into())
                        })?,
                };
                frame["ordinal"] = ordinal.into();
                let scope = path.join("/");
                let record = serde_json::to_value(ParallelTry {
                    scope: &scope,
                    group,
                    ordinal,
                })
                .map_err(StateError::from)?;
                let tries = current
                    .entry("parallel_tries")
                    .or_insert_with(|| Value::Object(Map::new()));
                if !tries.is_object() {
                    *tries = Value::Object(Map::new());
                }
                tries
                    .as_object_mut()
                    .expect("object initialized")
                    .insert(usage_scope.into(), record);
                Ok((ordinal, state::progress::plan_entry(current, path, frame)?))
            },
            |first, current| {
                first
                    .get("parallel_tries")
                    .and_then(|tries| tries.get(usage_scope))
                    == current
                        .get("parallel_tries")
                        .and_then(|tries| tries.get(usage_scope))
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::test_harness::GremlinBuilder;

    // Preserve the fixture worker identity while replacing only its test payload.
    fn seed_cursor_snapshot(gremlin: &Gremlin, payload: Value) {
        let store = gremlin.state.store_ref();
        let snapshot = store.read_checkpoint().unwrap();
        let original = snapshot.decode_object().unwrap();
        let mut tree = payload.as_object().unwrap().clone();
        for key in ["id", "attempt"] {
            if let Some(value) = original.get(key) {
                tree.insert(key.into(), value.clone());
            }
        }
        assert_eq!(
            store
                .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&tree).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
    }

    #[test]
    fn branch_initialization_preserves_recorded_progress() {
        use serde_json::json;

        let (_sandbox, gremlin) = GremlinBuilder::new([]).build();
        let store = gremlin.state.store_ref();
        // Branch names are literal keys, not cursor syntax.
        let path = vec!["branches".into(), "child".into()];
        let frame = json!({"name": "child", "type": "branch", "done": false});
        for recorded in [
            json!({"name": "child", "type": "branch", "done": false,
                "cursor_run_id": "recorded-child"}),
            json!({"name": "child", "type": "branch", "done": true}),
            Value::Null,
        ] {
            seed_cursor_snapshot(
                &gremlin,
                json!({"cursor": {"name": "group", "type": "parallel",
                    "branches": {"child": recorded}}}),
            );
            let before = store.read_checkpoint().unwrap();
            let history = store.state_tree().get("progress_history").cloned();
            assert!(matches!(
                gremlin.initialize_parallel_branch(&path, frame.clone()),
                Err(StateError::Other(message)) if message == "cursor entry occurrence changed"
            ));
            assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
            assert_eq!(store.state_tree().get("progress_history").cloned(), history);
        }

        seed_cursor_snapshot(
            &gremlin,
            json!({"cursor": {"name": "group", "type": "parallel", "branches": {
                "sibling": {"name": "sibling", "type": "branch", "done": true}
            }}}),
        );
        gremlin
            .initialize_parallel_branch(&path, frame.clone())
            .unwrap();
        let committed = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(committed["cursor"]["branches"]["child"], frame);
        assert_eq!(committed["cursor"]["branches"]["sibling"]["done"], true);
    }

    #[test]
    fn structural_ordinal_is_reused_and_frame_fields_are_preserved() {
        use serde_json::json;

        let (_sandbox, gremlin) = GremlinBuilder::new([]).build();
        let state = gremlin.state.store_ref();
        let frame = json!({
            "type": "parallel", "name": "group", "ordinal": 7,
            "done": false, "branches": {"branch": {"done": true}}, "custom": 42
        });
        seed_cursor_snapshot(
            &gremlin,
            json!({
                "cursor": {"type": "sequence", "child": frame},
                "parallel_tries": {"old": {"group": "group", "ordinal": 20}}
            }),
        );
        let path = vec!["child".to_owned()];

        assert_eq!(
            gremlin
                .resolve_parallel_try("new-scope", &path, "group")
                .unwrap(),
            7
        );
        assert_eq!(state.read_field("cursor").unwrap()["child"], frame);
        assert_eq!(
            state.read_field("parallel_tries").unwrap()["new-scope"],
            json!({"scope": "child", "group": "group", "ordinal": 7})
        );
        assert_eq!(
            gremlin
                .resolve_parallel_try("another-scope", &path, "group")
                .unwrap(),
            7
        );
    }

    #[test]
    fn missing_or_malformed_frame_is_rejected_without_mutation() {
        use serde_json::json;

        let (_sandbox, gremlin) = GremlinBuilder::new([]).build();
        let state = gremlin.state.store_ref();
        for snapshot in [
            json!({}),
            json!({"cursor": null}),
            json!({"cursor": {}}),
            json!({"cursor": {"type": "exec", "name": "group", "branches": {}}}),
            json!({"cursor": {"type": "parallel", "name": "group", "branches": []}}),
            json!({"cursor": {"type": "parallel", "name": "group", "branches": {}, "ordinal": -1}}),
            json!({"cursor": {"type": "parallel", "name": "group", "branches": {}, "ordinal": "1"}}),
            json!({"cursor": {"type": "parallel", "name": "group", "branches": {}, "ordinal": null}}),
        ] {
            seed_cursor_snapshot(&gremlin, snapshot);
            let before = state.read_checkpoint().unwrap();
            assert!(matches!(
                gremlin.resolve_parallel_try("scope", &[], "group"),
                Err(RunError::Message(_))
            ));
            assert_eq!(state.read_checkpoint().unwrap().bytes(), before.bytes());
        }
    }

    #[test]
    fn new_occurrence_allocates_from_group_maximum_not_accounting_scope() {
        use serde_json::json;

        let (_sandbox, gremlin) = GremlinBuilder::new([]).build();
        let state = gremlin.state.store_ref();
        seed_cursor_snapshot(
            &gremlin,
            json!({
                "cursor": {"type": "parallel", "name": "group", "done": false, "branches": {}},
                "parallel_tries": {
                    "same-scope": {"group": "group", "ordinal": 3},
                    "legacy": {"group": "group", "ordinal": 8},
                    "invalid": {"group": "group", "ordinal": "99"},
                    "other": {"group": "other", "ordinal": 100}
                }
            }),
        );
        let (snapshot, first) = gremlin.observe_cursor_completion().unwrap();
        let mut competing = first.clone();
        competing["parallel_tries"]["competing"] = json!({"group": "group", "ordinal": 12});
        assert_eq!(
            state
                .replace_checkpoint(snapshot.version(), &serde_json::to_vec(&competing).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
        assert_eq!(
            gremlin
                .commit_parallel_try("same-scope", &[], "group", snapshot, first)
                .unwrap(),
            13
        );
        let committed = state.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(committed["cursor"]["type"], "parallel");
        assert_eq!(committed["cursor"]["name"], "group");
        assert_eq!(committed["cursor"]["branches"], json!({}));
        assert_eq!(committed["cursor"]["ordinal"], 13);
        assert_eq!(
            committed["parallel_tries"]["competing"],
            competing["parallel_tries"]["competing"]
        );
        assert_eq!(
            committed["parallel_tries"]["same-scope"],
            json!({"scope": "", "group": "group", "ordinal": 13})
        );

        // A later occurrence has a fresh frame, even at the same path and scope.
        gremlin
            .enter_cursor(
                &[],
                json!({"type": "parallel", "name": "group", "branches": {}}),
            )
            .unwrap();
        assert_eq!(
            gremlin
                .resolve_parallel_try("same-scope", &[], "group")
                .unwrap(),
            14
        );
    }

    #[test]
    fn completion_retries_parallel_sibling_change_on_original_backing() {
        use state::progress::plan_completion;

        let (_sandbox, gremlin) = GremlinBuilder::new([]).build();
        let store = gremlin.state.store_ref();
        let initial = store.read_checkpoint().unwrap();
        let mut seeded = initial.decode_object().unwrap();
        seeded.insert(
            "cursor".into(),
            serde_json::json!({
                "name": "parallel", "type": "parallel", "branches": {
                    "target": {"name": "target", "type": "exec", "done": false},
                    "sibling": {"name": "sibling", "type": "exec", "done": false}
                }
            }),
        );
        assert_eq!(
            store
                .replace_checkpoint(initial.version(), &serde_json::to_vec(&seeded).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
        let path = vec!["branches".into(), "target".into()];
        let (snapshot, first) = gremlin.observe_cursor_completion().unwrap();
        assert_eq!(first["id"], gremlin.id.as_str());
        let mut competing = first.clone();
        let append = plan_completion(
            &mut competing,
            &["branches".into(), "sibling".into()],
            Map::new(),
        )
        .unwrap();
        assert!(matches!(
            store
                .replace_checkpoint_with_append(
                    snapshot.version(),
                    &serde_json::to_vec(&competing).unwrap(),
                    &append,
                )
                .unwrap(),
            CheckpointWrite::Applied
        ));
        let before = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(before["cursor"]["branches"]["target"]["done"], false);
        assert_eq!(before["cursor"]["branches"]["sibling"]["done"], true);
        let mut expected = before.clone();
        plan_completion(&mut expected, &path, Map::new()).unwrap();

        gremlin
            .commit_cursor_completion(&path, snapshot, first)
            .unwrap();

        let mut after = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(after["id"], gremlin.id.as_str());
        assert_eq!(after["cursor"]["branches"]["target"]["done"], true);
        assert_eq!(
            after["cursor"]["branches"]["sibling"],
            before["cursor"]["branches"]["sibling"]
        );
        expected.remove("stage_updated_at");
        after.remove("stage_updated_at");
        assert_eq!(after, expected);

        // Entry starts from an independent occurrence with a literal missing
        // branch named child, then merges only the competing sibling progress.
        seed_cursor_snapshot(
            &gremlin,
            serde_json::json!({
                "cursor": {"name": "parallel", "type": "parallel", "branches": {
                    "sibling": {"name": "sibling", "type": "exec", "done": false}
                }}
            }),
        );
        let path = vec!["branches".into(), "child".into()];
        let frame = serde_json::json!({"name": "child", "type": "exec", "done": false});
        let (snapshot, first) = gremlin.observe_cursor_completion().unwrap();
        let mut competing = first.clone();
        let append = plan_completion(
            &mut competing,
            &["branches".into(), "sibling".into()],
            Map::new(),
        )
        .unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_append(
                    snapshot.version(),
                    &serde_json::to_vec(&competing).unwrap(),
                    &append
                )
                .unwrap(),
            CheckpointWrite::Applied
        );
        gremlin
            .commit_cursor_entry(&path, frame.clone(), snapshot, first)
            .unwrap();
        let committed = store.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(committed["cursor"]["branches"]["child"], frame);
        assert_eq!(committed["cursor"]["branches"]["sibling"]["done"], true);
        let materialized = store.state_tree();
        assert_eq!(
            materialized["progress_history"]
                .as_array()
                .unwrap()
                .last()
                .unwrap()["cursor"],
            committed["cursor"]
        );
    }

    #[test]
    fn completion_rejects_competing_sequence_advance_without_writing() {
        use state::progress::plan_completion;

        let (_sandbox, gremlin) = GremlinBuilder::new([]).build();
        let store = gremlin.state.store_ref();
        let initial = store.read_checkpoint().unwrap();
        let mut seeded = initial.decode_object().unwrap();
        seeded.insert(
            "cursor".into(),
            serde_json::json!({
                "name": "sequence", "type": "sequence", "child_index": 0,
                "child": {"name": "target", "type": "exec", "done": false}
            }),
        );
        assert_eq!(
            store
                .replace_checkpoint(initial.version(), &serde_json::to_vec(&seeded).unwrap())
                .unwrap(),
            CheckpointWrite::Applied
        );
        let path = vec!["child".into()];
        let (snapshot, first) = gremlin.observe_cursor_completion().unwrap();
        assert_eq!(first["id"], gremlin.id.as_str());
        let mut competing = first.clone();
        let append = plan_completion(&mut competing, &path, Map::new()).unwrap();
        assert!(matches!(
            store
                .replace_checkpoint_with_append(
                    snapshot.version(),
                    &serde_json::to_vec(&competing).unwrap(),
                    &append,
                )
                .unwrap(),
            CheckpointWrite::Applied
        ));
        let before = store.read_checkpoint().unwrap();
        let advanced = before.decode_object().unwrap();
        assert_eq!(advanced["id"], gremlin.id.as_str());
        assert_eq!(advanced["cursor"]["child_index"], 1);
        assert!(advanced["cursor"].get("child").is_none());

        assert!(gremlin
            .commit_cursor_completion(&path, snapshot, first)
            .is_err());
        assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());

        // A fresh sequence observation without a child cannot receive an entry
        // once a competing completion has advanced that sequence occurrence.
        seed_cursor_snapshot(
            &gremlin,
            serde_json::json!({
                "cursor": {"name": "sequence", "type": "sequence", "child_index": 0}
            }),
        );
        let (snapshot, first) = gremlin.observe_cursor_completion().unwrap();
        let mut competing = first.clone();
        let append = plan_completion(&mut competing, &path, Map::new()).unwrap();
        assert_eq!(
            store
                .replace_checkpoint_with_append(
                    snapshot.version(),
                    &serde_json::to_vec(&competing).unwrap(),
                    &append
                )
                .unwrap(),
            CheckpointWrite::Applied
        );
        let winner = store.read_checkpoint().unwrap();
        assert!(gremlin
            .commit_cursor_entry(
                &path,
                serde_json::json!({"name": "target", "type": "exec", "done": false}),
                snapshot,
                first
            )
            .is_err());
        assert_eq!(store.read_checkpoint().unwrap().bytes(), winner.bytes());
    }
}
