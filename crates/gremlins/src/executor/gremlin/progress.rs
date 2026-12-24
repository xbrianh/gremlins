use super::*;
use std::collections::{HashSet, VecDeque};

use super::artifact_reads::{merge_outputs, OUTPUTS};
use crate::executor::checkout::Checkout;
use crate::executor::state::contracts::{
    ArtifactRead, CancellationToken, CheckpointAppend, CheckpointSnapshot, DuplicateArtifact,
};
use crate::executor::state::now_stamp;
use futures::future::Either;

pub(in crate::executor) enum PublicationBatch {
    Primitive(Vec<(String, String)>, Checkout),
    #[cfg(test)]
    ResolvedPrimitive(Vec<(String, String)>),
    Branch(Vec<(String, String, String)>),
}

/// Copy payloads once, then commit their bindings and completion against a fresh
/// checkpoint, replanning after a concurrent change.
pub(in crate::executor) async fn publish_outputs(
    store: &dyn StateStore,
    mut batch: PublicationBatch,
    cursor_path: &[String],
    cancellation: Option<CancellationToken>,
) -> Result<(), StateError> {
    let branch = matches!(&batch, PublicationBatch::Branch(_));
    let outputs = publication_outputs(&mut batch);
    let sources: Vec<_> = outputs
        .iter()
        .map(|(_, _, source)| source.clone())
        .collect();
    check_cancelled(&cancellation)?;
    let destinations = store.stage_payloads(&sources).await?;
    let targets: Vec<_> = outputs
        .into_iter()
        .zip(destinations)
        .map(|((primary, alias, source), destination)| (primary, alias, source, destination))
        .collect();
    loop {
        let snapshot = store.read_checkpoint()?;
        let state = snapshot.decode_object()?;
        if branch && cursor_done(&state, cursor_path) {
            return Ok(());
        }
        let (registry, _) = store.checked_binding_inputs().await?;
        let (append, bytes) = plan_publication(state, registry, targets.clone(), cursor_path)?;
        check_cancelled(&cancellation)?;
        if store.replace_checkpoint_with_append(snapshot.version(), &bytes, &append)?
            == CheckpointWrite::Applied
        {
            return Ok(());
        }
    }
}

fn publication_outputs(batch: &mut PublicationBatch) -> Vec<(String, Option<String>, String)> {
    let normalize_pairs = |pairs: &mut Vec<(String, String)>| {
        std::mem::take(pairs)
            .into_iter()
            .map(|(key, source)| (key, None, source))
            .collect::<Vec<_>>()
    };
    match batch {
        PublicationBatch::Primitive(outputs, _checkout) => normalize_pairs(outputs),
        #[cfg(test)]
        PublicationBatch::ResolvedPrimitive(outputs) => normalize_pairs(outputs),
        PublicationBatch::Branch(outputs) => std::mem::take(outputs)
            .into_iter()
            .map(|(primary, alias, source)| (primary, Some(alias), source))
            .collect(),
    }
}

fn check_cancelled(cancellation: &Option<CancellationToken>) -> Result<(), StateError> {
    if cancellation
        .as_ref()
        .is_some_and(|token| token.is_cancelled())
    {
        return Err(StateError::Other("stage publication cancelled".into()));
    }
    Ok(())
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

impl Gremlin {
    pub(super) fn initialize_progress(initial: &mut Map<String, Value>) {
        initial.insert("progress_history_complete".into(), Value::Bool(true));
        initial
            .entry("progress_history")
            .or_insert_with(|| Value::Array(Vec::new()));
    }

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

        let store = self.state.as_ref();
        let path = Self::primitive_output_path(store);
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

    fn primitive_output_path(store: &dyn StateStore) -> Vec<String> {
        let Ok(state) = store
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
        else {
            return Vec::new();
        };
        let mut frame = state.get("cursor");
        let mut path = Vec::new();
        while let Some(sequence) =
            frame.filter(|frame| frame.get("type").and_then(Value::as_str) == Some("sequence"))
        {
            let Some(child) = sequence.get("child") else {
                break;
            };
            path.push("child".into());
            frame = Some(child);
        }
        path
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
        let snapshot = self.state.as_ref().read_checkpoint()?;
        let tree = snapshot.decode_object()?;
        Ok((snapshot, tree))
    }

    #[cfg(test)]
    pub(in crate::executor) fn saved_cursor(&self) -> Option<Value> {
        let (_, mut state) = self
            .observe_cursor_completion()
            .expect("read and decode worker checkpoint");
        state.remove("cursor").filter(|cursor| !cursor.is_null())
    }

    #[cfg(test)]
    pub(in crate::executor) fn assert_saved_parallel_tries(&self, expected: Value) {
        let (_, mut state) = self
            .observe_cursor_completion()
            .expect("read and decode worker checkpoint");
        let tries = state
            .remove("parallel_tries")
            .expect("worker checkpoint must contain parallel tries");
        assert_eq!(tries, expected);
    }

    #[cfg(test)]
    pub(in crate::executor) fn recorded_branch_child_id(&self, name: &str) -> String {
        let (_, state) = self
            .observe_cursor_completion()
            .expect("read and decode worker checkpoint");
        Self::branch_child_id(Self::recorded_root_branch(&state, name))
    }

    #[cfg(test)]
    fn recorded_root_branch<'a>(
        state: &'a Map<String, Value>,
        name: &str,
    ) -> &'a Map<String, Value> {
        state
            .get("cursor")
            .and_then(Value::as_object)
            .and_then(|cursor| cursor.get("branches"))
            .and_then(Value::as_object)
            .and_then(|branches| branches.get(name))
            .and_then(Value::as_object)
            .expect("missing or malformed root branch")
    }

    #[cfg(test)]
    fn branch_child_id(branch: &Map<String, Value>) -> String {
        branch
            .get("cursor_run_id")
            .and_then(Value::as_str)
            .expect("root branch must record a string child ID")
            .to_owned()
    }

    #[cfg(test)]
    pub(in crate::executor) fn assert_recorded_parallel_try_ordinal(
        &self,
        scope: &str,
        expected: u64,
    ) {
        let (_, state) = self
            .observe_cursor_completion()
            .expect("read and decode worker checkpoint");
        let ordinal = state
            .get("parallel_tries")
            .and_then(Value::as_object)
            .and_then(|tries| tries.get(scope))
            .and_then(Value::as_object)
            .and_then(|record| record.get("ordinal"))
            .expect("missing or malformed scoped parallel try ordinal");
        assert_eq!(ordinal, &Value::from(expected));
    }

    #[cfg(test)]
    pub(in crate::executor) fn recorded_branch_preservation(
        &self,
        name: &str,
    ) -> (String, impl FnOnce(&Gremlin) + 'static) {
        let (_, state) = self
            .observe_cursor_completion()
            .expect("read and decode worker checkpoint");
        let branch = Self::recorded_root_branch(&state, name).clone();
        let id = Self::branch_child_id(&branch);
        let name = name.to_owned();
        (id, move |gremlin| {
            let (_, state) = gremlin
                .observe_cursor_completion()
                .expect("read and decode worker checkpoint");
            assert_eq!(Self::recorded_root_branch(&state, &name), &branch);
        })
    }

    #[cfg(test)]
    pub(in crate::executor) fn assert_branch_unfinished(&self, name: &str) {
        let (_, state) = self
            .observe_cursor_completion()
            .expect("read and decode worker checkpoint");
        let branch = state
            .get("cursor")
            .and_then(|cursor| cursor.get("branches"))
            .and_then(|branches| branches.get(name))
            .and_then(Value::as_object)
            .expect("missing or malformed root branch");
        assert_eq!(
            branch.get("done"),
            Some(&Value::Bool(false)),
            "parent accounting must flush before publishing the branch as done"
        );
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
            |current| Ok(((), plan_completion(current, path, Map::new())?)),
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

    #[allow(clippy::type_complexity)]
    pub(in crate::executor) fn prepare_parallel_branches<'a>(
        &self,
        path: &[String],
        children: &'a [Box<dyn GremlinDefinition>],
    ) -> Result<
        Option<(
            usize,
            VecDeque<(
                &'a dyn GremlinDefinition,
                Either<Option<RewindSeed>, (String, bool)>,
            )>,
        )>,
        RunError,
    > {
        let observation = self
            .state
            .as_ref()
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
            .ok();
        let frame = path.iter().fold(
            observation.as_ref().and_then(|state| state.get("cursor")),
            |frame, key| frame.and_then(|frame| frame.get(key)),
        );
        if frame
            .and_then(|frame| frame.get("finalized"))
            .and_then(Value::as_bool)
            == Some(true)
        {
            return Ok(None);
        }
        let branches = frame.and_then(|frame| frame.get("branches"));
        if branches.is_some_and(|branches| !branches.is_object()) {
            return Err(RunError::Message("invalid parallel branches".into()));
        }
        let mut done = HashSet::new();
        let mut pending = VecDeque::new();
        for child in children {
            let name = child.first_stage_name();
            let previous = branches.and_then(|branches| branches.get(name));
            if let Some(frame) = previous {
                if frame.get("type").and_then(Value::as_str) != Some("branch")
                    || frame.get("name").and_then(Value::as_str) != Some(name)
                    || frame.get("done").and_then(Value::as_bool).is_none()
                {
                    return Err(RunError::Message(format!(
                        "invalid branch frame for {name}"
                    )));
                }
            } else {
                self.initialize_parallel_branch(
                    &branch_cursor_path(path, name),
                    branch_cursor_frame(name, None),
                )?;
            }
            let completed = previous
                .and_then(|frame| frame.get("done"))
                .and_then(Value::as_bool)
                == Some(true);
            let seed = RewindSeed::parse(previous, name)?;
            let decision = match previous.and_then(|frame| frame.get("cursor_run_id")) {
                Some(value) => {
                    let id = value.as_str().filter(|id| !id.is_empty()).ok_or_else(|| {
                        RunError::Message(format!("invalid cursor_run_id for branch {name}"))
                    })?;
                    Either::Right((id.to_owned(), completed))
                }
                None if completed => {
                    done.insert(name.to_owned());
                    continue;
                }
                None => Either::Left(seed),
            };
            pending.push_back((child.as_ref(), decision));
        }
        Ok(Some((done.len(), pending)))
    }

    pub(in crate::executor) fn can_resume_parallel_child(&self) -> bool {
        if self
            .state
            .as_ref()
            .read_checkpoint()
            .and_then(|snapshot| snapshot.decode_object())
            .ok()
            .and_then(|state| state.get("cursor").map(|cursor| !cursor.is_null()))
            == Some(true)
        {
            return true;
        }
        // Before the first stage, bootstrap is still pending. Synthesizing a
        // stage cursor would incorrectly skip bootstrap on launch and recovery.
        let state = history::materialize(self.state.as_ref());
        state.get("parallel_admitted").and_then(Value::as_bool) == Some(true)
            && state
                .get("progress_history_complete")
                .and_then(Value::as_bool)
                == Some(true)
            && state
                .get("progress_history")
                .and_then(Value::as_array)
                .is_some_and(Vec::is_empty)
    }

    fn initialize_parallel_branch(&self, path: &[String], frame: Value) -> Result<(), StateError> {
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
            |current| Ok(((), plan_entry(current, path, frame.clone())?)),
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
        let store = self.state.as_ref();
        let mut current = first.clone();
        loop {
            let (result, append) = plan(&mut current)?;
            let bytes = serde_json::to_vec(&current).map_err(StateError::from)?;
            match store.replace_checkpoint_with_append(snapshot.version(), &bytes, &append)? {
                CheckpointWrite::Applied => return Ok(result),
                CheckpointWrite::Conflict => {
                    snapshot = store.read_checkpoint()?;
                    current = snapshot.decode_object()?;
                    if !same_cursor_occurrence_guard(&first, &current, path)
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
                Ok(((), plan_entry(current, path, frame)?))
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
                Ok((ordinal, plan_entry(current, path, frame)?))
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

/// Durable structural frame used to reconstruct ordinary resume dispatch.
pub(in crate::executor) fn cursor_frame(stage: &ExecutorStage) -> Value {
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

pub(in crate::executor) fn sequence_cursor_path(depth: usize) -> Vec<String> {
    vec!["child".into(); depth]
}

pub(in crate::executor) fn branch_cursor_path(parent: &[String], name: &str) -> Vec<String> {
    let mut path = parent.to_vec();
    path.extend(["branches".into(), name.into()]);
    path
}

pub(in crate::executor) fn branch_cursor_frame(name: &str, cursor_run_id: Option<&Value>) -> Value {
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

fn progress_entry(state: &Map<String, Value>, outputs: Map<String, Value>) -> Value {
    let cursor = compact_cursor(state.get("cursor").unwrap_or(&Value::Null));
    serde_json::json!({"cursor": cursor, "outputs": outputs})
}

fn update_stage_timestamp(state: &mut Map<String, Value>, previous: Option<String>) {
    if projection::model_path(state) != previous {
        state.insert("stage_updated_at".into(), now_stamp().into());
    }
}

fn complete_frame(state: &mut Map<String, Value>, path: &[String]) {
    let previous = projection::model_path(state);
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

/// The history entry records the resulting cursor, including the entered frame.
fn plan_entry(
    state: &mut Map<String, Value>,
    path: &[String],
    frame: Value,
) -> Result<CheckpointAppend, StateError> {
    let previous = projection::model_path(state);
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
    history::prepare(state, &entry)
}

/// The history entry records the cursor before its completion transition.
fn plan_completion(
    state: &mut Map<String, Value>,
    path: &[String],
    outputs: Map<String, Value>,
) -> Result<CheckpointAppend, StateError> {
    let entry = progress_entry(state, outputs);
    let append = history::prepare(state, &entry)?;
    complete_frame(state, path);
    Ok(append)
}

/// A retry may merge unrelated state changes, but never a new cursor occurrence.
fn same_cursor_occurrence_guard(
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
fn plan_publication(
    mut state: Map<String, Value>,
    registry: std::collections::HashMap<String, String>,
    targets: Vec<(String, Option<String>, String, String)>,
    path: &[String],
) -> Result<(CheckpointAppend, Vec<u8>), StateError> {
    let outputs = select_output_bindings(&mut state, registry, targets)?;
    let append = plan_completion(&mut state, path, outputs)?;
    Ok((append, serde_json::to_vec(&state)?))
}

fn select_output_bindings(
    state: &mut Map<String, Value>,
    mut registry: std::collections::HashMap<String, String>,
    targets: Vec<(String, Option<String>, String, String)>,
) -> Result<Map<String, Value>, StateError> {
    merge_outputs(state, &mut registry);
    let mut accepted = Map::new();
    for (primary, alias, source, destination) in targets {
        if let Some(alias) = alias {
            if registry.contains_key(&primary) || accepted.contains_key(&primary) {
                continue;
            }
            accepted.insert(primary.clone(), Value::String(destination.clone()));
            if alias != primary && !registry.contains_key(&alias) && !accepted.contains_key(&alias)
            {
                accepted.insert(alias, Value::String(destination));
            }
        } else {
            // Primitive duplicates are checked against the pre-batch bindings only.
            if let Some(existing) = registry.get(&primary) {
                return Err(StateError::Other(
                    DuplicateArtifact {
                        key: primary,
                        existing: existing.clone(),
                        incoming: source,
                    }
                    .to_string(),
                ));
            }
            accepted.insert(primary, Value::String(destination));
        }
    }
    let published = state
        .entry(OUTPUTS)
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| StateError::Other("invalid published output map".into()))?;
    published.extend(accepted.clone());
    Ok(accepted)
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
        CheckpointWrite::Applied
    ));
    Ok(())
}

#[cfg(test)]
pub(in crate::executor) fn commit_completion(
    store: &dyn StateStore,
    path: &[String],
) -> Result<(), StateError> {
    let snapshot = store.read_checkpoint()?;
    let mut state = snapshot.decode_object()?;
    let append = plan_completion(&mut state, path, Map::new())?;
    assert!(matches!(
        store.replace_checkpoint_with_append(
            snapshot.version(),
            &serde_json::to_vec(&state)?,
            &append,
        )?,
        CheckpointWrite::Applied
    ));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::test_harness::GremlinBuilder;

    #[test]
    fn branch_named_child_is_not_a_sequence_slot() {
        let mut state = serde_json::json!({"cursor":{"type":"parallel","branches":{
            "child":{"type":"exec","done":false}
        }}})
        .as_object()
        .unwrap()
        .clone();
        complete_frame(&mut state, &["branches".into(), "child".into()]);
        assert_eq!(state["cursor"]["branches"]["child"]["done"], true);
        assert!(state["cursor"]["branches"].get("child_index").is_none());
    }

    // Preserve the fixture worker identity while replacing only its test payload.
    fn seed_cursor_snapshot(gremlin: &Gremlin, payload: Value) {
        let store = gremlin.state.as_ref();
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
        let store = gremlin.state.as_ref();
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
            let history = history::materialize(store).get("progress_history").cloned();
            assert!(matches!(
                gremlin.initialize_parallel_branch(&path, frame.clone()),
                Err(StateError::Other(message)) if message == "cursor entry occurrence changed"
            ));
            assert_eq!(store.read_checkpoint().unwrap().bytes(), before.bytes());
            assert_eq!(
                history::materialize(store).get("progress_history").cloned(),
                history
            );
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
        let state = gremlin.state.as_ref();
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
        let committed = state.read_checkpoint().unwrap().decode_object().unwrap();
        assert_eq!(committed["cursor"]["child"], frame);
        assert_eq!(
            committed["parallel_tries"]["new-scope"],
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
        let state = gremlin.state.as_ref();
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
        let state = gremlin.state.as_ref();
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
        let (_sandbox, gremlin) = GremlinBuilder::new([]).build();
        let store = gremlin.state.as_ref();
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
        assert_eq!(first["id"], gremlin.id().as_str());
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
        assert_eq!(after["id"], gremlin.id().as_str());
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
        let materialized = history::materialize(store);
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
        let (_sandbox, gremlin) = GremlinBuilder::new([]).build();
        let store = gremlin.state.as_ref();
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
        assert_eq!(first["id"], gremlin.id().as_str());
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
        assert_eq!(advanced["id"], gremlin.id().as_str());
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
