//! Resume planning and publication for an inactive run whose ID lock the caller holds.

use std::sync::Arc;

use serde_json::Value;

use super::{history, stage_errors, validate_gremlin_id, Gremlin};
use crate::config;
use crate::definition::StaticDefinition;
use crate::executor::checkout::Checkout;
use crate::executor::state;
use crate::executor::state::contracts::{ArtifactRead, BindingSelection};
use crate::executor::RunError;
use crate::stage_spec::node::StageSpec;

/// A validated branch seed. Only the resume owner interprets its payload.
pub(in crate::executor) struct RewindSeed(SeedPayload);

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SeedPayload {
    cursor: Value,
    keys: Vec<String>,
    source_snapshot: Option<RewindSource>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RewindSource {
    bindings: std::collections::BTreeMap<String, String>,
    history: Value,
}

impl RewindSeed {
    pub(in crate::executor) fn parse(
        frame: Option<&Value>,
        name: &str,
    ) -> Result<Option<Self>, RunError> {
        let Some(value) = frame.and_then(|frame| frame.get("rewind_seed")) else {
            return Ok(None);
        };
        let invalid = || RunError::Message(format!("invalid rewind_seed for branch {name}"));
        let seed: SeedPayload = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
        if frame.is_some_and(|frame| {
            frame.get("done").and_then(Value::as_bool) != Some(false)
                || frame.get("cursor_run_id").is_some()
        }) || !seed.cursor.is_object()
            || seed.cursor.get("name").and_then(Value::as_str) != Some(name)
            || seed.cursor.get("type").and_then(Value::as_str).is_none()
            || seed.cursor.get("done").and_then(Value::as_bool) != Some(false)
            || seed.source_snapshot.as_ref().is_some_and(|source| {
                let selected: std::collections::BTreeSet<&String> = seed.keys.iter().collect();
                !source.history.is_array()
                    || selected.len() != seed.keys.len()
                    || !selected.into_iter().eq(source.bindings.keys())
            })
        {
            return Err(invalid());
        }
        Ok(Some(Self(seed)))
    }
}

/// The rewind successor's checkpoint: the planned state without live invocations.
pub(in crate::executor) fn prepare_rewind_destination(
    planned: &serde_json::Map<String, Value>,
) -> Result<Vec<u8>, String> {
    let mut destination = planned.clone();
    destination.remove(super::ACTIVE_INVOCATIONS);
    serde_json::to_vec(&destination).map_err(|error| error.to_string())
}

/// The successor carries the run log, token usage and definition snapshot.
const SUCCESSOR_COPIES: [state::contracts::NamespaceCopySlot; 3] = [
    state::contracts::NamespaceCopySlot::SLOT_0,
    state::contracts::NamespaceCopySlot::SLOT_1,
    state::contracts::NamespaceCopySlot::SLOT_2,
];

pub(in crate::executor) async fn publish_rewind(
    source: &dyn state::contracts::StateStore,
    expected: &serde_json::Map<String, Value>,
    keys: &[String],
    checkpoint: &[u8],
) -> Result<Box<dyn state::contracts::StateStore + Send + Sync>, Box<dyn std::error::Error>> {
    let (snapshot, observed) = history::read_planning_pair(source)?;
    if &observed != expected {
        return Err("resume conflict: state changed since planning".into());
    }
    let outputs = observed
        .get(super::artifact_reads::OUTPUTS)
        .and_then(Value::as_object);
    let selections: Vec<_> = keys
        .iter()
        .filter_map(|key| match outputs.and_then(|outputs| outputs.get(key)) {
            Some(Value::String(binding)) => Some(BindingSelection::Supplied {
                key: key.clone(),
                binding: binding.clone(),
            }),
            Some(Value::Null) => None,
            _ => Some(BindingSelection::Base { key: key.clone() }),
        })
        .collect();
    source
        .publish_successor(
            snapshot.version(),
            &selections,
            checkpoint,
            &SUCCESSOR_COPIES,
        )
        .await
}

/// Publish `fields` over the planned state if it is unchanged since planning.
/// The finished marker goes first: a crash between the two leaves a stopped run.
pub(super) fn publish_resume(
    store: &dyn state::contracts::StateStore,
    expected: &serde_json::Map<String, Value>,
    fields: &serde_json::Map<String, Value>,
) -> Result<(), String> {
    let conflict = || "resume conflict: state changed since planning".to_owned();
    let (snapshot, observed) =
        history::read_planning_pair(store).map_err(|error| error.to_string())?;
    if &observed != expected {
        return Err(conflict());
    }
    let mut destination = snapshot.decode_object().map_err(|e| e.to_string())?;
    destination.extend(fields.clone());
    let bytes = serde_json::to_vec(&destination).map_err(|e| e.to_string())?;
    super::FINISHED_SLOT
        .delete(store)
        .map_err(|error| error.to_string())?;
    match store
        .replace_checkpoint(snapshot.version(), &bytes)
        .map_err(|error| error.to_string())?
    {
        state::contracts::CheckpointWrite::Applied => Ok(()),
        state::contracts::CheckpointWrite::Conflict => Err(conflict()),
    }
}

impl Gremlin {
    /// Select a recorded child's backing once and capture its read-only rewind seed.
    pub(in crate::executor) async fn plan_recorded_child(
        id: &str,
        path: &[&StageSpec],
    ) -> Result<(Value, Vec<String>, Value), String> {
        let id = validate_gremlin_id(id)?;
        let source = super::discovery::required(id.as_str()).map_err(|e| e.to_string())?;
        let backing = source.as_ref();
        let snapshot = history::read_planning_state(backing).map_err(|e| e.to_string())?;
        let bindings = crate::executor::gremlin::ArtifactReader::new(backing)
            .read_bindings()
            .await
            .map_err(|e| e.to_string())?;
        crate::executor::rewind::recorded_child_seed(snapshot, bindings, path).await
    }

    /// Consume an unstarted predecessor only after atomic publication selects
    /// its successor. Failure leaves the exact predecessor with its owner.
    async fn rewind(
        self,
        expected: &serde_json::Map<String, Value>,
        planned: &serde_json::Map<String, Value>,
        keys: &[String],
    ) -> Result<Self, (Box<Self>, String)> {
        assert!(
            !self.is_daemon_run,
            "rewind after terminal authority transfer"
        );
        assert!(self.run_log.is_none(), "rewind after log installation");
        assert!(
            self.accounting.get().is_none(),
            "rewind after accounting initialization"
        );
        let destination = match prepare_rewind_destination(planned) {
            Ok(destination) => destination,
            Err(error) => return Err((Box::new(self), error)),
        };
        let backing = match publish_rewind(self.state.as_ref(), expected, keys, &destination).await
        {
            Ok(backing) => backing,
            Err(error) => return Err((Box::new(self), error.to_string())),
        };
        let Self {
            id,
            definition_path,
            model_override,
            definition,
            workdir,
            scratchpad,
            project_root,
            state: predecessor,
            env,
            scripts,
            loop_iter,
            stage_inputs,
            runtime_config,
            resume_cursor: _,
            cancel_token,
            background_commands,
            interactive_sessions,
            is_daemon_run: _,
            execution_inputs,
            clean_cmds,
            enclosing_task_models,
            enclosing_model,
            session_access,
            extra_sandbox_roots,
            native_definition,
            accounting: _,
            run_log: _,
        } = self;
        drop(predecessor);
        Ok(Self {
            id,
            definition_path,
            model_override,
            definition,
            workdir,
            scratchpad,
            project_root,
            state: Arc::from(backing),
            env,
            scripts,
            loop_iter,
            stage_inputs,
            runtime_config,
            resume_cursor: None,
            cancel_token,
            background_commands,
            interactive_sessions,
            is_daemon_run: false,
            execution_inputs,
            clean_cmds,
            enclosing_task_models,
            enclosing_model,
            session_access,
            extra_sandbox_roots,
            native_definition,
            accounting: Arc::new(std::sync::OnceLock::new()),
            run_log: None,
        })
    }

    /// Seed a fresh child's exact attempt, retaining the worker that owns any
    /// failure on either side of the conditional publication boundary.
    pub(in crate::executor) async fn prepare_rewind_child(
        self,
        seed: RewindSeed,
    ) -> Result<Self, (Box<Self>, RunError)> {
        let RewindSeed(seed) = seed;
        // Capture nonhistorical inputs before promoting the child's backing.
        let retained = if seed.source_snapshot.is_none() {
            let keys = match Self::select_child_inputs(
                &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
                &seed.keys,
            )
            .await
            {
                Ok(keys) => keys,
                Err(error) => return Err((Box::new(self), error)),
            };
            match Checkout::new(
                &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
                &keys,
            )
            .await
            {
                Ok(checkout) => Some(checkout),
                Err(error) => return Err((Box::new(self), RunError::Message(error.to_string()))),
            }
        } else {
            None
        };
        let expected = match history::read_planning_state(self.state.as_ref()) {
            Ok(expected) => expected,
            Err(error) => {
                let error = RunError::Message(format!(
                    "gremlin {}: failed to read planning state: {error}",
                    self.id
                ));
                return Err((Box::new(self), error));
            }
        };
        let mut fields = expected.clone();
        fields.insert("cursor".into(), seed.cursor);
        fields.remove("parallel_attempts");
        fields.remove("published_outputs");
        fields.insert(
            "progress_history".into(),
            seed.source_snapshot
                .as_ref()
                .map_or_else(|| serde_json::json!([]), |source| source.history.clone()),
        );
        fields.insert("progress_history_complete".into(), true.into());
        // Fork the new child's backing, never the historical source's.
        let successor = self
            .rewind(&expected, &fields, &[])
            .await
            .map_err(|(child, error)| (child, RunError::Message(error)))?;
        let imported: Result<(), RunError> = async {
            if let Some(retained) = retained {
                // Detached imports retain their source and the enclosing exclusion.
                let retained = Arc::new(retained);
                state::contracts::storage_work_scope(
                    retained.clone(),
                    successor.import_retained_inputs(retained.as_ref()),
                )
                .await?;
            }
            if let Some(source) = seed.source_snapshot {
                for (key, binding) in source.bindings {
                    let uri = crate::artifacts::uri::Uri::parse(&key)
                        .map_err(|error| RunError::Message(error.to_string()))?;
                    super::publish_captured_binding(successor.state.as_ref(), &uri, &binding)
                        .await
                        .map_err(|error| RunError::Message(error.to_string()))?;
                }
            }
            Ok(())
        }
        .await;
        match imported {
            Ok(()) => Ok(successor),
            Err(error) => Err((Box::new(successor), error)),
        }
    }

    async fn import_retained_inputs(&self, retained: &Checkout) -> Result<(), RunError> {
        for key in retained.keys().await {
            let file = retained
                .localized_file(&key)
                .await
                .map_err(|error| RunError::Message(error.to_string()))?;
            if let Ok(existing) = ArtifactRead::data_uri(
                &crate::executor::gremlin::ArtifactReader::new(self.state.as_ref()),
                &key,
            )
            .await
            {
                return Err(RunError::Message(
                    state::contracts::DuplicateArtifact {
                        key,
                        existing,
                        incoming: file.display().to_string(),
                    }
                    .to_string(),
                ));
            }
            let uri = crate::artifacts::uri::Uri::parse(&key)
                .map_err(|error| RunError::Message(error.to_string()))?;
            crate::executor::gremlin::publish_file(self.state.as_ref(), &uri, &file)
                .await
                .map_err(|error| RunError::Message(error.to_string()))?;
        }
        Ok(())
    }

    /// Prepare and publish a resume. The caller holds the ID lock through launch.
    pub(in crate::executor) async fn prepare_resume(
        id: &str,
        requested_stage: Option<String>,
    ) -> Result<(Gremlin, String, String), String> {
        config::init_global().map_err(|error| format!("failed to load config: {error}"))?;
        let mut gremlin = Self::open(id).map_err(|e| format!("gremlin {id}: {e}"))?;
        if gremlin.is_chat_for_resume() {
            return Err(format!(
                "gremlin {id} is a chat gremlin and cannot be resumed"
            ));
        }
        let definition_path = gremlin
            .definition_path
            .as_ref()
            .ok_or_else(|| format!("gremlin {id}: no definition path recorded in state"))?;
        let cfg = Arc::new(
            config::Config::load_for_overlay(&StaticDefinition::overlay_for(definition_path))
                .map_err(|error| error.to_string())?,
        );
        gremlin.install_config(Arc::clone(&cfg));

        let expected_state = history::read_planning_state(gremlin.state.as_ref())
            .map_err(|error| format!("gremlin {id}: failed to read planning state: {error}"))?;
        let status = super::scalar_string(expected_state.get("status"));
        if status == "running" {
            return Err(format!("gremlin {id} is already running — use stop first"));
        }
        let resume_with_stage = requested_stage.is_some();
        if status == "done" && !resume_with_stage {
            return Err(format!("gremlin {id} is already done"));
        }
        let has_bail = snapshot_has_bail(gremlin.state.as_ref(), &expected_state)
            .map_err(|e| format!("gremlin {id}: failed to read bail record: {e}"))?;
        if status != "stopped" && !has_bail && !(status == "done" && resume_with_stage) {
            return Err(format!(
                "gremlin {id} cannot be resumed — status is {status:?}"
            ));
        }

        let definition = load_definition_snapshot(&gremlin)?;
        // Rewinds must validate the saved cursor before planning or publishing.
        let cursor = expected_state
            .get("cursor")
            .ok_or_else(|| format!("gremlin {id}: no execution cursor to resume"))?;
        crate::executor::run::validate_resume_cursor(&definition.stages, cursor)
            .map_err(|error| format!("gremlin {id}: {error}"))?;

        let mut running = serde_json::Map::new();
        let current_attempt = super::scalar_string(expected_state.get("attempt"));
        running.extend(serde_json::json!({
            "status": "running", "ended_at": null, "exit_code": null,
            "pid": std::process::id(), "pid_recorded_at": state::now_stamp(),
            "attempt": format!("{}-resume-{}", if current_attempt.is_empty() { "1" } else { &current_attempt }, state::token_hex(2)),
        }).as_object().unwrap().clone());

        let resume_stage = if let Some(target) = requested_stage {
            let plan = crate::executor::rewind::plan(
                &crate::executor::gremlin::ArtifactReader::new(gremlin.state.as_ref()),
                &definition.stages,
                &expected_state,
                &target,
            )
            .await
            .map_err(|error| format!("gremlin {id}: {error}"))?;
            let root_stage = plan.cursor["name"]
                .as_str()
                .expect("planned root")
                .to_owned();
            let keys = plan.keys;
            let mut rewind_state = expected_state.clone();
            rewind_state.extend(running.clone());
            rewind_state.insert("stage".into(), Value::String(target.clone()));
            rewind_state.insert("exit_code".into(), Value::Null);
            rewind_state.insert("ended_at".into(), Value::Null);
            rewind_state.remove("parallel_attempts");
            rewind_state.insert("cursor".into(), plan.cursor);
            rewind_state.insert("progress_history".into(), plan.history);
            // Old-timeline publications are no longer reachable. Historical
            // positions and provenance remain available for subsequent rewinds.
            rewind_state.remove("published_outputs");
            gremlin = gremlin
                .rewind(&expected_state, &rewind_state, &keys)
                .await
                .map_err(|(_, error)| format!("gremlin {id}: failed to fork state: {error}"))?;
            root_stage
        } else {
            let stage = expected_state["cursor"]["name"]
                .as_str()
                .expect("validated resume cursor")
                .to_owned();
            publish_resume(gremlin.state.as_ref(), &expected_state, &running)
                .map_err(|e| format!("gremlin {id}: failed to publish resume state: {e}"))?;
            stage
        };
        let definition_name = super::scalar_string(expected_state.get("kind"));
        Ok((gremlin, resume_stage, definition_name))
    }
}

fn snapshot_has_bail(
    store: &dyn state::contracts::StateStore,
    snapshot: &serde_json::Map<String, Value>,
) -> Result<bool, String> {
    let attempt = super::scalar_string(snapshot.get("attempt"));
    if attempt.is_empty() {
        return Ok(false);
    }
    stage_errors::read(store, &attempt).map(|error| error.is_some())
}

fn load_definition_snapshot(gremlin: &Gremlin) -> Result<StaticDefinition, String> {
    let bytes = super::snapshot::read(gremlin.state.as_ref()).map_err(|e| {
        format!(
            "gremlin {}: failed to read definition snapshot: {e}",
            gremlin.id()
        )
    })?;
    StaticDefinition::from_expanded_bytes(&bytes, None, None)
        .map_err(|e| format!("gremlin {}: invalid definition snapshot: {e}", gremlin.id()))
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use state::contracts::StateStore;

    #[test]
    fn snapshot_bail_lookup_distinguishes_missing_corrupt_and_unreadable() {
        let id = format!("gr-test-{}", uuid::Uuid::new_v4().simple());
        let (store, _registration) = state::registered_temporary_store(&id);
        let snapshot = serde_json::json!({"attempt": 1})
            .as_object()
            .unwrap()
            .clone();
        let empty = store.read_checkpoint().unwrap();
        store
            .replace_checkpoint(empty.version(), &serde_json::to_vec(&snapshot).unwrap())
            .unwrap();
        assert!(!snapshot_has_bail(store.as_ref(), &snapshot).unwrap());
        let diagnostic = state::DiagnosticSlot::new("1");
        assert!(diagnostic
            .publish_if_absent(store.as_ref(), b"broken json")
            .unwrap());
        assert!(snapshot_has_bail(store.as_ref(), &snapshot).is_err());
        diagnostic.delete(store.as_ref()).unwrap();
        let _obstruction = state::obstruct(&id, state::StoredObject::Diagnostic("1"));
        assert!(snapshot_has_bail(store.as_ref(), &snapshot).is_err());
    }

    #[test]
    fn snapshot_bail_lookup_keeps_the_snapshot_attempt() {
        let store: Box<dyn StateStore + Send + Sync> = Box::new(state::temporary_store());
        let snapshot = serde_json::Map::from_iter([("attempt".into(), Value::from("A"))]);
        let empty = store.read_checkpoint().unwrap();
        store
            .replace_checkpoint(empty.version(), &serde_json::to_vec(&snapshot).unwrap())
            .unwrap();
        stage_errors::record(store.as_ref(), "other", "A detail");
        let predecessor = store.read_checkpoint().unwrap();
        assert_eq!(
            store
                .replace_checkpoint(
                    predecessor.version(),
                    &serde_json::to_vec(&serde_json::Map::from_iter([(
                        "attempt".into(),
                        Value::from("B")
                    )]))
                    .unwrap()
                )
                .unwrap(),
            crate::executor::state::contracts::CheckpointWrite::Applied
        );
        stage_errors::record(store.as_ref(), "security", "B detail");
        assert_eq!(
            stage_errors::current(store.as_ref()).unwrap()["detail"],
            "B detail"
        );
        assert!(snapshot_has_bail(store.as_ref(), &snapshot).unwrap());
        assert_eq!(
            stage_errors::read(store.as_ref(), "A").unwrap().unwrap()["detail"],
            "A detail"
        );
        stage_errors::clear(store.as_ref(), "A").unwrap();
        stage_errors::clear(store.as_ref(), "A").unwrap();
        assert!(!snapshot_has_bail(store.as_ref(), &snapshot).unwrap());
        assert_eq!(
            stage_errors::current(store.as_ref()).unwrap()["detail"],
            "B detail"
        );
        assert!(!snapshot_has_bail(store.as_ref(), &serde_json::Map::new()).unwrap());
    }

    #[tokio::test]
    async fn stale_resume_snapshot_is_rejected_at_publication_boundary() {
        let store: Box<dyn StateStore + Send + Sync> = Box::new(state::temporary_store());
        let original = serde_json::json!({
            "status": "stopped", "stage": "review", "attempt": 1, "kind": "pipeline"
        })
        .as_object()
        .unwrap()
        .clone();
        let empty = store.read_checkpoint().unwrap();
        store
            .replace_checkpoint(empty.version(), &serde_json::to_vec(&original).unwrap())
            .unwrap();
        let expected = history::materialize(store.as_ref());
        assert_eq!(expected["status"], "stopped");
        assert_eq!(expected["stage"], "review");

        stage_errors::record(store.as_ref(), "other", "old attempt");
        assert!(snapshot_has_bail(store.as_ref(), &expected).unwrap());
        let predecessor = store.read_checkpoint().unwrap();
        let changed = serde_json::json!({
            "status": "running", "stage": "implement", "attempt": 2, "kind": "changed"
        })
        .as_object()
        .unwrap()
        .clone();
        assert_eq!(
            store
                .replace_checkpoint(
                    predecessor.version(),
                    &serde_json::to_vec(&changed).unwrap()
                )
                .unwrap(),
            crate::executor::state::contracts::CheckpointWrite::Applied
        );

        // Bail lookup and all planning fields remain tied to the original attempt.
        assert!(snapshot_has_bail(store.as_ref(), &expected).unwrap());
        assert!(stage_errors::current(store.as_ref()).is_none());
        assert_eq!(super::super::scalar_string(expected.get("attempt")), "1");
        assert_eq!(expected["kind"], "pipeline");
        let fields = serde_json::json!({"status": "running"})
            .as_object()
            .unwrap()
            .clone();
        assert!(publish_resume(store.as_ref(), &expected, &fields).is_err());
        let destination = prepare_rewind_destination(&expected).unwrap();
        let error = publish_rewind(store.as_ref(), &expected, &[], &destination)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "resume conflict: state changed since planning"
        );
        assert_eq!(history::materialize(store.as_ref()), changed);
    }
}
