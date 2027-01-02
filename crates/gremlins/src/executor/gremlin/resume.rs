//! Resume planning and publication for an inactive run whose ID lock the caller holds.

use std::sync::Arc;

use serde_json::Value;

use super::str_field;
use super::{history, stage_errors, validate_gremlin_id, Gremlin};
use crate::config;
use crate::definition::StaticDefinition;
use crate::executor::checkout::Checkout;
use crate::executor::RunError;
use crate::stage_spec::node::StageSpec;
use gremlins_state::contracts::{ArtifactRead, StateError, SuccessorWrite};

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
    source: String,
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
                !source.history.is_array()
                    || seed
                        .keys
                        .iter()
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                        != seed.keys.len()
            })
        {
            return Err(invalid());
        }
        Ok(Some(Self(seed)))
    }
}

/// The rewind successor's checkpoint: selected keys and no live invocations.
pub(in crate::executor) fn prepare_rewind_destination(
    planned: &serde_json::Map<String, Value>,
    keys: &[String],
) -> Result<Vec<u8>, String> {
    let mut destination = planned.clone();
    destination.remove(super::ACTIVE_INVOCATIONS);
    destination.remove("finished");
    destination.remove("closed");
    super::artifact_reads::set_listed_keys(&mut destination, keys.iter().cloned().collect());
    serde_json::to_vec(&destination).map_err(|error| error.to_string())
}

const RESUME_CONFLICT: &str = "resume conflict: state changed since planning";

/// The successor carries the run log, token usage and definition snapshot.
const SUCCESSOR_COPIES: [&str; 3] = [
    crate::executor::run_log::RUN_LOG,
    crate::executor::accounting::USAGE_ROWS,
    super::snapshot::DEFINITION,
];

pub(in crate::executor) async fn publish_rewind(
    source: &dyn gremlins_state::contracts::StateStore,
    destination_key: &str,
    expected: &serde_json::Map<String, Value>,
    keys: &[String],
    checkpoint: &[u8],
) -> Result<Box<dyn gremlins_state::contracts::StateStore + Send + Sync>, Box<dyn std::error::Error>>
{
    let (snapshot, observed) = history::read_planning_pair(source).await?;
    if &observed != expected {
        return Err(RESUME_CONFLICT.into());
    }
    let scripts = super::scripts::saved_script_names(source).await?;
    let copies: Vec<_> = SUCCESSOR_COPIES
        .into_iter()
        .chain(scripts.iter().map(String::as_str))
        .collect();
    match source
        .publish_successor(
            destination_key,
            snapshot.version(),
            keys,
            checkpoint,
            &super::checkpoint_summary(&serde_json::from_slice(checkpoint)?),
            &copies,
        )
        .await?
    {
        SuccessorWrite::Published(successor) => Ok(successor),
        SuccessorWrite::Conflict => Err(RESUME_CONFLICT.into()),
    }
}

/// Publish `fields` over the planned state if it is unchanged since planning.
/// Completion is cleared in the same checkpoint replacement.
pub(super) async fn publish_resume(
    store: &dyn gremlins_state::contracts::StateStore,
    expected: &serde_json::Map<String, Value>,
    fields: &serde_json::Map<String, Value>,
) -> Result<(), String> {
    let conflict = || RESUME_CONFLICT.to_owned();
    let (snapshot, observed) = history::read_planning_pair(store)
        .await
        .map_err(|error| error.to_string())?;
    if &observed != expected {
        return Err(conflict());
    }
    let mut destination = snapshot.decode_object().map_err(|e| e.to_string())?;
    destination.extend(fields.clone());
    destination.remove("finished");
    let bytes = serde_json::to_vec(&destination).map_err(|e| e.to_string())?;
    match store
        .replace_checkpoint(
            snapshot.version().clone(),
            bytes.to_vec(),
            &crate::executor::gremlin::checkpoint_summary(&destination),
        )
        .await
        .map_err(|error| error.to_string())?
    {
        gremlins_state::contracts::CheckpointWrite::Applied => Ok(()),
        gremlins_state::contracts::CheckpointWrite::Conflict => Err(conflict()),
    }
}

impl Gremlin {
    pub(super) async fn plan_start_cursor(
        &self,
        stages: &[StageSpec],
        state: &serde_json::Map<String, Value>,
        target: &str,
    ) -> Result<Value, RunError> {
        crate::executor::rewind::start_cursor(
            &|id| self.read_recorded_child(id),
            stages,
            state,
            target,
        )
        .await
        .map_err(RunError::Message)
    }

    pub(super) async fn plan_rewind(
        &self,
        stages: &[StageSpec],
        state: &serde_json::Map<String, Value>,
        target: &str,
    ) -> Result<crate::executor::rewind::RewindPlan, String> {
        crate::executor::rewind::plan(
            &|id| self.read_recorded_child(id),
            &super::ArtifactReader::new(self.state.as_ref()),
            stages,
            state,
            target,
        )
        .await
    }

    /// Select a recorded child's backing once and capture its planning inputs.
    async fn read_recorded_child(
        &self,
        id: String,
    ) -> Result<(serde_json::Map<String, Value>, Vec<String>), String> {
        let id = validate_gremlin_id(&id)?;
        let source = self
            .related_store(id.as_str())
            .await
            .map_err(|e| e.to_string())?;
        let backing = source.as_ref();
        let snapshot = history::read_planning_state(backing)
            .await
            .map_err(|e| e.to_string())?;
        let keys = crate::executor::gremlin::ArtifactReader::new(backing)
            .keys()
            .await
            .map_err(|e| e.to_string())?;
        Ok((snapshot, keys))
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
        let destination = match prepare_rewind_destination(planned, keys) {
            Ok(destination) => destination,
            Err(error) => return Err((Box::new(self), error)),
        };
        let next_location = match super::discovery::next_key(&self.location.1)
            .map(|key| (self.location.0.clone(), key))
        {
            Ok(location) => location,
            Err(error) => return Err((Box::new(self), error.to_owned())),
        };
        let backing = match publish_rewind(
            self.state.as_ref(),
            &next_location.1,
            expected,
            keys,
            &destination,
        )
        .await
        {
            Ok(backing) => backing,
            Err(error) => return Err((Box::new(self), error.to_string())),
        };
        let Self {
            id,
            definition_path,
            definition,
            workdir,
            scratchpad,
            project_root,
            state: predecessor,
            location: _,
            env,
            scripts,
            loop_iter,
            stage_inputs,
            runtime_config,
            resume_cursor: _,
            cancel_token,
            jobs,
            turn_notice_receipts: _,
            interactive_sessions,
            is_daemon_run: _,
            execution_inputs,
            clean_cmds,
            session_access,
            extra_sandbox_roots,
            native_definition,
            accounting: _,
            run_log: _,
            invocation_cleanup: _,
        } = self;
        drop(predecessor);
        Ok(Self {
            id,
            definition_path,
            definition,
            workdir,
            scratchpad,
            project_root,
            state: Arc::from(backing),
            location: next_location,
            env,
            scripts,
            loop_iter,
            stage_inputs,
            runtime_config,
            resume_cursor: None,
            cancel_token,
            jobs,
            turn_notice_receipts: Default::default(),
            interactive_sessions,
            is_daemon_run: false,
            execution_inputs,
            clean_cmds,
            session_access,
            extra_sandbox_roots,
            native_definition,
            accounting: Arc::new(std::sync::OnceLock::new()),
            run_log: None,
            invocation_cleanup: Default::default(),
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
        let expected = match history::read_planning_state(self.state.as_ref()).await {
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
                gremlins_state::contracts::storage_work_scope(
                    retained.clone(),
                    successor.import_retained_inputs(retained.as_ref()),
                )
                .await?;
            }
            if let Some(source) = seed.source_snapshot {
                let store = successor
                    .related_store(&source.source)
                    .await
                    .map_err(|error| RunError::Message(error.to_string()))?;
                let reader = super::ArtifactReader::new(store.as_ref());
                for key in seed.keys {
                    let bytes = reader
                        .read_bound_bytes(&key)
                        .await
                        .map_err(|error| RunError::Message(error.to_string()))?;
                    let uri = gremlins_state::Uri::parse(&key)
                        .map_err(|error| RunError::Message(error.to_string()))?;
                    super::publish_bytes(successor.state.as_ref(), &uri, &bytes)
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
            if ArtifactRead::contains(&super::ArtifactReader::new(self.state.as_ref()), &key)
                .await
                .map_err(|error| RunError::Message(error.to_string()))?
            {
                return Err(RunError::Message(
                    gremlins_state::contracts::DuplicateArtifact { key }.to_string(),
                ));
            }
            let uri = gremlins_state::Uri::parse(&key)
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
        let mut gremlin = Self::open(id)
            .await
            .map_err(|e| format!("gremlin {id}: {e}"))?;
        if gremlin
            .is_chat_for_resume()
            .await
            .map_err(|error| error.to_string())?
        {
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
        gremlin.prepare_opened_resume(requested_stage).await
    }

    async fn prepare_opened_resume(
        self,
        requested_stage: Option<String>,
    ) -> Result<(Gremlin, String, String), String> {
        let id = self.id().to_string();
        let mut gremlin = self;
        let expected_state = history::read_planning_state(gremlin.state.as_ref())
            .await
            .map_err(|error| format!("gremlin {id}: failed to read planning state: {error}"))?;
        let status = str_field(&expected_state, "status");
        if status == "running" {
            return Err(format!("gremlin {id} is already running — use stop first"));
        }
        let resume_with_stage = requested_stage.is_some();
        if status == "done" && !resume_with_stage {
            return Err(format!("gremlin {id} is already done"));
        }
        let (attempt, has_bail) =
            snapshot_attempt_and_bail(gremlin.state.as_ref(), &expected_state)
                .await
                .map_err(|e| format!("gremlin {id}: failed to read bail record: {e}"))?;
        if status != "stopped" && !has_bail && !(status == "done" && resume_with_stage) {
            return Err(format!(
                "gremlin {id} cannot be resumed — status is {status:?}"
            ));
        }

        let definition = load_definition_snapshot(&gremlin).await?;
        // Rewinds must validate the saved cursor before planning or publishing.
        let cursor = expected_state
            .get("cursor")
            .ok_or_else(|| format!("gremlin {id}: no execution cursor to resume"))?;
        crate::executor::run::validate_resume_cursor(&definition.stages, cursor)
            .map_err(|error| format!("gremlin {id}: {error}"))?;

        let mut running = serde_json::Map::new();
        let current_attempt = attempt.unwrap_or_else(|| "1".into());
        running.extend(serde_json::json!({
            "status": "running", "ended_at": null, "exit_code": null,
            "pid": std::process::id(), "pid_recorded_at": crate::core::clock::now_stamp(),
            "attempt": format!("{}-resume-{}", current_attempt, crate::core::entropy::token_hex(2)),
        }).as_object().unwrap().clone());

        let resume_stage = if let Some(target) = requested_stage {
            let plan = gremlin
                .plan_rewind(&definition.stages, &expected_state, &target)
                .await
                .map_err(|error| format!("gremlin {id}: {error}"))?;
            let root_stage = plan.cursor["name"]
                .as_str()
                .expect("planned root")
                .to_owned();
            let keys = plan.keys;
            let mut rewind_state = expected_state.clone();
            rewind_state.extend(running.clone());
            rewind_state.remove("parallel_attempts");
            rewind_state.remove("stage");
            rewind_state.insert("cursor".into(), plan.cursor);
            rewind_state.insert("progress_history".into(), plan.history);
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
                .await
                .map_err(|e| format!("gremlin {id}: failed to publish resume state: {e}"))?;
            stage
        };
        let definition_name = str_field(&expected_state, "kind");
        Ok((gremlin, resume_stage, definition_name))
    }
}

async fn snapshot_attempt_and_bail(
    store: &dyn gremlins_state::contracts::StateStore,
    snapshot: &serde_json::Map<String, Value>,
) -> Result<(Option<String>, bool), StateError> {
    let attempt = stage_errors::checked_suffix(snapshot)?;
    let has_bail = match attempt.as_deref() {
        Some(suffix) => stage_errors::read(store, suffix).await?.is_some(),
        None => false,
    };
    Ok((attempt, has_bail))
}

async fn load_definition_snapshot(gremlin: &Gremlin) -> Result<StaticDefinition, String> {
    super::snapshot::load(gremlin.state.as_ref())
        .await
        .map_err(|error| format!("gremlin {}: {error}", gremlin.id()))
}

#[cfg(test)]
#[path = "ephemeral_tests.rs"]
mod ephemeral_tests;

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use gremlins_state::contracts::StateStore;

    #[tokio::test]
    async fn snapshot_bail_lookup_distinguishes_missing_corrupt_and_unreadable() {
        let _sandbox = crate::test_support::Sandbox::new();
        let id = format!("gr-test-{}", uuid::Uuid::new_v4().simple());
        let store =
            crate::executor::gremlin::persistent_fixture(&id, &serde_json::Map::new()).await;
        let snapshot = serde_json::json!({"id": id, "attempt": 1})
            .as_object()
            .unwrap()
            .clone();
        let empty = store.read_checkpoint().await.unwrap();
        store
            .replace_checkpoint(
                empty.version().clone(),
                serde_json::to_vec(&snapshot).unwrap(),
                &crate::executor::gremlin::checkpoint_summary(&snapshot),
            )
            .await
            .unwrap();
        assert!(
            !snapshot_attempt_and_bail(store.as_ref(), &snapshot)
                .await
                .unwrap()
                .1
        );
        let _obstruction = super::super::obstruct(
            &id,
            gremlins_state::StoredObject::Blob(&super::super::stage_errors::name("1")),
        )
        .await;
        assert!(snapshot_attempt_and_bail(store.as_ref(), &snapshot)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn snapshot_bail_lookup_selects_numeric_attempt_zero() {
        let store = gremlins_state::temporary_store();
        let snapshot = serde_json::json!({"attempt": 0})
            .as_object()
            .unwrap()
            .clone();
        let empty = store.read_checkpoint().await.unwrap();
        store
            .replace_checkpoint(
                empty.version().clone(),
                serde_json::to_vec(&snapshot).unwrap(),
                &crate::executor::gremlin::checkpoint_summary(&snapshot),
            )
            .await
            .unwrap();
        assert!(
            !snapshot_attempt_and_bail(&store, &snapshot)
                .await
                .unwrap()
                .1
        );
        stage_errors::record(&store, "other", "attempt zero")
            .await
            .unwrap();
        assert!(
            snapshot_attempt_and_bail(&store, &snapshot)
                .await
                .unwrap()
                .1
        );
    }

    #[tokio::test]
    async fn stale_resume_snapshot_is_rejected_at_publication_boundary() {
        let store: Box<dyn StateStore + Send + Sync> = Box::new(gremlins_state::temporary_store());
        let original = serde_json::json!({
            "status": "stopped", "stage": "review", "attempt": 1, "kind": "pipeline",
            "finished": true
        })
        .as_object()
        .unwrap()
        .clone();
        let empty = store.read_checkpoint().await.unwrap();
        store
            .replace_checkpoint(
                empty.version().clone(),
                serde_json::to_vec(&original).unwrap(),
                &crate::executor::gremlin::checkpoint_summary(&original),
            )
            .await
            .unwrap();
        let expected = history::materialize(store.as_ref()).await.unwrap();
        assert_eq!(expected["status"], "stopped");
        assert_eq!(expected["stage"], "review");

        stage_errors::record(store.as_ref(), "other", "old attempt")
            .await
            .unwrap();
        let (attempt, has_bail) = snapshot_attempt_and_bail(store.as_ref(), &expected)
            .await
            .unwrap();
        assert!(has_bail);
        let predecessor = store.read_checkpoint().await.unwrap();
        let changed = serde_json::json!({
            "status": "running", "stage": "implement", "attempt": 2, "kind": "changed",
            "finished": true
        })
        .as_object()
        .unwrap()
        .clone();
        assert_eq!(
            store
                .replace_checkpoint(
                    predecessor.version().clone(),
                    serde_json::to_vec(&changed).unwrap(),
                    &crate::executor::gremlin::checkpoint_summary(&changed)
                )
                .await
                .unwrap(),
            gremlins_state::contracts::CheckpointWrite::Applied
        );

        // Bail lookup and all planning fields remain tied to the original attempt.
        assert_eq!(
            snapshot_attempt_and_bail(store.as_ref(), &expected)
                .await
                .unwrap(),
            (attempt.clone(), true)
        );
        assert!(stage_errors::current(store.as_ref())
            .await
            .unwrap()
            .is_none());
        assert_eq!(attempt.as_deref(), Some("1"));
        assert_eq!(expected["kind"], "pipeline");
        let fields = serde_json::json!({"status": "running"})
            .as_object()
            .unwrap()
            .clone();
        assert!(publish_resume(store.as_ref(), &expected, &fields)
            .await
            .is_err());
        let destination = prepare_rewind_destination(&expected, &[]).unwrap();
        let error = publish_rewind(store.as_ref(), "rewind-0002", &expected, &[], &destination)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), RESUME_CONFLICT);
        assert_eq!(history::materialize(store.as_ref()).await.unwrap(), changed);
        let current = history::read_planning_state(store.as_ref()).await.unwrap();
        publish_resume(store.as_ref(), &current, &fields)
            .await
            .unwrap();
        assert!(!store
            .read_checkpoint()
            .await
            .unwrap()
            .decode_object()
            .unwrap()
            .contains_key("finished"));
        assert!(!store
            .read_checkpoint_summary()
            .await
            .unwrap()
            .contains_key("finished"));
    }
}
