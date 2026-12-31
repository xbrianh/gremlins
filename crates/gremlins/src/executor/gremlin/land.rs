//! Isolated land preparation for one validated, persisted attempt.

use std::collections::HashMap;
use std::sync::Arc;

use super::{scripts, snapshot, view, GremlinStatus};
use crate::artifacts::resolve::resolve_checkout_keys;
use crate::definition::Exec;
use crate::executor::checkout::Checkout;
use crate::executor::exec_runner::{exec_prepare_err, prepare_exec};
use crate::executor::state::contracts::StateError;
use crate::executor::state::contracts::{ArtifactRead, StateStore};
use crate::executor::RunError;

/// A selected land attempt, without runtime initialization or recovery.
/// Its private backing is used for all committed reads and script selection.
pub struct LandPreparation {
    store: Box<dyn StateStore + Send + Sync>,
    status: GremlinStatus,
}

impl LandPreparation {
    pub async fn open(id: &str) -> Result<Self, RunError> {
        let (id, store, _, tree) = view::open_run_state(id).await?;
        let status = view::persisted_status(id.as_str(), store.as_ref(), &tree).await?;
        Ok(Self { store, status })
    }

    /// Status captured when the attempt was selected.
    pub fn status_view(&self) -> &GremlinStatus {
        &self.status
    }

    pub async fn definition_bytes(&self) -> Result<Vec<u8>, StateError> {
        snapshot::read(self.store.as_ref()).await
    }

    pub async fn materialize_scripts(&self) -> Result<Arc<tempfile::TempDir>, RunError> {
        scripts::materialize_scripts(self.store.as_ref()).await
    }

    /// Resolve commands against committed content and an exact, private checkout.
    /// Filepath substitutions refer to temporary copies; edits are never published.
    pub async fn prepare(&self, exec: &Exec) -> Result<LandPrepared, RunError> {
        let framework_subs = HashMap::new();
        let (mut keys, inputs) = resolve_checkout_keys(
            &crate::executor::gremlin::ArtifactReader::new(self.store.as_ref()),
            &exec.interpolation_map,
            &exec.outputs_map,
            &exec.options,
            "",
            &framework_subs,
        )
        .await
        .map_err(|error| RunError::artifact_resolution(error, &exec.name))?;
        for key in inputs {
            if ArtifactRead::contains(
                &crate::executor::gremlin::ArtifactReader::new(self.store.as_ref()),
                &key,
            )
            .await
            .map_err(|error| RunError::Message(error.to_string()))?
            {
                keys.push(key);
            }
        }
        let checkout = Checkout::new(
            &crate::executor::gremlin::ArtifactReader::new(self.store.as_ref()),
            &keys,
        )
        .await
        .map_err(|error| RunError::stage_failed(&exec.name, error))?;
        let prepared = prepare_exec(
            exec,
            &crate::executor::gremlin::ArtifactReader::new(self.store.as_ref()),
            &checkout,
            "",
            &framework_subs,
        )
        .await
        .map_err(|error| exec_prepare_err(error, &exec.name))?;
        Ok(LandPrepared {
            commands: prepared.cmds,
            substitution_env: prepared.substitution_env,
            timeout: prepared.timeout,
            _checkout: checkout,
        })
    }
}

/// Shell parameters and the private temporary files they reference.
/// Keep this owner alive through shell completion; dropping it removes the checkout.
pub struct LandPrepared {
    commands: Vec<String>,
    substitution_env: HashMap<String, String>,
    timeout: Option<f64>,
    _checkout: Checkout,
}

impl LandPrepared {
    pub fn commands(&self) -> &[String] {
        &self.commands
    }

    pub fn substitution_env(&self) -> &HashMap<String, String> {
        &self.substitution_env
    }

    pub fn timeout(&self) -> Option<f64> {
        self.timeout
    }
}
