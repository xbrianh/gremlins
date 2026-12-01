//! Invocation-scoped stage boundaries produced by the executor.

use gremlins_magic_bus::{emit_corr_event, CorrId, EventKind};

/// Stage identity: `{scope}/{name}` or just `name` at top level.
pub(crate) fn stage_key(scope: &str, name: &str) -> String {
    if scope.is_empty() {
        name.to_string()
    } else {
        format!("{scope}/{name}")
    }
}

/// Captured before dispatch; dropping the guard also closes aborted futures.
///
/// The process-global bus must outlive every invocation (it is never shut down).
/// Publication retains the bus's intentional panic on poisoned state; it must not
/// be used after a panic has poisoned the bus.
pub(crate) struct StageInvocation {
    pub(crate) stage_run_id: String,
    corr_id: CorrId,
    run_id: String,
    name: String,
    stage_type: String,
}

impl StageInvocation {
    pub(crate) fn enter(run_id: &str, name: &str, stage_type: &str) -> Self {
        Self::enter_turn(run_id, name, stage_type, None)
    }

    pub(crate) fn enter_turn(
        run_id: &str,
        name: &str,
        stage_type: &str,
        turn: Option<&str>,
    ) -> Self {
        let stage_run_id = super::state::token_hex(16);
        let mut corr_id = CorrId::new()
            .with_run(run_id)
            .with_stage(name)
            .with_stage_run_id(&stage_run_id);
        if !stage_type.is_empty() {
            corr_id = corr_id.with_stage_type(stage_type);
        }
        if let Some(turn) = turn.filter(|t| !t.is_empty()) {
            corr_id = corr_id.with_turn_token(turn);
        }
        let invocation = Self {
            corr_id,
            stage_run_id,
            run_id: run_id.to_owned(),
            name: name.to_owned(),
            stage_type: stage_type.to_owned(),
        };
        invocation.publish(true);
        invocation
    }

    pub(crate) fn input_identity(&self) -> crate::clients::execution_input::ExecutionIdentity {
        crate::clients::execution_input::ExecutionIdentity {
            run_id: self.run_id.clone(),
            stage_name: self.name.clone(),
            stage_run_id: self.stage_run_id.clone(),
        }
    }

    pub(crate) fn corr_id(&self) -> CorrId {
        self.corr_id.clone()
    }

    fn publish(&self, active: bool) {
        emit_corr_event(
            &self.corr_id,
            EventKind::StageBoundary {
                id: self.run_id.clone(),
                stage: self.name.clone(),
                stage_run_id: self.stage_run_id.clone(),
                stage_type: self.stage_type.clone(),
                active,
            },
        );
    }
}

impl Drop for StageInvocation {
    fn drop(&mut self) {
        self.publish(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn invocation_corr_id_carries_stage_type() {
        let run = format!("stage-type-{}", super::super::state::token_hex(16));
        let (_subscription, mut events) = gremlins_magic_bus::subscribe_run(&run);
        let invocation = StageInvocation::enter(&run, "worker", "exec");
        assert_eq!(invocation.corr_id().stage_type(), Some("exec"));
        assert_eq!(invocation.corr_id().with_turn(1).stage_type(), Some("exec"));
        let gremlins_magic_bus::Recv::Event(event) =
            tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
                .await
                .expect("timed out waiting for opening boundary")
        else {
            panic!("missing opening boundary");
        };
        assert_eq!(event.corr_id().stage_type(), Some("exec"));
        assert!(matches!(
            event.kind(),
            EventKind::StageBoundary { active: true, .. }
        ));
        drop(invocation);
        let gremlins_magic_bus::Recv::Event(event) =
            tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
                .await
                .expect("timed out waiting for closing boundary")
        else {
            panic!("missing closing boundary");
        };
        assert_eq!(event.corr_id().stage_type(), Some("exec"));
        assert!(matches!(
            event.kind(),
            EventKind::StageBoundary { active: false, .. }
        ));
    }

    #[test]
    fn empty_stage_type_is_omitted() {
        let invocation = StageInvocation::enter("untyped-invocation", "worker", "");
        assert_eq!(invocation.corr_id().stage_type(), None);
    }
}
