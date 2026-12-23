use super::{accounting::AccountingError, state::contracts::StateError, RunError};
use std::sync::Arc;

fn conflict(request_id: &str) -> AccountingError {
    AccountingError::RequestConflict {
        request_id: request_id.to_owned(),
    }
}

#[test]
fn accounting_conflict_identity_survives_sticky_and_stage_wrapping() {
    let sticky = AccountingError::Shared(Arc::new(conflict("request-1")));
    let mut stage = RunError::accounting_failed("A", sticky);
    if let RunError::StageFailed { message, .. } = &mut stage {
        *message = "a reworded diagnostic".into();
    }
    let finish = RunError::Accounting(conflict("request-1"));
    let wrapped_finish = RunError::accounting_failed("finish", conflict("request-1"));
    assert_eq!(stage.accounting_conflict_request_id(), Some("request-1"));
    assert_eq!(
        stage.accounting_conflict_request_id(),
        finish.accounting_conflict_request_id()
    );
    assert_eq!(
        stage.accounting_conflict_request_id(),
        wrapped_finish.accounting_conflict_request_id()
    );
    assert_ne!(
        stage.accounting_conflict_request_id(),
        RunError::Accounting(conflict("request-2")).accounting_conflict_request_id()
    );
}

#[test]
fn diagnostic_text_does_not_classify_an_accounting_conflict() {
    let diagnostic = "conflicting duplicate native usage request";
    let stage = RunError::stage_failed("A", diagnostic);
    let state = RunError::State(StateError::Other(diagnostic.into()));
    assert_eq!(stage.accounting_conflict_request_id(), None);
    assert_eq!(state.accounting_conflict_request_id(), None);
}
