use gremlins_magic_bus::EventKind;
use serde_json::{json, Value};

#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub(crate) struct Execution {
    pub run_id: String,
    pub stage_run_id: String,
    // Zero denotes an unpinned native bus identity; never send it as a nonce.
    pub nonce: u64,
}

impl Execution {
    pub(crate) fn input_request(&self, session: &str, req_id: &str) -> Value {
        let mut request = json!({"op":"input", "session_id":session,
            "id":self.run_id, "stage_run_id":self.stage_run_id, "req_id":req_id});
        if self.nonce != 0 {
            request["nonce"] = json!(self.nonce);
        }
        request
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum ChatRoute {
    Execution(Execution),
    Discontinuity { run_id: String },
}

/// Event, correlation turn, and display ownership (not necessarily an input address).
pub(crate) type ChatEvent = (EventKind, Option<String>, Option<ChatRoute>);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_request_serializes_exact_identity_and_only_nonzero_nonce() {
        let mut execution = Execution {
            run_id: "run".into(),
            stage_run_id: "invocation".into(),
            nonce: 0,
        };
        let mut expected = json!({"op":"input", "session_id":"owner",
            "id":"run", "stage_run_id":"invocation", "req_id":"7"});
        assert_eq!(execution.input_request("owner", "7"), expected);
        execution.nonce = 9;
        expected["nonce"] = json!(9);
        assert_eq!(execution.input_request("owner", "7"), expected);
    }
}
