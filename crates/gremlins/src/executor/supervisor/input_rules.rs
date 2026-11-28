//! Pure exact-input validation and receipt bookkeeping.
use std::collections::BTreeMap;

use serde_json::{json, Value};

use super::input_wire::{self, Command, Descriptor};
use crate::clients::execution_input::{Delivery, ExecutionIdentity};

fn is_chat(request: &Value) -> bool {
    request.get("op").and_then(Value::as_str) == Some("chat")
}

pub(super) fn chat_preflight(request: &Value) -> Result<(), String> {
    if [
        "id",
        "nonce",
        "stage",
        "stage_id",
        "execution_id",
        "stage_run_id",
    ]
    .iter()
    .any(|key| request.get(key).is_some())
    {
        return Err("top-level stage-run selectors are not supported; use target with id, nonce, and stage_run_id".into());
    }
    if let Some(message) = input_wire::retired_target_message(request) {
        return Err(message);
    }
    if request
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or("")
        .is_empty()
    {
        return Err("missing 'text' field".into());
    }
    Ok(())
}

pub(super) fn descriptor(request: &Value) -> Result<Descriptor<'_>, String> {
    if is_chat(request) {
        chat_preflight(request)?;
        if let Some(target) = request.get("target") {
            let target = target.as_object().ok_or("target must be an object")?;
            if target
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .is_empty()
            {
                return Err("target.id is required".into());
            }
            if target.get("nonce").and_then(Value::as_u64).unwrap_or(0) == 0 {
                return Err("target.nonce is required".into());
            }
            if target
                .get("stage_run_id")
                .and_then(Value::as_str)
                .filter(|id| !id.trim().is_empty())
                .is_none()
            {
                return Err("target.stage_run_id is required".into());
            }
        }
    }
    input_wire::descriptor(request, |id| {
        crate::executor::gremlin::validate_gremlin_id(id)
            .map(|_| ())
            .map_err(|error| error.to_string())
    })
}

pub(super) fn bound_error(request: &Value, message: &str) -> Value {
    json!({"type":"error", "message":message, "req_id":request.get("req_id")})
}

pub(super) fn error(request: &Value, message: &str) -> Value {
    let mut frame = json!({"type":"error", "message":message});
    if !is_chat(request) || request.get("req_id").is_some() {
        frame["req_id"] = request.get("req_id").cloned().unwrap_or(Value::Null);
    }
    frame
}

pub(super) fn input_bound(identity: &ExecutionIdentity, request: &Value) -> Value {
    json!({"type":"input_bound", "id":identity.run_id,
        "stage":identity.stage_name, "stage_run_id":identity.stage_run_id,
        "req_id":request.get("req_id")})
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum CommandAction<'a> {
    Detach,
    Close,
    Enqueue(Command<'a>),
    Reject(Value),
}

pub(super) fn command_action<'a>(
    request: &'a Value,
    pending: &PendingReceipts,
    output_capacity: usize,
) -> CommandAction<'a> {
    if request.get("cmd").and_then(Value::as_str) == Some("detach") {
        return CommandAction::Detach;
    }
    if output_capacity < 2 {
        return CommandAction::Close;
    }
    match pending.command(request) {
        Ok(command) => CommandAction::Enqueue(command),
        Err(frame) => CommandAction::Reject(frame),
    }
}

pub(super) fn validate_wire(request: &Value) -> Result<(), Value> {
    input_wire::required(request, "req_id")
        .map(|_| ())
        .map_err(|message| bound_error(request, &message))
}

#[derive(Debug, Default)]
pub(super) struct PendingReceipts {
    next_token: u64,
    pending: BTreeMap<u64, Value>,
}

impl PendingReceipts {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn len(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub(super) fn command<'a>(&self, request: &'a Value) -> Result<Command<'a>, Value> {
        if self.len() >= 32 {
            return Err(bound_error(request, "too many pending input receipts"));
        }
        input_wire::command(request).map_err(|message| bound_error(request, &message))
    }

    pub(super) fn queued(&mut self, req_id: Value) -> (u64, Value) {
        let token = self.next_token;
        self.next_token = self
            .next_token
            .checked_add(1)
            .expect("input receipt token exhausted");
        self.pending.insert(token, req_id.clone());
        (token, json!({"type":"queued", "req_id":req_id}))
    }

    pub(super) fn settled(&mut self, token: u64, delivery: Delivery) -> Option<Value> {
        let req_id = self.pending.remove(&token)?;
        let kind = if delivery == Delivery::Delivered {
            "delivered"
        } else {
            "dropped"
        };
        Some(json!({"type":kind, "req_id":req_id}))
    }

    /// The adapter must drain original receipt results before revoking.
    pub(super) fn revoke(&mut self) -> Vec<Value> {
        let mut frames: Vec<_> = std::mem::take(&mut self.pending)
            .into_values()
            .map(|req_id| json!({"type":"dropped", "req_id":req_id}))
            .collect();
        frames.push(json!({"type":"ended"}));
        frames
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> Value {
        json!({"op":"input", "req_id":"r", "id":"run", "stage_run_id":"invocation", "nonce":7})
    }

    fn chat(target: Value) -> Value {
        json!({"op":"chat", "text":"fix", "req_id":"r", "target":target})
    }

    #[test]
    fn command_actions_preserve_detach_capacity_limit_validation_precedence() {
        let mut pending = PendingReceipts::new();
        let request = json!({"cmd":"message", "req_id":"r", "text":"fix"});
        for capacity in [2, 64] {
            assert_eq!(
                command_action(&request, &pending, capacity),
                CommandAction::Enqueue(Command::Message {
                    req_id: "r",
                    text: "fix"
                })
            );
        }
        assert!(pending.is_empty());
        for i in 0..32 {
            pending.queued(json!(i));
        }
        assert_eq!(
            command_action(&json!({"cmd":"detach", "stage_id":null}), &pending, 0),
            CommandAction::Detach
        );
        for capacity in [0, 1] {
            assert_eq!(
                command_action(&request, &pending, capacity),
                CommandAction::Close
            );
        }
        assert_eq!(
            command_action(&json!({"req_id":"r"}), &pending, 2),
            CommandAction::Reject(
                json!({"type":"error", "req_id":"r", "message":"too many pending input receipts"})
            )
        );
        let empty = PendingReceipts::new();
        let invalid = json!({"cmd":"other", "req_id":"r"});
        assert_eq!(
            command_action(&invalid, &empty, 2),
            CommandAction::Reject(empty.command(&invalid).unwrap_err())
        );
        assert_eq!(pending.len(), 32);
    }

    #[test]
    fn chat_preflight_preserves_precedence_even_without_target() {
        for key in [
            "id",
            "nonce",
            "stage",
            "stage_id",
            "execution_id",
            "stage_run_id",
        ] {
            let mut request = chat(json!({"execution_id":null}));
            request[key] = Value::Null;
            request["text"] = Value::Null;
            assert_eq!(chat_preflight(&request).unwrap_err(),
                "top-level stage-run selectors are not supported; use target with id, nonce, and stage_run_id");
        }
        for text in [
            Value::Null,
            json!(false),
            json!(3),
            json!(""),
            json!([]),
            json!({}),
        ] {
            assert_eq!(
                chat_preflight(&json!({"op":"chat", "text":text})).unwrap_err(),
                "missing 'text' field"
            );
        }
        assert!(chat_preflight(&json!({"op":"chat", "text":" \n "})).is_ok());
        assert!(chat_preflight(&json!({"op":"chat", "text":"fix", "context":"x"})).is_ok());
        assert_eq!(
            descriptor(&chat(Value::Null)).unwrap_err(),
            "target must be an object"
        );
        assert_eq!(
            descriptor(&chat(json!({}))).unwrap_err(),
            "target.id is required"
        );
        assert_eq!(
            descriptor(&chat(json!({"id":"bad/id"}))).unwrap_err(),
            "target.nonce is required"
        );
        assert_eq!(
            descriptor(&chat(json!({"id":"bad/id", "nonce":7}))).unwrap_err(),
            "target.stage_run_id is required"
        );
    }

    #[test]
    fn retired_aliases_on_every_route() {
        for key in ["stage_id", "execution_id"] {
            let top = format!("retired '{key}' field; use 'stage_run_id'");
            let nested = format!("target.{key} is retired; use target.stage_run_id");
            let mut inline = request();
            inline[key] = Value::Null;
            assert_eq!(descriptor(&inline).unwrap_err(), top);
            let mut targeted = json!({"op":"input", "target":{}});
            targeted["target"][key] = Value::Null;
            assert_eq!(descriptor(&targeted).unwrap_err(), nested);
            targeted["op"] = json!("chat");
            assert_eq!(chat_preflight(&targeted).unwrap_err(), nested);
            assert_eq!(descriptor(&targeted).unwrap_err(), nested);
            for request in [inline, targeted] {
                let error = PendingReceipts::new().command(&request).unwrap_err();
                assert_eq!(
                    error["message"],
                    input_wire::retired_target_message(&request).unwrap()
                );
            }
        }
    }

    #[test]
    fn descriptor_validation_table_and_canonical_id_precedence() {
        for (request, message) in [
            (json!(null), "input request must be an object"),
            (json!({"extra":true}), "unsupported input field 'extra'"),
            (
                json!({"target":null}),
                "target must be a flat descriptor object",
            ),
            (
                json!({"target":{"target":{}}}),
                "target must be a flat descriptor object",
            ),
            (
                json!({"target":{},"id":null}),
                "'id' conflicts with target descriptor",
            ),
            (
                json!({"target":{"extra":true}}),
                "unsupported input target field 'extra'",
            ),
            (json!({"nonce":0}), "missing or invalid 'nonce'"),
            (json!({}), "missing or invalid 'id'"),
            (json!({"id":"run"}), "missing or invalid 'stage_run_id'"),
            (
                json!({"id":"run", "stage_run_id":"s", "stage":null}),
                "missing or invalid 'stage'",
            ),
        ] {
            assert_eq!(descriptor(&request).unwrap_err(), message, "{request}");
        }
        let expected = crate::executor::gremlin::validate_gremlin_id("bad/id")
            .unwrap_err()
            .to_string();
        for request in [
            json!({"id":"bad/id"}),
            json!({"target":{"id":"bad/id"}}),
            chat(json!({"id":"bad/id", "nonce":7, "stage_run_id":"s"})),
        ] {
            assert_eq!(descriptor(&request).unwrap_err(), expected);
        }
    }

    #[test]
    fn pending_limit_precedes_command_validation_and_settlement_frees_capacity() {
        let mut pending = PendingReceipts::new();
        assert!(pending.is_empty());
        let request = json!({"cmd":"message", "req_id":"r", "text":" fix "});
        for i in 0..32 {
            assert!(pending.command(&request).is_ok());
            assert_eq!(
                pending.queued(json!(i)),
                (i, json!({"type":"queued", "req_id":i}))
            );
        }
        assert_eq!(pending.len(), 32);
        for request in [request.clone(), json!({"stage_id":null})] {
            assert_eq!(
                pending.command(&request).unwrap_err(),
                error(&request, "too many pending input receipts")
            );
        }
        assert_eq!(
            pending.settled(0, Delivery::Delivered),
            Some(json!({"type":"delivered", "req_id":0}))
        );
        assert!(pending.command(&request).is_ok());
        assert_eq!(pending.len(), 31);
        for token in 1..32 {
            assert_eq!(
                pending.settled(token, Delivery::Delivered),
                Some(json!({"type":"delivered", "req_id":token}))
            );
        }
        assert!(pending.is_empty());
    }

    #[test]
    fn duplicate_request_ids_settle_independently_and_revoke_does_not_retarget() {
        let mut pending = PendingReceipts::default();
        let (delivered, _) = pending.queued(json!("same"));
        let (dropped, _) = pending.queued(json!("same"));
        let (unresolved, _) = pending.queued(Value::Null);
        let (also_unresolved, _) = pending.queued(json!("held"));
        assert_ne!(delivered, dropped);
        assert_eq!(
            pending.settled(delivered, Delivery::Delivered),
            Some(json!({"type":"delivered", "req_id":"same"}))
        );
        assert_eq!(
            pending.settled(dropped, Delivery::NotDelivered),
            Some(json!({"type":"dropped", "req_id":"same"}))
        );
        assert_eq!(pending.settled(delivered, Delivery::NotDelivered), None);
        assert_eq!(
            pending.revoke(),
            vec![
                json!({"type":"dropped", "req_id":null}),
                json!({"type":"dropped", "req_id":"held"}),
                json!({"type":"ended"})
            ]
        );
        assert!(pending.is_empty());
        assert_eq!(pending.settled(unresolved, Delivery::Delivered), None);
        let (successor, _) = pending.queued(json!("successor"));
        assert!(successor > also_unresolved);
        assert_eq!(pending.settled(also_unresolved, Delivery::Delivered), None);
        assert_eq!(pending.settled(unresolved, Delivery::Delivered), None);
        assert_eq!(pending.len(), 1);
        assert_eq!(
            pending.revoke(),
            vec![
                json!({"type":"dropped", "req_id":"successor"}),
                json!({"type":"ended"})
            ]
        );
    }

    #[test]
    fn command_decoding_and_errors_are_wire_exact() {
        let pending = PendingReceipts::new();
        for cmd in ["message", "pause", "step", "resume", "bail"] {
            let request = json!({"cmd":cmd, "req_id":" r ", "text":" fix "});
            assert_eq!(
                pending.command(&request).unwrap(),
                input_wire::command(&request).unwrap()
            );
        }
        for request in [
            json!(null),
            json!({}),
            json!({"req_id":"r"}),
            json!({"req_id":"r", "cmd":"message"}),
            json!({"req_id":"r", "cmd":"other"}),
        ] {
            assert_eq!(
                pending.command(&request).unwrap_err(),
                error(&request, &input_wire::command(&request).unwrap_err())
            );
        }
        for key in ["target", "id", "stage", "stage_run_id", "nonce"] {
            let mut request = json!({"cmd":"pause", "req_id":"r"});
            request[key] = Value::Null;
            assert_eq!(
                pending.command(&request).unwrap_err()["message"],
                format!("'{key}' is not allowed on a bound input command")
            );
        }
    }
}
