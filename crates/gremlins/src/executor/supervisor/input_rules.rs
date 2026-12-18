//! Pure exact-input validation and receipt bookkeeping.
use std::collections::BTreeMap;

use serde_json::{json, Value};

use super::input_wire::{self, Command, Descriptor};
use crate::clients::execution_input::Delivery;

fn is_chat(request: &Value) -> bool {
    request.get("op").and_then(Value::as_str) == Some("chat")
}

pub(super) fn chat_preflight(request: &Value) -> Result<(), String> {
    if request.get("wake").and_then(Value::as_bool) == Some(true) {
        if request.get("target").is_some() || request.get("nonce").is_some() {
            return Err("wake cannot target an execution".into());
        }
        if request.get("text").is_some() {
            return Err("wake cannot include text".into());
        }
        return Ok(());
    }
    if request
        .get("target")
        .is_some_and(|target| !target.is_string())
    {
        return Err(
            "use 'target' CorrId string with 'r' and 'x' segments, not a non-string value".into(),
        );
    }
    if request.get("target").is_none() && request.get("nonce").is_some() {
        return Err("missing 'target' CorrId string; use 'target' with 'r' and 'x' segments and top-level 'nonce'".into());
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

pub(super) fn descriptor(request: &Value) -> Result<Descriptor, String> {
    if is_chat(request) {
        chat_preflight(request)?;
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

pub(super) fn input_bound(request: &Value) -> Value {
    json!({"type":"input_bound", "target":request.get("target"),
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
        json!({"op":"input", "req_id":"r", "target":"r:run:x:invocation", "nonce":7})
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
        let request = json!({"op":"chat", "nonce":7, "text":null});
        let expected = "missing 'target' CorrId string; use 'target' with 'r' and 'x' segments and top-level 'nonce'";
        assert_eq!(chat_preflight(&request).unwrap_err(), expected);
        assert_eq!(descriptor(&request).unwrap_err(), expected);
        for target in [Value::Null, json!(42), json!(false), json!([])] {
            let request = json!({"op":"chat", "target":target, "text":null});
            let expected =
                "use 'target' CorrId string with 'r' and 'x' segments, not a non-string value";
            assert_eq!(chat_preflight(&request).unwrap_err(), expected);
            assert_eq!(descriptor(&request).unwrap_err(), expected);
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
        for (request, accepted) in [
            (json!({"op":"chat", "wake":true}), true),
            (json!({"op":"chat", "wake":false}), false),
            (json!({"op":"chat", "wake":true, "text":""}), false),
            (json!({"op":"chat", "wake":true, "text":"hello"}), false),
        ] {
            assert_eq!(chat_preflight(&request).is_ok(), accepted, "{request}");
        }
    }

    #[test]
    fn legacy_keys_are_unsupported_descriptor_fields_not_chat_preflight_errors() {
        let object = "use 'target' CorrId string with 'r' and 'x' segments, not a non-string value";
        for key in ["id", "stage", "stage_id", "execution_id", "stage_run_id"] {
            for target in [
                None,
                Some(json!({"id":"run", "nonce":7})),
                Some(json!("r:run:x:invocation")),
            ] {
                for value in [Value::Null, json!("old")] {
                    let mut request = json!({"op":"chat", "text":"fix", "nonce":7});
                    if let Some(target) = &target {
                        request["target"] = target.clone();
                    }
                    request[key] = value;
                    if target.as_ref().is_some_and(Value::is_string) {
                        assert!(chat_preflight(&request).is_ok());
                        assert_eq!(
                            descriptor(&request).unwrap_err(),
                            format!("unsupported input field '{key}'")
                        );
                    } else {
                        let expected = if target.is_none() {
                            "missing 'target' CorrId string; use 'target' with 'r' and 'x' segments and top-level 'nonce'"
                        } else {
                            object
                        };
                        assert_eq!(chat_preflight(&request).unwrap_err(), expected);
                        assert_eq!(descriptor(&request).unwrap_err(), expected);
                    }
                }
            }
            let mut input = request();
            input[key] = Value::Null;
            assert_eq!(
                descriptor(&input).unwrap_err(),
                format!("unsupported input field '{key}'")
            );
        }
        for target in [
            json!({}),
            json!({"id":"run", "stage_run_id":"invocation", "nonce":7}),
            json!({"execution_id":null}),
        ] {
            let mut request = chat(target);
            request["text"] = Value::Null;
            assert_eq!(chat_preflight(&request).unwrap_err(), object);
            assert_eq!(descriptor(&request).unwrap_err(), object);
            request["op"] = json!("input");
            request.as_object_mut().unwrap().remove("text");
            assert_eq!(
                descriptor(&request).unwrap_err(),
                "missing or invalid 'target'; use 'target' CorrId string"
            );
        }
    }

    #[test]
    fn invalid_fields_and_targets_preserve_request_ids_in_error_frames() {
        for op in ["input", "chat"] {
            let mut base = json!({"op":op, "req_id":"r", "target":"r:run:x:invocation", "nonce":7});
            if op == "chat" {
                base["text"] = json!("fix");
            }
            let mut invalid = Vec::new();
            for key in ["id", "stage", "stage_id", "execution_id", "stage_run_id"] {
                let mut request = base.clone();
                request[key] = Value::Null;
                invalid.push(request);
            }
            for target in [
                Value::Null,
                json!(false),
                json!(true),
                json!(3),
                json!(1.5),
                json!([]),
                json!({}),
                json!({"id":"run", "stage_run_id":"invocation"}),
            ] {
                let mut request = base.clone();
                request["target"] = target;
                invalid.push(request);
            }
            for request in invalid {
                let message = descriptor(&request).unwrap_err();
                let frame = error(&request, &message);
                assert_eq!(frame["type"], "error");
                assert_eq!(frame["req_id"], "r");
                let message = frame["message"].as_str().unwrap();
                if let Some(key) = ["id", "stage", "stage_id", "execution_id", "stage_run_id"]
                    .into_iter()
                    .find(|key| request.get(key).is_some())
                {
                    assert_eq!(message, format!("unsupported input field '{key}'"));
                } else {
                    assert!(message.contains("use 'target' CorrId string"), "{frame}");
                }
                assert!(frame.get("target").is_none());
            }
        }
    }

    #[test]
    fn descriptor_validation_table_and_canonical_id_precedence() {
        for (request, message) in [
            (json!(null), "input request must be an object"),
            (json!([]), "input request must be an object"),
            (
                json!({"extra":true, "nonce":0}),
                "unsupported input field 'extra'",
            ),
            (json!({"nonce":0}), "missing or invalid 'nonce'"),
            (
                json!({}),
                "missing or invalid 'target'; use 'target' CorrId string",
            ),
            (
                json!({"target":null}),
                "missing or invalid 'target'; use 'target' CorrId string",
            ),
            (
                json!({"target":" "}),
                "missing or invalid 'target'; use 'target' CorrId string",
            ),
            (
                json!({"target":"x:invocation"}),
                "target CorrId requires 'r' segment",
            ),
            (
                json!({"target":"r:run"}),
                "target CorrId requires 'x' segment",
            ),
            (
                json!({"target":"r:run:s:build"}),
                "target CorrId requires 'x' segment",
            ),
            (
                json!({"target":"x:invocation:r:run"}),
                "invalid target CorrId 'x:invocation:r:run': segment tags out of order",
            ),
            (
                json!({"target":"r:run:r:other:x:invocation"}),
                "invalid target CorrId 'r:run:r:other:x:invocation': duplicate segment tag",
            ),
            (
                json!({"target":"r:run:k:task:x:invocation"}),
                "unsupported target CorrId segment 'k'",
            ),
            (
                chat(Value::Null),
                "use 'target' CorrId string with 'r' and 'x' segments, not a non-string value",
            ),
            (chat(json!("r:run")), "target CorrId requires 'x' segment"),
            (
                chat(json!("r:run:x:invocation")),
                "missing or invalid 'nonce'",
            ),
        ] {
            assert_eq!(descriptor(&request).unwrap_err(), message, "{request}");
        }
        for run in ["bad/id", "bad..id", " bad ", "bad:run"] {
            let expected = crate::executor::gremlin::validate_gremlin_id(run)
                .unwrap_err()
                .to_string();
            for with_execution in [false, true] {
                let mut target = crate::events::CorrId::new().with_run(run);
                if with_execution {
                    target = target.with_stage_run_id("invocation");
                }
                for request in [
                    json!({"op":"input", "target":target.to_string()}),
                    chat(json!(target.to_string())),
                ] {
                    // Canonical run validation wins over missing x and chat nonce.
                    assert_eq!(descriptor(&request).unwrap_err(), expected, "{request}");
                }
            }
        }
    }

    #[test]
    fn descriptors_own_targets_and_validate_optional_nonce() {
        for stage in [None, Some(" build:α\\ ")] {
            let mut target = crate::events::CorrId::new().with_run("run_1.child-2");
            if let Some(stage) = stage {
                target = target.with_stage(stage);
            }
            target = target.with_stage_run_id(" invocation:β\\ ");
            for nonce in [None, Some(1), Some(u64::MAX)] {
                for op in ["input", "chat"] {
                    let mut request = request();
                    request["op"] = json!(op);
                    request["target"] = json!(target.to_string());
                    request.as_object_mut().unwrap().remove("nonce");
                    if let Some(nonce) = nonce {
                        request["nonce"] = json!(nonce);
                    }
                    if op == "chat" {
                        request["text"] = json!("fix");
                    }
                    if op == "chat" && nonce.is_none() {
                        assert_eq!(
                            descriptor(&request).unwrap_err(),
                            "missing or invalid 'nonce'"
                        );
                        continue;
                    }
                    let actual = descriptor(&request).unwrap();
                    drop(request);
                    assert_eq!(actual.run_id(), "run_1.child-2");
                    assert_eq!(actual.stage_run_id(), " invocation:β\\ ");
                    assert_eq!(actual.stage(), stage);
                    assert_eq!(actual.nonce, nonce);
                }
            }
        }
        for nonce in [
            Value::Null,
            json!(false),
            json!(true),
            json!("1"),
            json!(0),
            json!(-1),
            json!(1.0),
            json!(1.5),
            json!([]),
            json!({}),
            json!(18446744073709551616.0_f64),
        ] {
            for op in ["input", "chat"] {
                let mut request = chat(json!("r:bad/id"));
                request["op"] = json!(op);
                if op == "input" {
                    request.as_object_mut().unwrap().remove("text");
                }
                request["nonce"] = nonce.clone();
                assert_eq!(
                    descriptor(&request).unwrap_err(),
                    "missing or invalid 'nonce'",
                    "{request}"
                );
            }
        }
    }

    #[test]
    fn input_bound_echoes_only_original_target_and_request_id() {
        let target = r"r:run:s: build\:α\\ :x: invocation\:β\\ ";
        for req_id in [
            Value::Null,
            json!(" padded "),
            json!(42),
            json!({"nested":[1, false]}),
        ] {
            let request = json!({"target":target, "req_id":req_id, "nonce":7,
                "id":"old", "stage":"old", "stage_id":"old",
                "execution_id":"old", "stage_run_id":"old", "extra":true});
            assert_eq!(
                input_bound(&request),
                json!({"type":"input_bound", "target":target, "req_id":req_id})
            );
        }
        assert_eq!(
            input_bound(&json!({})),
            json!({"type":"input_bound", "target":null, "req_id":null})
        );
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
}
