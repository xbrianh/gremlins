//! Synchronous wire decoding, independent of execution input delivery.
use serde_json::Value;
use std::str::FromStr;

use crate::events::CorrId;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Descriptor {
    target: CorrId,
    pub nonce: Option<u64>,
}

impl Descriptor {
    /// # Panics
    /// Panics if the decoder's validated `r` segment invariant is broken.
    pub(super) fn run_id(&self) -> &str {
        self.target.run().expect("validated input run")
    }

    /// # Panics
    /// Panics if the decoder's validated `x` segment invariant is broken.
    pub(super) fn stage_run_id(&self) -> &str {
        self.target
            .stage_run_id()
            .expect("validated input execution")
    }

    pub(super) fn stage(&self) -> Option<&str> {
        self.target.stage()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Command<'a> {
    Message {
        req_id: &'a str,
        text: &'a str,
    },
    Pause {
        req_id: &'a str,
    },
    Step {
        req_id: &'a str,
    },
    Resume {
        req_id: &'a str,
    },
    Bail {
        req_id: &'a str,
        reason: Option<&'a str>,
    },
}

pub(super) fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str, String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| format!("missing or invalid '{key}'"))
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ChatRequest<'a> {
    Prompt(&'a str),
    Correction {
        descriptor: Box<Descriptor>,
        text: &'a str,
    },
}

pub(super) fn chat_request(
    request: &Value,
    validate_id: impl FnOnce(&str) -> Result<(), String>,
) -> Result<ChatRequest<'_>, String> {
    if request.get("target").is_some() || request.get("nonce").is_some() {
        let (descriptor, text) = exact_request(request, validate_id)?;
        Ok(ChatRequest::Correction {
            descriptor: Box::new(descriptor),
            text: text.ok_or("missing or invalid 'text'")?,
        })
    } else {
        let text = request
            .get("text")
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .ok_or("missing 'text' field")?;
        Ok(ChatRequest::Prompt(text))
    }
}

pub(super) fn descriptor(
    request: &Value,
    validate_id: impl FnOnce(&str) -> Result<(), String>,
) -> Result<Descriptor, String> {
    exact_request(request, validate_id).map(|(descriptor, _)| descriptor)
}

fn exact_request(
    request: &Value,
    validate_id: impl FnOnce(&str) -> Result<(), String>,
) -> Result<(Descriptor, Option<&str>), String> {
    let fields = request
        .as_object()
        .ok_or("input request must be an object")?;
    for key in fields.keys() {
        if !matches!(
            key.as_str(),
            "op" | "session_id" | "req_id" | "target" | "nonce"
        ) && !(key == "text" && request.get("op").and_then(Value::as_str) == Some("chat"))
        {
            return Err(format!("unsupported input field '{key}'"));
        }
    }
    let nonce = request
        .get("nonce")
        .map(|value| {
            value
                .as_u64()
                .filter(|nonce| *nonce != 0)
                .ok_or_else(|| "missing or invalid 'nonce'".to_string())
        })
        .transpose()?;
    let wire_target = required(request, "target")
        .map_err(|_| "missing or invalid 'target'; use 'target' CorrId string".to_string())?;
    let target = CorrId::from_str(wire_target)
        .map_err(|error| format!("invalid target CorrId '{wire_target}': {error}"))?;
    for (tag, present) in [
        ("k", target.task().is_some()),
        ("l", target.launch().is_some()),
        ("t", target.turn().is_some()),
        ("c", target.tool().is_some()),
        ("q", target.turn_token().is_some()),
        ("y", target.stage_type().is_some()),
    ] {
        if present {
            return Err(format!("unsupported target CorrId segment '{tag}'"));
        }
    }
    let run_id = target.run().ok_or("target CorrId requires 'r' segment")?;
    validate_id(run_id)?;
    target
        .stage_run_id()
        .ok_or("target CorrId requires 'x' segment")?;
    let text = if request.get("op").and_then(Value::as_str) == Some("chat") {
        if nonce.is_none() {
            return Err("missing or invalid 'nonce'".into());
        }
        Some(required(request, "text")?)
    } else {
        None
    };
    Ok((Descriptor { target, nonce }, text))
}

pub(super) fn command(request: &Value) -> Result<Command<'_>, String> {
    if let Some(key) = ["target", "nonce"]
        .into_iter()
        .find(|key| request.get(key).is_some())
    {
        return Err(format!("'{key}' is not allowed on a bound input command"));
    }
    let req_id = required(request, "req_id")?;
    Ok(match required(request, "cmd")? {
        "message" => Command::Message {
            req_id,
            text: required(request, "text")?,
        },
        "pause" => Command::Pause { req_id },
        "step" => Command::Step { req_id },
        "resume" => Command::Resume { req_id },
        "bail" => Command::Bail {
            req_id,
            reason: request
                .get("reason")
                .map(|_| required(request, "reason"))
                .transpose()?,
        },
        _ => return Err("unknown input command".into()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn decode(request: &Value) -> Result<Descriptor, String> {
        descriptor(request, |_| Ok(()))
    }

    #[test]
    fn descriptors_own_escaped_targets_with_optional_stage_and_nonce() {
        for stage in [None, Some(" build:α\\ ")] {
            let mut target = CorrId::new().with_run(" run:α\\ ");
            if let Some(stage) = stage {
                target = target.with_stage(stage);
            }
            target = target.with_stage_run_id(" invocation:β\\ ");
            for nonce in [None, Some(1), Some(u64::MAX)] {
                for op in ["input", "chat"] {
                    if op == "chat" && nonce.is_none() {
                        continue;
                    }
                    let mut request = json!({
                        "target":target.to_string(), "op":op,
                        "session_id":null, "req_id":false
                    });
                    if let Some(nonce) = nonce {
                        request["nonce"] = json!(nonce);
                    }
                    if op == "chat" {
                        request["text"] = json!("fix");
                    }
                    let validate = |run: &str| {
                        assert_eq!(run, " run:α\\ ");
                        Ok(())
                    };
                    let actual = if op == "chat" {
                        let ChatRequest::Correction { descriptor, text } =
                            chat_request(&request, validate).unwrap()
                        else {
                            panic!("expected correction");
                        };
                        assert_eq!(text, "fix");
                        *descriptor
                    } else {
                        descriptor(&request, validate).unwrap()
                    };
                    drop(request);
                    assert_eq!(
                        actual,
                        Descriptor {
                            target: target.clone(),
                            nonce
                        }
                    );
                    assert_eq!(actual.run_id(), " run:α\\ ");
                    assert_eq!(actual.stage(), stage);
                    assert_eq!(actual.stage_run_id(), " invocation:β\\ ");
                }
            }
        }
        // Literal wire escapes are decoded, not retained as part of the run id.
        let actual = decode(&json!({"target":r"r:run\:one\\two:x:stage\:one\\two"})).unwrap();
        assert_eq!(actual.target.run(), Some(r"run:one\two"));
        assert_eq!(actual.target.stage_run_id(), Some(r"stage:one\two"));
        assert_eq!(actual.nonce, None);
    }

    #[test]
    fn nested_stage_descriptor_preserves_exact_identity() {
        for stage in ["plan", "chat", "inspect.plan", "inspect.deep.plan"] {
            let target = CorrId::new()
                .with_run("run")
                .with_stage(stage)
                .with_stage_run_id("invocation");
            let actual = decode(&json!({"op":"input", "target":target.to_string()})).unwrap();
            assert_eq!(actual.target, target);
            assert_eq!(actual.stage(), Some(stage));
            assert_eq!(actual.run_id(), "run");
            assert_eq!(actual.stage_run_id(), "invocation");
        }
    }

    #[test]
    fn commands_preserve_padding_and_ignore_extras() {
        let request = json!({"cmd":"message", "req_id":" r ", "text":" fix \n", "extra":true});
        assert_eq!(
            command(&request).unwrap(),
            Command::Message {
                req_id: " r ",
                text: " fix \n"
            }
        );
        for (cmd, expected) in [
            ("pause", Command::Pause { req_id: " r " }),
            ("step", Command::Step { req_id: " r " }),
            ("resume", Command::Resume { req_id: " r " }),
            (
                "bail",
                Command::Bail {
                    req_id: " r ",
                    reason: None,
                },
            ),
        ] {
            assert_eq!(
                command(&json!({"cmd":cmd, "req_id":" r ", "text":null, "extra":true})).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn bound_commands_ignore_unrecognized_identity_fields() {
        for key in ["id", "stage", "stage_run_id", "stage_id", "execution_id"] {
            for value in [Value::Null, json!("old"), json!({})] {
                let request = json!({"cmd":"pause", "req_id":"r", key:value});
                assert_eq!(command(&request).unwrap(), Command::Pause { req_id: "r" });
                assert_eq!(
                    command(&json!({key:null})).unwrap_err(),
                    "missing or invalid 'req_id'"
                );
            }
        }
    }

    #[test]
    fn bail_preserves_operator_reason() {
        let request = json!({"cmd":"bail", "req_id":"r", "reason":" stop this run "});
        assert_eq!(
            command(&request).unwrap(),
            Command::Bail {
                req_id: "r",
                reason: Some(" stop this run ")
            }
        );
        for invalid in [json!(null), json!(5), json!("   ")] {
            let mut request = request.clone();
            request["reason"] = invalid;
            assert_eq!(
                command(&request).unwrap_err(),
                "missing or invalid 'reason'"
            );
        }
    }

    #[test]
    fn command_error_table_and_selector_precedence() {
        for (request, expected) in [
            (json!(null), "missing or invalid 'req_id'"),
            (json!([]), "missing or invalid 'req_id'"),
            (json!({}), "missing or invalid 'req_id'"),
            (json!({"req_id":"r"}), "missing or invalid 'cmd'"),
            (
                json!({"req_id":"r", "cmd":"detach"}),
                "unknown input command",
            ),
            (
                json!({"req_id":"r", "cmd":" pause "}),
                "unknown input command",
            ),
            (
                json!({"req_id":"r", "cmd":"message"}),
                "missing or invalid 'text'",
            ),
        ] {
            assert_eq!(command(&request).unwrap_err(), expected);
        }
        for key in ["req_id", "cmd", "text"] {
            for value in [
                Value::Null,
                json!(3),
                json!(false),
                json!(""),
                json!(" \n "),
                json!([]),
                json!({}),
            ] {
                let mut request = json!({"req_id":"r", "cmd":"message", "text":"fix"});
                request[key] = value;
                assert_eq!(
                    command(&request).unwrap_err(),
                    format!("missing or invalid '{key}'")
                );
            }
        }
        for key in ["target", "nonce"] {
            let mut request = json!({});
            request[key] = Value::Null;
            assert_eq!(
                command(&request).unwrap_err(),
                format!("'{key}' is not allowed on a bound input command")
            );
        }
        assert_eq!(
            command(&json!({"cmd":"pause", "target":null, "id":null})).unwrap_err(),
            "'target' is not allowed on a bound input command"
        );
    }
}
