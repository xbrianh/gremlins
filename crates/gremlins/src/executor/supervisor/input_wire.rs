//! Synchronous wire decoding, independent of execution input delivery.
use serde_json::Value;
use std::str::FromStr;

use crate::events::CorrId;

const RETIRED_IDENTITY_KEYS: &[&str] = &["id", "stage", "stage_run_id", "stage_id", "execution_id"];

pub(super) fn retired_identity_key(request: &Value) -> Option<&'static str> {
    RETIRED_IDENTITY_KEYS
        .iter()
        .copied()
        .find(|key| request.get(key).is_some())
}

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

pub(super) fn descriptor(
    request: &Value,
    validate_id: impl FnOnce(&str) -> Result<(), String>,
) -> Result<Descriptor, String> {
    let fields = request
        .as_object()
        .ok_or("input request must be an object")?;
    for key in fields.keys() {
        if RETIRED_IDENTITY_KEYS.contains(&key.as_str()) {
            return Err(format!(
                "retired input field '{key}'; use 'target' CorrId string"
            ));
        }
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
        ("a", target.attempt().is_some()),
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
    if request.get("op").and_then(Value::as_str) == Some("chat") && nonce.is_none() {
        return Err("missing or invalid 'nonce'".into());
    }
    Ok(Descriptor { target, nonce })
}

pub(super) fn command(request: &Value) -> Result<Command<'_>, String> {
    if let Some(key) = ["target", "nonce"]
        .into_iter()
        .find(|key| request.get(key).is_some())
        .or_else(|| retired_identity_key(request))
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
    fn retired_identity_keys_detect_presence_in_selector_order() {
        for &key in RETIRED_IDENTITY_KEYS {
            assert_eq!(retired_identity_key(&json!({key: null})), Some(key));
        }
        for request in [json!(null), json!([]), json!({"target":"r:run:x:stage"})] {
            assert_eq!(retired_identity_key(&request), None);
        }
        assert_eq!(
            retired_identity_key(&json!({"execution_id":null, "id":null})),
            Some("id")
        );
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
                        request["text"] = Value::Null;
                    }
                    let actual = descriptor(&request, |run| {
                        assert_eq!(run, " run:α\\ ");
                        Ok(())
                    })
                    .unwrap();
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
    fn descriptor_field_and_required_segment_errors() {
        for (request, error) in [
            (json!(null), "input request must be an object"),
            (json!([]), "input request must be an object"),
            (json!("r:run:x:stage"), "input request must be an object"),
            (json!({"extra":null}), "unsupported input field 'extra'"),
            (
                json!({"op":"input", "text":"x"}),
                "unsupported input field 'text'",
            ),
            (
                json!({}),
                "missing or invalid 'target'; use 'target' CorrId string",
            ),
            (
                json!({"target":"s:build:x:stage"}),
                "target CorrId requires 'r' segment",
            ),
            (
                json!({"target":"x:stage"}),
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
        ] {
            assert_eq!(decode(&request).unwrap_err(), error, "{request}");
        }
        for value in [
            Value::Null,
            json!(false),
            json!(true),
            json!(3),
            json!(1.5),
            json!(""),
            json!(" \t\n "),
            json!([]),
            json!({}),
        ] {
            assert_eq!(
                decode(&json!({"target":value})).unwrap_err(),
                "missing or invalid 'target'; use 'target' CorrId string",
                "{value}"
            );
        }
    }

    #[test]
    fn malformed_corrids_are_rejected_before_run_validation() {
        for (target, diagnostic) in [
            ("r:run:r:other:x:stage", "duplicate segment tag"),
            ("r:run:s:build:s:other:x:stage", "duplicate segment tag"),
            ("r:run:x:stage:x:other", "duplicate segment tag"),
            ("x:stage:r:run", "segment tags out of order"),
            ("r:run:x:stage:s:build", "segment tags out of order"),
            ("r:run:x:inv:t:3", "segment tags out of order"),
            (r"r:bad\n:x:stage", "invalid escape sequence"),
            ("r:run:x:bad\\", "invalid escape sequence"),
            ("r:run:z:unknown:x:stage", "unknown segment tag"),
            ("run", "segment tag not followed by ':'"),
            ("r::x:stage", "empty segment value"),
            ("r:run:x:", "empty segment value"),
            ("r:run:x:stage:", "trailing ':' without a segment tag"),
        ] {
            let request = json!({"target":target});
            assert_eq!(
                descriptor(&request, |_| panic!("invalid CorrId reached validator")).unwrap_err(),
                format!("invalid target CorrId '{target}': {diagnostic}"),
                "{target}"
            );
        }
    }

    #[test]
    fn every_unsupported_corrid_segment_names_its_tag() {
        for (tag, target) in [
            ("k", "r:run:k:task:x:stage"),
            ("l", "r:run:l:launch:x:stage"),
            ("t", "r:run:t:1:x:stage"),
            ("c", "r:run:c:tool:x:stage"),
            ("a", "r:run:a:1:x:stage"),
            ("q", "r:run:x:stage:q:token"),
            ("y", "r:run:x:stage:y:build"),
        ] {
            assert_eq!(
                descriptor(&json!({"target":target}), |_| panic!(
                    "forbidden segment reached validator"
                ))
                .unwrap_err(),
                format!("unsupported target CorrId segment '{tag}'")
            );
        }
    }

    #[test]
    fn retired_inline_and_object_descriptors_are_rejected() {
        for key in ["id", "stage", "stage_run_id", "stage_id", "execution_id"] {
            for mut request in [json!({}), json!({"target":"r:run:x:stage"})] {
                request[key] = Value::Null;
                assert_eq!(
                    decode(&request).unwrap_err(),
                    format!("retired input field '{key}'; use 'target' CorrId string")
                );
            }
            assert_eq!(
                decode(&json!({"target":{key:"old"}})).unwrap_err(),
                "missing or invalid 'target'; use 'target' CorrId string"
            );
        }
        for target in [
            json!({"id":"run", "stage_run_id":"stage", "nonce":1}),
            json!({"target":"r:run:x:stage"}),
        ] {
            assert_eq!(
                decode(&json!({"target":target})).unwrap_err(),
                "missing or invalid 'target'; use 'target' CorrId string"
            );
        }
        assert_eq!(
            decode(&json!({"id":"run", "stage_run_id":"stage"})).unwrap_err(),
            "retired input field 'id'; use 'target' CorrId string"
        );
    }

    #[test]
    fn nonce_is_optional_nonzero_u64_and_required_for_chat() {
        for op in ["input", "chat"] {
            for value in [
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
                let request = json!({"op":op, "target":"r:run:x:stage", "nonce":value});
                assert_eq!(
                    descriptor(&request, |_| panic!("invalid nonce reached validator"))
                        .unwrap_err(),
                    "missing or invalid 'nonce'",
                    "{request}"
                );
            }
        }
        assert_eq!(
            decode(&json!({"op":"chat", "target":"r:run:x:stage"})).unwrap_err(),
            "missing or invalid 'nonce'"
        );
    }

    #[test]
    fn validator_diagnostic_and_precedence_are_preserved() {
        // Run validation precedes both the required x segment and chat nonce checks.
        for target in [r"r: invalid\:run ", r"r: invalid\:run :x:stage"] {
            let error = descriptor(&json!({"op":"chat", "target":target}), |id| {
                assert_eq!(id, " invalid:run ");
                Err("canonical validator diagnostic".into())
            })
            .unwrap_err();
            assert_eq!(error, "canonical validator diagnostic");
        }
        for (request, expected) in [
            (
                json!({"target":"r:run", "nonce":0}),
                "missing or invalid 'nonce'",
            ),
            (
                json!({"target":null}),
                "missing or invalid 'target'; use 'target' CorrId string",
            ),
            (
                json!({"target":"x:stage"}),
                "target CorrId requires 'r' segment",
            ),
            (
                json!({"target":"r:run:x:stage", "extra":true, "nonce":0}),
                "unsupported input field 'extra'",
            ),
        ] {
            assert_eq!(
                descriptor(&request, |_| panic!(
                    "validator called before prevalidation"
                ))
                .unwrap_err(),
                expected
            );
        }
        for (request, expected) in [
            (
                json!({"target":"r:run"}),
                "target CorrId requires 'x' segment",
            ),
            (
                json!({"op":"chat", "target":"r:run:x:stage"}),
                "missing or invalid 'nonce'",
            ),
        ] {
            let called = std::cell::Cell::new(false);
            assert_eq!(
                descriptor(&request, |id| {
                    assert_eq!(id, "run");
                    called.set(true);
                    Ok(())
                })
                .unwrap_err(),
                expected
            );
            assert!(called.get());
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
        for key in [
            "target",
            "id",
            "stage",
            "stage_run_id",
            "nonce",
            "stage_id",
            "execution_id",
        ] {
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
