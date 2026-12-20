//! OpenRouter backend — an OpenAI-protocol backend declared with
//! [`crate::declare_openai_backend`].

use indexmap::IndexMap;
use rig_core::error::ProviderError;

use crate::clients::backend::ClientError;
use crate::clients::openai_protocol::resolve_openai_protocol;
use crate::clients::params::{ResolvedParams, parse_json_object};

/// Base URL for OpenRouter's OpenAI-compatible API.
const BASE_URL: &str = "https://openrouter.ai/api/v1";

/// Provider name this backend answers to, used to match `task-models` specs.
const PROVIDER_NAME: &str = "openrouter";

const API_KEY_ENV: &str = "OPENROUTER_API_KEY";

const TRANSIENT_SUBSTRINGS: &[&str] = &[
    "capacity",
    "rate limit",
    "too many requests",
    "try again",
    "please retry",
    "retry after",
    "server error",
    "service unavailable",
    "bad gateway",
    "gateway timeout",
    "overloaded",
    "timed out in queue",
    " 529",
    "upstream",
    "provider_error",
    "error decoding response body",
    "connection reset",
    "connection refused",
    "dns error",
    "tls handshake",
];

fn classify_openrouter_error(err: ProviderError) -> ClientError {
    let message = err.to_string();
    // Phase 1: status codes (same as default).
    if let Some(status) = err.provider_response_status() {
        let code = status.as_u16();
        if (500..600).contains(&code) || code == 429 {
            return ClientError::ApiServerError { message };
        }
        // Only 4xx falls through to Phase 2; anything else is fatal.
        if !(400..500).contains(&code) {
            return ClientError::Runtime { message };
        }
    } else {
        // No HTTP status — mid-stream SSE drop.
        log::warn!("retrying provider error (no HTTP status): {}", err);
        return ClientError::ApiServerError { message };
    }

    // Phase 2: substring backstop for 4xx.
    if body_contains_transient(&message.to_lowercase()) {
        log::warn!(
            "retrying provider error (OpenRouter substring match): {}",
            err
        );
        return ClientError::ApiServerError { message };
    }

    ClientError::Runtime { message }
}

fn body_contains_transient(body: &str) -> bool {
    TRANSIENT_SUBSTRINGS.iter().any(|kw| body.contains(kw))
}

fn resolve_params(raw: &IndexMap<String, String>) -> Result<ResolvedParams, String> {
    let mut other = raw.clone();
    let cache_control = other.shift_remove("cache_control");
    let mut resolved = resolve_openai_protocol(PROVIDER_NAME, &other)?;
    let cache_control = match cache_control.as_deref() {
        None => Some(serde_json::json!({ "type": "ephemeral" })),
        Some(value) if value.trim_matches([' ', '\t', '\r', '\n']) == "null" => None,
        Some(value) => Some(parse_json_object(PROVIDER_NAME, "cache_control", value)?),
    };
    if let Some(value) = cache_control {
        resolved.additional.insert("cache_control".into(), value);
    }
    Ok(resolved)
}

super::declare_openai_backend! {
    struct OpenRouterBackend,
    provider: PROVIDER_NAME,
    api_key_env: API_KEY_ENV,
    base_url_env: "OPENROUTER_BASE_URL",
    base_url: BASE_URL,
    default_model: "gpt-4o",
    dialect: rig_core::providers::openai::wire::OPENROUTER,
    classifier: Some(classify_openrouter_error),
    resolver: resolve_params,
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::StatusCode;
    use rig_core::http_client::DynHttpClient;
    use rig_core::test_utils::{MockHttpResponse, SequencedHttpClient};
    use serde_json::{Value, json};
    use std::collections::HashMap;
    use std::time::Duration;

    use crate::clients::backend::RunParams;
    use crate::clients::interactive::InteractiveSession;
    use crate::clients::openai_protocol::with_test_http_client;
    use crate::events::CorrId;
    use crate::test_support::EnvGuard;

    #[tokio::test]
    async fn prompt_caching_request_body() {
        let root = tempfile::tempdir().unwrap();
        let mut env = EnvGuard::lock();
        env.set("GREMLINS_SANDBOX_ROOT", root.path());
        env.set(API_KEY_ENV, "offline-openrouter-cache");
        env.set("OPENROUTER_BASE_URL", BASE_URL);
        for (model, parameter, expected) in [
            ("claude-opus-5.5", None, Some(json!({"type":"ephemeral"}))),
            (
                "deepseek/deepseek-v4-pro",
                None,
                Some(json!({"type":"ephemeral"})),
            ),
            (
                "anthropic/claude-opus-5.5",
                Some(r#"{"type":"ephemeral","ttl":"1h"}"#),
                Some(json!({"type":"ephemeral","ttl":"1h"})),
            ),
            ("anthropic/claude-opus-5.5", Some(" \tnull\r\n"), None),
        ] {
            let call = json!({"id":"cache-test", "object":"chat.completion.chunk",
                "created":0, "model":model, "choices":[{"index":0,"delta":{
                    "role":"assistant", "tool_calls":[{"index":0,"id":"call_done",
                        "type":"function", "function":{"name":"Done",
                            "arguments":r#"{"summary":"Finished"}"#}}]
                },"finish_reason":null}]});
            let end = json!({"id":"cache-test", "object":"chat.completion.chunk",
                "created":0, "model":model, "choices":[{"index":0,"delta":{},
                    "finish_reason":"tool_calls"}]});
            let http = SequencedHttpClient::new([MockHttpResponse::success_typed(
                format!("data: {call}\n\ndata: {end}\n\ndata: [DONE]\n\n"),
                "text/event-stream",
            )]);
            let raw = parameter
                .map(|value| ("cache_control".into(), value.into()))
                .into_iter()
                .collect();
            let backend = with_test_http_client(
                "offline-openrouter-cache",
                BASE_URL,
                DynHttpClient::new(http.clone()),
                || OpenRouterBackend::build(model, &HashMap::new(), &raw).unwrap(),
            );
            let prompt = "Finish this offline test";
            let params = RunParams {
                prompt: prompt.into(),
                prepopulated_conversation: crate::conversation::new_blank_conversation(
                    prompt, false, None,
                ),
                cwd: Some(root.path().to_owned()),
                ..RunParams::empty(CorrId::new().with_run("openrouter-cache"))
            };
            tokio::time::timeout(
                Duration::from_secs(10),
                backend.run(params, InteractiveSession::unattached()),
            )
            .await
            .expect("offline backend run timed out")
            .unwrap();
            let requests = http.requests();
            assert_eq!(requests.len(), 1, "{model}: {parameter:?}");
            assert_eq!(requests[0].uri, format!("{BASE_URL}/chat/completions"));
            let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
            assert_eq!(body.get("cache_control"), expected.as_ref(), "{model}: {parameter:?}");
            assert_eq!(body["parallel_tool_calls"], true);
        }
    }

    #[test]
    fn phase1_5xx_retryable() {
        let err = ProviderError::from_http_response(StatusCode::SERVICE_UNAVAILABLE, "boom");
        assert!(matches!(
            classify_openrouter_error(err),
            ClientError::ApiServerError { .. }
        ));
    }

    #[test]
    fn phase1_429_retryable() {
        let err = ProviderError::from_http_response(StatusCode::TOO_MANY_REQUESTS, "slow down");
        assert!(matches!(
            classify_openrouter_error(err),
            ClientError::ApiServerError { .. }
        ));
    }

    #[test]
    fn phase1_no_http_status_retryable() {
        let err = ProviderError::Provider("something broke".into());
        assert!(matches!(
            classify_openrouter_error(err),
            ClientError::ApiServerError { .. }
        ));
    }


    #[test]
    fn phase2_upstream_match() {
        let err = ProviderError::from_http_response(
            StatusCode::BAD_REQUEST,
            "upstream provider failure",
        );
        assert!(matches!(
            classify_openrouter_error(err),
            ClientError::ApiServerError { .. }
        ));
    }


    #[test]
    fn in_flight_credit_exhaustion_is_retryable() {
        let err = ProviderError::from_http_response(
            StatusCode::PAYMENT_REQUIRED,
            r#"{"error":{"message":"This request would exceed your available credits given your current in-flight requests. Retry after in-flight requests settle, or add credits to continue.","code":402}}"#,
        );
        assert!(matches!(
            classify_openrouter_error(err),
            ClientError::ApiServerError { .. }
        ));
    }

    #[test]
    fn phase2_no_match_fatal() {
        for (status, body) in [
            (
                StatusCode::BAD_REQUEST,
                "invalid request: missing required field",
            ),
            (StatusCode::PAYMENT_REQUIRED, "Insufficient credits"),
            (StatusCode::PAYMENT_REQUIRED, "exceeded your monthly quota"),
        ] {
            let err = ProviderError::from_http_response(status, body);
            assert!(matches!(
                classify_openrouter_error(err),
                ClientError::Runtime { .. }
            ));
        }
    }

    #[test]
    fn phase2_non_4xx_never_retryable() {
        // A 2xx/3xx whose body contains a transient keyword must not be retried.
        for status in [StatusCode::OK, StatusCode::MOVED_PERMANENTLY] {
            let err = ProviderError::from_http_response(status, "upstream server error");
            assert!(matches!(
                classify_openrouter_error(err),
                ClientError::Runtime { .. }
            ));
        }
    }
}
