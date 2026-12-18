//! OpenRouter backend — an OpenAI-protocol backend declared with
//! [`crate::declare_openai_backend`].

use rig_core::error::ProviderError;

use crate::clients::backend::ClientError;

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

super::declare_openai_backend! {
    struct OpenRouterBackend,
    provider: PROVIDER_NAME,
    api_key_env: API_KEY_ENV,
    base_url_env: "OPENROUTER_BASE_URL",
    base_url: BASE_URL,
    default_model: "gpt-4o",
    dialect: rig_core::providers::openai::wire::OPENROUTER,
    classifier: Some(classify_openrouter_error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::StatusCode;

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
    fn phase2_server_error_match() {
        let err = ProviderError::from_http_response(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"message":"upstream server error","code":"server_error"}}"#,
        );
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
    fn phase2_provider_error_match() {
        let err = ProviderError::from_http_response(
            StatusCode::BAD_REQUEST,
            r#"{"error":"provider_error: model overloaded"}"#,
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
