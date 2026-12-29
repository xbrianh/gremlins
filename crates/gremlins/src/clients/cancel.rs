use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use rig_core::error::ProviderError;
use tokio::sync::Notify;

use super::error::ClientError;

pub(crate) trait CancelListener: std::fmt::Debug + Send + Sync {
    fn on_cancel(&self);
}

#[derive(Debug)]
struct CancellationState {
    flag: AtomicBool,
    parent: Option<Arc<CancellationState>>,
}

#[derive(Debug)]
pub struct CancelToken {
    state: Arc<CancellationState>,
    notify: Notify,
    listeners: Mutex<Vec<Weak<dyn CancelListener>>>,
}

impl CancelToken {
    pub fn new() -> Arc<Self> {
        Self::with_parent(None)
    }

    fn with_parent(parent: Option<Arc<CancellationState>>) -> Arc<Self> {
        Arc::new(Self {
            state: Arc::new(CancellationState {
                flag: AtomicBool::new(false),
                parent,
            }),
            notify: Notify::new(),
            listeners: Mutex::default(),
        })
    }

    /// Create a weakly registered child cancelled by this token, never the reverse.
    pub(crate) fn child_token(&self) -> Arc<Self> {
        let child = Self::with_parent(Some(self.state.clone()));
        self.listen(child.clone());
        child
    }

    /// Subscribe without extending the lifetime of the execution. Serialize
    /// registration with cancellation so an already-fired token is not missed.
    pub(crate) fn listen(&self, listener: Arc<dyn CancelListener>) {
        let mut listeners = self.listeners.lock().unwrap_or_else(|e| e.into_inner());
        if self.is_cancelled() {
            drop(listeners);
            listener.on_cancel();
        } else {
            listeners.retain(|listener| listener.strong_count() != 0);
            listeners.push(Arc::downgrade(&listener));
        }
    }

    pub fn cancel(&self) {
        self.state.flag.store(true, Ordering::Relaxed);
        let listeners =
            std::mem::take(&mut *self.listeners.lock().unwrap_or_else(|e| e.into_inner()));
        for listener in listeners.into_iter().filter_map(|weak| weak.upgrade()) {
            listener.on_cancel();
        }
        // Cancellation is broadcast: an active chat turn has both
        // `run_chat_turn` and the tool-phase select arm waiting on this
        // token. `notify_waiters()` wakes every waiter so the outer
        // `finish()` path is never left asleep while the inner waiter
        // unwinds the turn.
        self.notify.notify_waiters();
    }

    pub fn is_cancelled(&self) -> bool {
        let mut state = Some(self.state.as_ref());
        while let Some(current) = state {
            if current.flag.load(Ordering::Relaxed) {
                return true;
            }
            state = current.parent.as_deref();
        }
        false
    }

    pub async fn cancelled(&self) {
        let notified = self.notify.notified();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}

impl CancelListener for CancelToken {
    fn on_cancel(&self) {
        self.cancel();
    }
}

pub(crate) type ErrorClassifier = fn(ProviderError) -> ClientError;

pub(crate) fn default_classify(err: ProviderError) -> ClientError {
    if let Some(status) = err.provider_response_status() {
        let code = status.as_u16();
        let message = err.to_string();
        // Some providers wrap an overloaded authentication service in a 401.
        if (500..600).contains(&code)
            || code == 429
            || (code == 401 && authentication_check_is_transient(&message))
        {
            return ClientError::ApiServerError { message };
        }
        return ClientError::Runtime { message };
    }
    // No HTTP status — mid-stream SSE error (e.g. X.AI response.failed).
    // Retry it; log at WARNING so we can spot provider patterns later.
    log::info!("retrying provider error (no HTTP status): {}", err);
    ClientError::ApiServerError {
        message: err.to_string(),
    }
}

fn authentication_check_is_transient(message: &str) -> bool {
    message
        .split("authentication failed (status=")
        .skip(1)
        .any(|suffix| {
            let Some((code, _)) = suffix.split_once(')') else {
                return false;
            };
            code.len() == 3
                && code.bytes().all(|byte| byte.is_ascii_digit())
                && matches!(code.parse::<u16>(), Ok(429 | 500..=599))
        })
}

/// Classify a provider error and report whether it is retryable at the turn
/// boundary (429 / 5xx / transient auth-service failures / no-status drops).
/// Reuses `default_classify` (or the caller-supplied classifier) used for the
/// terminal error path, so the retry decision stays consistent with what the
/// backend would otherwise surface.
pub(crate) fn is_retryable(err: &ProviderError, classify_error: Option<ErrorClassifier>) -> bool {
    let classify = classify_error.unwrap_or(default_classify);
    matches!(classify(err.clone()), ClientError::ApiServerError { .. })
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::StatusCode;

    #[test]
    fn child_token_cancellation() {
        let cases = [
            ("parent to child", false, 0, false, vec![true, true, true]),
            ("child isolation", false, 1, false, vec![false, true, false]),
            (
                "already-fired parent",
                true,
                0,
                false,
                vec![true, true, true],
            ),
            (
                "root to grandchild",
                false,
                0,
                true,
                vec![true, true, true, true],
            ),
        ];
        for (name, already_fired, cancel_index, grandchild, expected) in cases {
            let root = CancelToken::new();
            if already_fired {
                root.cancel();
            }
            let child = root.child_token();
            let sibling = root.child_token();
            let mut tokens = vec![root, child, sibling];
            if grandchild {
                tokens.push(tokens[1].child_token());
            }
            for token in &tokens {
                assert_eq!(token.is_cancelled(), already_fired, "{name}: initial state");
                assert_eq!(Arc::strong_count(token), 1, "{name}: weak retention");
            }
            tokens[cancel_index].cancel();
            let actual: Vec<_> = tokens.iter().map(|token| token.is_cancelled()).collect();
            assert_eq!(actual, expected, "{name}");
        }
    }

    fn authentication_failure(code: &str) -> String {
        serde_json::json!({
            "error": {
                "code": null,
                "message": format!(
                    "authentication failed (status={code}): {{\"error\":\"Too many concurrent requests\"}}"
                ),
                "type": "authentication_error"
            }
        })
        .to_string()
    }

    #[test]
    fn default_classify_retries_transient_authentication_checks() {
        for code in ["429", "500", "503", "599"] {
            let err = ProviderError::from_http_response(
                StatusCode::UNAUTHORIZED,
                authentication_failure(code),
            );
            let expected = err.to_string();
            assert!(
                matches!(
                    default_classify(err),
                    ClientError::ApiServerError { message } if message == expected
                ),
                "upstream status {code}"
            );
        }
    }

    #[test]
    fn default_classify_keeps_other_authentication_errors_fatal() {
        let mut cases = vec![
            (
                StatusCode::UNAUTHORIZED,
                r#"{"error":"invalid token"}"#.into(),
            ),
            (StatusCode::FORBIDDEN, authentication_failure("503")),
        ];
        for code in ["401", "403", "499", "600", "50", "5030", "503x", " 503"] {
            cases.push((StatusCode::UNAUTHORIZED, authentication_failure(code)));
        }
        cases.push((
            StatusCode::UNAUTHORIZED,
            "authentication failed (status=503".into(),
        ));
        for (status, body) in cases {
            let err = ProviderError::from_http_response(status, body);
            let expected = err.to_string();
            assert!(
                matches!(
                    default_classify(err),
                    ClientError::Runtime { message } if message == expected
                ),
                "{expected}"
            );
        }
    }
}
