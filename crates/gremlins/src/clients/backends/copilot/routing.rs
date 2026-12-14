//! Runtime endpoint discovery using the inference client's authenticated transport.
//! Retains endpoint metadata discarded by Rig's normalized model listing.

use std::collections::{hash_map::RandomState, HashMap};
use std::hash::{BuildHasher, Hash, Hasher};
use std::str::FromStr;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use bytes::Bytes;
use rig_core::http_client::HttpClientExt;
use rig_core::providers::copilot::model_listing::Models;
use rig_core::providers::openai::OpenAI;
use rig_core::wire::{Mode, Wire};
use serde_json::Value;
use tokio::sync::Mutex;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Route {
    Responses,
    Chat,
}

impl FromStr for Route {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "responses" => Ok(Self::Responses),
            "chat" => Ok(Self::Chat),
            _ => Err("copilot: route must be responses or chat".into()),
        }
    }
}

fn legacy_route(model: &str) -> Route {
    if model.to_ascii_lowercase().contains("codex") {
        Route::Responses
    } else {
        Route::Chat
    }
}

const TTL: Duration = Duration::from_secs(300);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_ENTRIES: usize = 64;
const DECODE_ERROR: &str = "copilot: catalog could not be decoded";
const TRANSPORT_ERROR: &str = "copilot: catalog request failed";

// Store the raw document: absent endpoints are not equivalent to an empty list.
type Catalog = Result<Value, String>;

struct Entry {
    fetched: Instant,
    catalog: Catalog,
}

#[derive(Default)]
struct Cache {
    entries: HashMap<u64, Entry>,
    hash: RandomState,
}

impl Cache {
    fn key(&self, client: &OpenAI) -> u64 {
        let config = client.config();
        let mut hash = self.hash.build_hasher();
        // Credentials partition accounts even when account_id is unavailable.
        // Only a process-keyed fingerprint, never a credential, is retained.
        config.api_key.expose().hash(&mut hash);
        config.account_id.hash(&mut hash);
        config.base_url.trim_end_matches('/').hash(&mut hash);
        hash.finish()
    }

    async fn catalog(&mut self, client: &OpenAI) -> Catalog {
        let key = self.key(client);
        let now = Instant::now();
        self.entries
            .retain(|_, entry| now.duration_since(entry.fetched) < TTL);
        if let Some(entry) = self.entries.get(&key) {
            return entry.catalog.clone();
        }
        let catalog = match tokio::time::timeout(REQUEST_TIMEOUT, fetch_catalog(client)).await {
            Ok(result) => result,
            Err(_) => Err(TRANSPORT_ERROR.into()),
        };
        if self.entries.len() >= MAX_ENTRIES {
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.fetched)
                .map(|(k, _)| *k)
            {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(
            key,
            Entry {
                fetched: Instant::now(),
                catalog: catalog.clone(),
            },
        );
        catalog
    }
}

/// Explicit overrides bypass discovery. Unavailable catalogs, absent models,
/// and missing endpoint metadata use the concrete legacy route. An explicit
/// endpoint list with neither supported route is an error, not a fallback.
/// Unsupported-route errors identify the model and advertised endpoints. Fallback
/// diagnostics contain only fixed reasons, never credentials, URLs or bodies.
pub(super) async fn resolve_route(
    client: &OpenAI,
    model: &str,
    override_route: Option<Route>,
) -> Result<Route, String> {
    static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();
    if let Some(route) = override_route {
        return Ok(route);
    }
    // Serialize fills so concurrent callers share both successes and failures.
    let catalog = CACHE
        .get_or_init(|| Mutex::new(Cache::default()))
        .lock()
        .await
        .catalog(client)
        .await;
    select_route(catalog.as_ref().ok(), model)
}

async fn fetch_catalog(client: &OpenAI) -> Catalog {
    let request = Models::new(client.config().clone())
        .encode(None, Mode::Unary)
        .map_err(|_| TRANSPORT_ERROR.to_owned())?
        .request
        .map(|_| Bytes::new());
    // A model exposes the original transport, including renewal middleware.
    let transport = client.chat("").transport;
    let response = transport
        .send::<_, Bytes>(request)
        .await
        .map_err(|_| TRANSPORT_ERROR.to_owned())?;
    if !response.status().is_success() {
        return Err(format!(
            "copilot: catalog request failed (HTTP {})",
            response.status().as_u16()
        ));
    }
    let body = response
        .into_body()
        .await
        .map_err(|_| TRANSPORT_ERROR.to_owned())?;
    let catalog: Value = serde_json::from_slice(&body).map_err(|_| DECODE_ERROR.to_owned())?;
    if !catalog.get("data").is_some_and(Value::is_array) {
        return Err(DECODE_ERROR.into());
    }
    Ok(catalog)
}

fn select_route(catalog: Option<&Value>, model: &str) -> Result<Route, String> {
    let Some(entries) = catalog
        .and_then(|v| v.get("data"))
        .and_then(Value::as_array)
    else {
        return Ok(fallback_route(model, "catalog unavailable"));
    };
    let matches: Vec<_> = entries
        .iter()
        .filter(|entry| entry.get("id").and_then(Value::as_str) == Some(model))
        .collect();
    if matches.is_empty() {
        return Ok(fallback_route(model, "unknown model"));
    }
    if matches.len() != 1 {
        return Err("copilot: catalog contains duplicate model entries".into());
    }
    let Some(endpoints) = matches[0].get("supported_endpoints") else {
        return Ok(fallback_route(model, "missing endpoint metadata"));
    };
    let endpoints = endpoints
        .as_array()
        .filter(|items| items.iter().all(Value::is_string))
        .ok_or_else(|| DECODE_ERROR.to_owned())?;
    let responses = endpoints.iter().any(|v| v.as_str() == Some("/responses"));
    let chat = endpoints
        .iter()
        .any(|v| v.as_str() == Some("/chat/completions"));
    match (responses, chat) {
        (true, true) => Ok(legacy_route(model)),
        (true, false) => Ok(Route::Responses),
        (false, true) => Ok(Route::Chat),
        (false, false) => Err(format!(
            "copilot: model {model:?} advertises no supported completion endpoint; advertised endpoints: {}",
            Value::Array(endpoints.clone())
        )),
    }
}

fn fallback_route(model: &str, reason: &'static str) -> Route {
    log::debug!("copilot: using legacy route: {reason}");
    legacy_route(model)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rig_core::providers::copilot::DIALECT;
    use rig_core::providers::openai::OpenAIConfig;
    use rig_core::test_utils::{MockHttpResponse, SequencedHttpClient};
    use serde_json::json;

    fn client(key: &str, base: &str, mock: SequencedHttpClient) -> OpenAI {
        OpenAIConfig::with_key(&DIALECT, key)
            .with_base_url(base)
            .connect(mock)
    }

    #[test]
    fn route_parser_is_strict_and_sanitized() {
        assert_eq!("responses".parse::<Route>().unwrap(), Route::Responses);
        assert_eq!("chat".parse::<Route>().unwrap(), Route::Chat);
        for value in ["", "auto", "Responses", "/responses", "secret"] {
            assert_eq!(
                value.parse::<Route>().unwrap_err(),
                "copilot: route must be responses or chat"
            );
        }
    }

    #[test]
    fn exact_catalog_endpoints_and_missing_metadata() {
        for (endpoints, expected) in [
            (json!(["/responses"]), Ok(Route::Responses)),
            (json!(["/chat/completions"]), Ok(Route::Chat)),
            (
                json!(["/chat/completions", "/responses"]),
                Ok(Route::Responses),
            ),
            (
                json!([]),
                Err("copilot: model \"CODEX\" advertises no supported completion endpoint; advertised endpoints: []"),
            ),
            (
                json!(["responses", "/Responses", "/responses/"]),
                Err("copilot: model \"CODEX\" advertises no supported completion endpoint; advertised endpoints: [\"responses\",\"/Responses\",\"/responses/\"]"),
            ),
            (
                json!(["ws:/responses"]),
                Err("copilot: model \"CODEX\" advertises no supported completion endpoint; advertised endpoints: [\"ws:/responses\"]"),
            ),
            (Value::Null, Err(DECODE_ERROR)),
            (json!([1]), Err(DECODE_ERROR)),
        ] {
            let catalog = json!({"data":[{"id":"CODEX", "supported_endpoints":endpoints}]});
            assert_eq!(
                select_route(Some(&catalog), "CODEX"),
                expected.map_err(str::to_owned)
            );
            assert_eq!(select_route(Some(&catalog), "codex"), Ok(Route::Responses));
        }
        let catalog = json!({"data":[{"id":"codex"},{"id":"chat"}]});
        assert_eq!(select_route(Some(&catalog), "codex"), Ok(Route::Responses));
        assert_eq!(select_route(Some(&catalog), "chat"), Ok(Route::Chat));
        assert_eq!(select_route(None, "Some-CoDeX-model"), Ok(Route::Responses));
        assert_eq!(select_route(None, "unknown"), Ok(Route::Chat));
        let duplicates = json!({"data":[{"id":"x"},{"id":"x"}]});
        assert!(select_route(Some(&duplicates), "x").is_err());
    }

    #[test]
    fn dual_endpoints_and_fallback_match_rig_selector() {
        for model in ["codex", "CoDeX-new", "CODEX", "ordinary", "Codéx"] {
            let client = client("key", "https://route.test", SequencedHttpClient::new([]));
            let expected = match client.completion(model).wire {
                rig_core::providers::openai::wire::OpenAiWire::Responses(_) => Route::Responses,
                rig_core::providers::openai::wire::OpenAiWire::Chat(_) => Route::Chat,
            };
            assert_eq!(legacy_route(model), expected);
            for endpoints in [
                json!(["/responses", "/chat/completions"]),
                json!(["/chat/completions", "/responses"]),
            ] {
                let catalog = json!({"data":[{"id":model, "supported_endpoints":endpoints}]});
                assert_eq!(select_route(Some(&catalog), model), Ok(expected));
            }
        }
    }

    #[tokio::test]
    async fn cache_shares_raw_catalog_across_models_and_clients() {
        let mock = SequencedHttpClient::new([MockHttpResponse::success(
            r#"{"data":[{"id":"a","supported_endpoints":["/responses"]},{"id":"codex","supported_endpoints":["/chat/completions"]}]}"#,
        )]);
        let a = client("account", "https://cache.test", mock.clone());
        let b = client("account", "https://cache.test/", mock.clone());
        let mut cache = Cache::default();
        assert_eq!(
            select_route(cache.catalog(&a).await.as_ref().ok(), "a"),
            Ok(Route::Responses)
        );
        assert_eq!(
            select_route(cache.catalog(&b).await.as_ref().ok(), "codex"),
            Ok(Route::Chat)
        );
        assert_eq!(mock.requests().len(), 1);
        let request = &mock.requests()[0];
        assert_eq!(request.uri, "https://cache.test/models");
        assert_eq!(
            request.headers[http::header::AUTHORIZATION],
            "Bearer account"
        );
    }

    #[tokio::test]
    async fn partitions_credentials_accounts_and_bases() {
        let mock =
            SequencedHttpClient::new((0..4).map(|_| MockHttpResponse::success(r#"{"data":[]}"#)));
        let a = client("one", "https://one.test", mock.clone());
        let b = client("two", "https://one.test", mock.clone());
        let c = client("one", "https://two.test", mock.clone());
        let mut config = a.config().clone();
        config.account_id = Some("another".into());
        let d = config.connect(mock.clone());
        let mut cache = Cache::default();
        for client in [&a, &b, &c, &d, &a] {
            cache.catalog(client).await.unwrap();
        }
        assert_eq!(mock.requests().len(), 4);
    }

    #[tokio::test]
    async fn failures_are_sanitized_cached_and_expire() {
        for response in [
            MockHttpResponse::error(http::StatusCode::UNAUTHORIZED, "secret-body"),
            MockHttpResponse::success("secret-invalid-json"),
            MockHttpResponse::success(r#"{"error":"secret"}"#),
        ] {
            let mock =
                SequencedHttpClient::new([response, MockHttpResponse::success(r#"{"data":[]}"#)]);
            let client = client("secret-key", "https://secret.test", mock.clone());
            let mut cache = Cache::default();
            let error = cache.catalog(&client).await.unwrap_err();
            assert!(!error.contains("secret"));
            assert_eq!(cache.catalog(&client).await.unwrap_err(), error);
            assert_eq!(mock.requests().len(), 1);
            assert_eq!(select_route(None, "codex"), Ok(Route::Responses));
            cache
                .entries
                .values_mut()
                .for_each(|e| e.fetched = Instant::now() - TTL);
            cache.catalog(&client).await.unwrap();
            assert_eq!(mock.requests().len(), 2);
        }
    }

    #[tokio::test]
    async fn overrides_bypass_network_and_cached_catalog() {
        let mock = SequencedHttpClient::new([MockHttpResponse::success(
            r#"{"data":[{"id":"codex","supported_endpoints":[]}]}"#,
        )]);
        let client = client("override-account", "https://override.test", mock.clone());
        assert_eq!(
            resolve_route(&client, "codex", Some(Route::Chat)).await,
            Ok(Route::Chat)
        );
        assert!(mock.requests().is_empty());
        assert!(resolve_route(&client, "codex", None).await.is_err());
        assert_eq!(
            resolve_route(&client, "codex", Some(Route::Responses)).await,
            Ok(Route::Responses)
        );
        assert_eq!(mock.requests().len(), 1);
    }

    #[tokio::test]
    async fn concurrent_resolvers_share_failure_and_return_concrete_legacy_routes() {
        let mock = SequencedHttpClient::new([MockHttpResponse::error(
            http::StatusCode::SERVICE_UNAVAILABLE,
            "secret-provider-diagnostic",
        )]);
        let a = client(
            "concurrent-account",
            "https://concurrent.test",
            mock.clone(),
        );
        let b = a.clone();
        let (responses, chat) = tokio::join!(
            resolve_route(&a, "CoDeX-new", None),
            resolve_route(&b, "ordinary", None),
        );
        assert_eq!(responses, Ok(Route::Responses));
        assert_eq!(chat, Ok(Route::Chat));
        assert_eq!(mock.requests().len(), 1);
    }

    #[tokio::test]
    async fn absent_model_and_missing_metadata_fall_back_but_empty_is_rejected() {
        let mock = SequencedHttpClient::new([MockHttpResponse::success(
            r#"{"data":[{"id":"codex-missing"},{"id":"ordinary-empty","supported_endpoints":[]}]}"#,
        )]);
        let client = client("fallback-account", "https://fallback.test", mock.clone());
        assert_eq!(
            resolve_route(&client, "codex-missing", None).await,
            Ok(Route::Responses)
        );
        assert_eq!(
            resolve_route(&client, "absent", None).await,
            Ok(Route::Chat)
        );
        assert!(resolve_route(&client, "ordinary-empty", None)
            .await
            .is_err());
        assert_eq!(mock.requests().len(), 1);
    }

    #[tokio::test]
    async fn cache_is_bounded() {
        let mock = SequencedHttpClient::new(
            (0..=MAX_ENTRIES).map(|_| MockHttpResponse::success(r#"{"data":[]}"#)),
        );
        let mut cache = Cache::default();
        for i in 0..=MAX_ENTRIES {
            cache
                .catalog(&client(
                    &i.to_string(),
                    "https://bounded.test",
                    mock.clone(),
                ))
                .await
                .unwrap();
        }
        assert_eq!(cache.entries.len(), MAX_ENTRIES);
    }
}
