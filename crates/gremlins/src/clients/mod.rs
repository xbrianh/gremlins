pub(crate) mod agent;

pub(crate) mod anthropic_bearer_http;
pub(crate) mod azure_openai_responses_http;
pub mod backend;
pub mod backends;
pub(crate) mod cancel;
pub use cancel::CancelToken;
pub(crate) mod cancels;
pub mod chatgpt_auth;
pub mod client;
pub(crate) mod path_context;
pub(crate) use client::run_naked;
pub(crate) mod compaction;
pub mod config;
pub mod conversation;
#[cfg(feature = "copilot-test-support")]
mod copilot_test_support;
#[cfg(feature = "copilot-test-support")]
#[doc(hidden)]
pub use copilot_test_support::with_copilot_test_endpoints;
#[cfg(feature = "copilot-test-support")]
pub(crate) use copilot_test_support::{
    copilot_test_catalog_base, copilot_test_exchange_url, copilot_test_refresh_url,
};
pub(crate) mod error;
// Internal endpoint; provider-loop consumption arrives separately.
#[allow(dead_code)]
pub(crate) mod execution_input;
pub(crate) mod format;
pub mod github_auth;
pub(crate) mod interactive;
pub use interactive::InteractiveSession;
pub(crate) mod lazy_auth_http;
pub(crate) mod naked_conversation;
pub(crate) mod native;
pub mod openai_protocol;
pub mod params;
pub mod protocol;
pub(crate) mod request_usage;
pub(crate) mod shell_parse;
pub(crate) mod stream_json;
pub(crate) mod token_provider;
pub(crate) mod tools;
mod usage_normalize;

/// Names accepted in model specs, in backend registration order.
pub fn provider_names() -> impl Iterator<Item = &'static str> {
    backends::registry().into_iter().map(|entry| entry.name)
}

/// Backend names that provide model catalog discovery.
pub fn model_catalog_names() -> impl Iterator<Item = &'static str> {
    backends::registry()
        .into_iter()
        .filter(|entry| entry.list_models.is_some())
        .map(|entry| entry.name)
}

/// Why model discovery produced no list.
#[derive(Debug)]
pub enum ListModelsError {
    /// No backend has this name.
    Unknown { registered: Vec<&'static str> },
    /// The backend is registered but cannot enumerate its models.
    Unsupported { backend: &'static str },
    /// Discovery ran and failed.
    Failed(String),
}

/// List the models `backend` offers the current account, as canonical URIs.
///
/// The backend is resolved before any credential lookup.
pub async fn list_models(
    backend: &str,
) -> Result<Vec<crate::model_uri::ModelURI>, ListModelsError> {
    let registry = backends::registry();
    let Some(entry) = registry.iter().find(|entry| entry.name == backend) else {
        return Err(ListModelsError::Unknown {
            registered: registry.iter().map(|entry| entry.name).collect(),
        });
    };
    let Some(list) = entry.list_models else {
        return Err(ListModelsError::Unsupported {
            backend: entry.name,
        });
    };
    let slugs = list().await.map_err(ListModelsError::Failed)?;
    slugs
        .into_iter()
        .map(|slug| {
            crate::model_uri::ModelURI::from_parts(entry.name.to_string(), slug, Default::default())
                .map_err(ListModelsError::Failed)
        })
        .collect()
}

#[cfg(test)]
mod test_helpers {
    pub(crate) fn test_dyn_http() -> rig_core::http_client::DynHttpClient {
        rig_core::http_client::DynHttpClient::new(rig_reqwest::shared())
    }
}
