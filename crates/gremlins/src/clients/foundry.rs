//! Microsoft Foundry connection configuration, identity and routing.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use rig_core::http_client::DynHttpClient;
use rig_reqwest::ReqwestClient;
use serde::{Deserialize, Serialize};

use super::config;
use super::lazy_auth_http::{BearerStrategy, LazyAuthHttpClient};
use super::token_provider::{
    AzureCliProvider, ClientSecretProvider, DefaultAzureProvider, ManagedIdentityProvider,
    TokenProvider,
};

const TOKEN_SCOPE: &str = "https://cognitiveservices.azure.com/.default";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Protocol {
    AnthropicMessages,
    OpenaiResponses,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Auth {
    Cli,
    ClientSecret,
    ManagedIdentity,
    #[default]
    Default,
}

impl Protocol {
    fn as_str(self) -> &'static str {
        match self {
            Self::AnthropicMessages => "anthropic-messages",
            Self::OpenaiResponses => "openai-responses",
        }
    }
}

impl std::fmt::Display for Protocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Auth {
    fn as_str(self) -> &'static str {
        match self {
            Self::Cli => "cli",
            Self::ClientSecret => "client-secret",
            Self::ManagedIdentity => "managed-identity",
            Self::Default => "default",
        }
    }
}

impl std::fmt::Display for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Chat support is independent of the model format and protocol support.
pub(crate) fn non_chat_capabilities(capabilities: BTreeMap<String, String>) -> Option<Vec<String>> {
    if capabilities
        .get("chatCompletion")
        .is_some_and(|value| capability_enabled(value))
    {
        return None;
    }
    Some(
        capabilities
            .into_iter()
            .filter_map(|(key, value)| capability_enabled(&value).then_some(key))
            .collect(),
    )
}

fn capability_enabled(value: &str) -> bool {
    value.eq_ignore_ascii_case("true")
}

pub(crate) fn protocol_for_format(format: &str) -> Option<Protocol> {
    match format {
        "Anthropic" => Some(Protocol::AnthropicMessages),
        "OpenAI" => Some(Protocol::OpenaiResponses),
        _ => None,
    }
}

pub(crate) fn resource_endpoint(kind: &str, subdomain: Option<&str>) -> Option<String> {
    let subdomain = subdomain.filter(|value| !value.is_empty())?;
    match kind {
        "AIServices" => normalize_endpoint(subdomain).ok(),
        "OpenAI" => normalize_endpoint(&format!("https://{subdomain}.openai.azure.com")).ok(),
        _ => None,
    }
}

/// Persist a normalized Foundry connection without changing other providers.
pub(crate) fn save(
    endpoint: &str,
    auth: Auth,
    deployments: BTreeMap<String, Protocol>,
) -> Result<PathBuf, String> {
    #[derive(Serialize)]
    struct SavedSection {
        endpoint: String,
        auth: Auth,
        deployments: BTreeMap<String, Protocol>,
    }
    let section = SavedSection {
        endpoint: endpoint.to_owned(),
        auth,
        deployments,
    };
    let value = serde_yaml::to_value(section).map_err(config_error)?;
    config::replace_foundry_section(value)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Section {
    #[serde(default)]
    auth: Auth,
    deployments: BTreeMap<String, Protocol>,
}

impl Section {
    fn is_present() -> Result<bool, String> {
        config::read_foundry_section()
            .map(|section| section.is_some())
            .map_err(config_error)
    }

    fn load() -> Result<(Self, String), String> {
        let raw = config::read_foundry_section()
            .map_err(config_error)?
            .ok_or_else(|| {
                config_error(
                    "run gremlins auth foundry login or add a foundry section to providers.yaml",
                )
            })?;
        Self::parse(raw)
    }

    fn parse(raw: serde_yaml::Value) -> Result<(Self, String), String> {
        let serde_yaml::Value::Mapping(mut mapping) = raw else {
            return Err(config_error("expected a mapping"));
        };
        let (key, value) = match (mapping.remove("resource"), mapping.remove("endpoint")) {
            (Some(value), None) => ("resource", value),
            (None, Some(value)) => ("endpoint", value),
            _ => return Err(config_error("supply exactly one of resource or endpoint")),
        };
        let serde_yaml::Value::String(input) = value else {
            return Err(config_error(format!("{key}: expected a string")));
        };
        let section: Self =
            serde_yaml::from_value(serde_yaml::Value::Mapping(mapping)).map_err(config_error)?;
        let endpoint = normalize_endpoint(&input).map_err(config_error)?;
        Ok((section, endpoint))
    }
}

fn config_error(error: impl std::fmt::Display) -> String {
    format!("{}: foundry: {error}", config::providers_path().display())
}

/// Normalize a resource name or resource URL to its origin.
pub(crate) fn normalize_endpoint(input: &str) -> Result<String, String> {
    let resource = input.as_bytes();
    if (2..=64).contains(&resource.len())
        && resource.first().is_some_and(u8::is_ascii_alphanumeric)
        && resource.last().is_some_and(u8::is_ascii_alphanumeric)
        && resource
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || *c == b'-')
    {
        return Ok(format!(
            "https://{}.services.ai.azure.com",
            input.to_ascii_lowercase()
        ));
    }
    let invalid = || {
        "invalid endpoint; supply a resource name or resource endpoint such as https://<resource>.services.ai.azure.com".to_owned()
    };
    let (scheme, remainder) = input.split_once("://").ok_or_else(invalid)?;
    let authority = remainder
        .split(['/', '\\', '?', '#'])
        .next()
        .unwrap_or_default();
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
        || authority.is_empty()
        || authority
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(invalid());
    }
    let url = reqwest::Url::parse(input).map_err(|_| invalid())?;
    let local = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if url.host_str().is_none()
        || !(url.scheme() == "https" || (url.scheme() == "http" && local))
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(invalid());
    }
    if !recognized_endpoint_path(url.path()) {
        return Err(invalid());
    }
    Ok(url.origin().ascii_serialization())
}

fn recognized_endpoint_path(path: &str) -> bool {
    let path = path.strip_suffix('/').unwrap_or(path);
    match path {
        ""
        | "/openai"
        | "/openai/v1"
        | "/openai/v1/responses"
        | "/openai/v1/chat/completions"
        | "/openai/responses"
        | "/anthropic"
        | "/anthropic/v1"
        | "/anthropic/v1/messages"
        | "/models"
        | "/models/chat/completions" => true,
        _ => match path.split('/').collect::<Vec<_>>().as_slice() {
            ["", "openai", "deployments", name, "chat", "completions"]
            | ["", "api", "projects", name] => !name.is_empty(),
            _ => false,
        },
    }
}

pub(crate) fn is_configured() -> Result<bool, String> {
    Section::is_present()
}

pub(crate) fn deployment_names() -> Result<Vec<String>, String> {
    let (section, _) = Section::load()?;
    Ok(section.deployments.into_keys().collect())
}

pub(crate) struct Description {
    pub(crate) config_path: PathBuf,
    pub(crate) endpoint: String,
    pub(crate) auth: &'static str,
    pub(crate) deployments: Vec<DeploymentDescription>,
}

pub(crate) struct DeploymentDescription {
    pub(crate) name: String,
    pub(crate) protocol: &'static str,
    pub(crate) inference_url: String,
}

pub(crate) fn describe() -> Result<Description, String> {
    let (section, endpoint) = Section::load()?;
    let auth = section.auth.as_str();
    let deployments = section
        .deployments
        .into_iter()
        .map(|(name, protocol)| {
            let (_, inference_url) = deployment_urls(&endpoint, protocol);
            DeploymentDescription {
                name,
                protocol: protocol.as_str(),
                inference_url,
            }
        })
        .collect();
    Ok(Description {
        config_path: config::providers_path(),
        endpoint,
        auth,
        deployments,
    })
}

fn deployment_urls(endpoint: &str, protocol: Protocol) -> (String, String) {
    let (path, operation) = match protocol {
        Protocol::AnthropicMessages => ("anthropic", "v1/messages"),
        Protocol::OpenaiResponses => ("openai/v1", "responses"),
    };
    let base_url = format!("{endpoint}/{path}");
    let inference_url = format!("{base_url}/{operation}");
    (base_url, inference_url)
}

pub(crate) struct Route {
    pub(crate) protocol: Protocol,
    pub(crate) base_url: String,
    pub(crate) transport: DynHttpClient,
}

pub(crate) struct Connection {
    endpoint: String,
    deployments: BTreeMap<String, Protocol>,
    transport: DynHttpClient,
    token_provider: Arc<dyn TokenProvider>,
}

impl Connection {
    pub(crate) fn new(
        endpoint: String,
        deployments: BTreeMap<String, Protocol>,
        token_provider: Arc<dyn TokenProvider>,
    ) -> Self {
        let transport = DynHttpClient::new(LazyAuthHttpClient::<BearerStrategy>::new(
            DynHttpClient::new(ReqwestClient::default()),
            Arc::clone(&token_provider),
            TOKEN_SCOPE.to_string(),
        ));
        Self {
            endpoint,
            deployments,
            transport,
            token_provider,
        }
    }

    pub(crate) async fn sign_in(&self) -> Result<(), String> {
        self.token_provider
            .get_token(TOKEN_SCOPE)
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    pub(crate) fn load() -> Result<Self, String> {
        let (section, endpoint) = Section::load()?;
        let provider: Arc<dyn TokenProvider> = match section.auth {
            Auth::Cli => Arc::new(AzureCliProvider::new()),
            Auth::ClientSecret => Arc::new(ClientSecretProvider::new()),
            Auth::ManagedIdentity => Arc::new(ManagedIdentityProvider::new()),
            Auth::Default => Arc::new(DefaultAzureProvider::new()),
        };
        Ok(Self::new(endpoint, section.deployments, provider))
    }

    pub(crate) fn route(&self, deployment: &str) -> Result<Route, String> {
        let protocol = *self.deployments.get(deployment).ok_or_else(|| config_error(format!(
            "deployment {deployment:?} is not configured; add it under foundry.deployments in providers.yaml"
        )))?;
        let (base_url, _) = deployment_urls(&self.endpoint, protocol);
        Ok(Route {
            protocol,
            base_url,
            transport: self.transport.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn save_round_trip_preserves_other_providers() {
        let _sandbox = crate::test_support::Sandbox::with_providers(
            "copilot:\n  github-token: keep\n  custom: [one, two]\nopaque: true\nfoundry:\n  resource: old-resource\n  deployments: {}\n",
        );
        let before: serde_yaml::Value =
            serde_yaml::from_str(&std::fs::read_to_string(config::providers_path()).unwrap())
                .unwrap();
        let deployments = BTreeMap::from([
            ("claude".into(), Protocol::AnthropicMessages),
            ("gpt".into(), Protocol::OpenaiResponses),
        ]);
        let path = save(
            "https://my-resource.services.ai.azure.com",
            Auth::Cli,
            deployments.clone(),
        )
        .unwrap();
        assert_eq!(path, config::providers_path());
        let (section, endpoint) = Section::load().unwrap();
        assert_eq!(endpoint, "https://my-resource.services.ai.azure.com");
        assert_eq!(section.auth, Auth::Cli);
        assert_eq!(section.deployments, deployments);
        let after: serde_yaml::Value =
            serde_yaml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(after["copilot"], before["copilot"]);
        assert_eq!(after["opaque"], before["opaque"]);
    }

    #[test]
    fn resource_endpoints_normalize_to_origins() {
        for (input, expected) in [
            ("my-res", "https://my-res.services.ai.azure.com"),
            ("https://my-res.services.ai.azure.com/", "https://my-res.services.ai.azure.com"),
            ("https://my-res.openai.azure.com/openai", "https://my-res.openai.azure.com"),
            ("https://my-res.openai.azure.com/openai/v1/", "https://my-res.openai.azure.com"),
            ("https://my-res.services.ai.azure.com/models", "https://my-res.services.ai.azure.com"),
            ("https://my-res.services.ai.azure.com/api/projects/p1", "https://my-res.services.ai.azure.com"),
            ("https://my-res.services.ai.azure.com/anthropic/v1/messages", "https://my-res.services.ai.azure.com"),
            ("https://my-res.openai.azure.com/openai/deployments/gpt/chat/completions?api-version=2024-10-21", "https://my-res.openai.azure.com"),
            ("http://127.0.0.1:8080", "http://127.0.0.1:8080"),
            ("http://[::1]:8080", "http://[::1]:8080"),
            ("My-Res", "https://my-res.services.ai.azure.com"),
            ("HTTPS://my-res", "https://my-res"),
        ] {
            assert_eq!(normalize_endpoint(input).unwrap(), expected, "{input}");
        }
        for input in [
            "https:my-res",
            "https:///my-res",
            "https://my-\tres",
            "http://my-res.services.ai.azure.com",
            "https://my-res.services.ai.azure.com/foo",
            "https://gateway.example.com/api/custom/v1",
            "https://my-res.services.ai.azure.com/anthropic/extra",
            "https://my-res.openai.azure.com/openai/deployments/gpt",
            "-invalid",
        ] {
            let error = normalize_endpoint(input).unwrap_err();
            assert!(
                error.contains("resource name") && error.contains("resource endpoint"),
                "{error}"
            );
        }
    }

    #[test]
    fn section_schema_is_explicit() {
        for (yaml, rejected) in [
            ("resource: my-resource\ndeployments:\n  claude-sonnet: anthropic-messages\n  gpt-5: openai-responses", None),
            ("resource: my-resource\nendpoint: https://example.com\ndeployments: {}", Some("resource or endpoint")),
            ("resource: my-resource\nendpoint:\ndeployments: {}", Some("resource or endpoint")),
            ("resource:\ndeployments: {}", Some("resource: expected a string")),
            ("endpoint:\ndeployments: {}", Some("endpoint: expected a string")),
            ("resource: my-resource\nauthh: cli\ndeployments: {}", Some("authh")),
            ("resource: my-resource\nauth: secret\ndeployments: {}", Some("secret")),
            ("resource: my-resource\ndeployments: {gpt: guess}", Some("guess")),
        ] {
            let parsed = Section::parse(serde_yaml::from_str(yaml).unwrap());
            if let Some(rejected) = rejected {
                let error = parsed.unwrap_err();
                assert!(error.contains(rejected), "{error}");
                assert!(error.contains(&config::providers_path().display().to_string()), "{error}");
            } else {
                let (section, endpoint) = parsed.unwrap();
                assert_eq!(section.auth, Auth::Default);
                assert_eq!(endpoint, "https://my-resource.services.ai.azure.com");
                assert_eq!(section.deployments.len(), 2);
            }
        }
    }
}
