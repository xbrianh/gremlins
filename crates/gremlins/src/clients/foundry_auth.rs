//! Local Foundry configuration and explicit live access checks.

use std::path::PathBuf;
use std::sync::LazyLock;

use futures::StreamExt;
use regex::Regex;
use rig_core::completion::{CompletionRequest, Message};
use rig_core::error::{ErrorKind, ProviderError};

use super::foundry::{self, Connection};
use super::token_provider::SERVICE_PRINCIPAL_VARIABLES;

pub use super::foundry::{Auth, Protocol};
pub use super::foundry_discovery::{
    account, deployments, resources, subscriptions, Account, Deployment, NonChatDeployment,
    Resource, Subscription, Unavailable,
};

pub fn normalize_endpoint(input: &str) -> Result<String, String> {
    foundry::normalize_endpoint(input)
}

/// Whether saving would replace an existing section, even if it is invalid.
pub fn is_configured() -> Result<bool, String> {
    foundry::is_configured()
}

pub fn save(
    endpoint: &str,
    auth: Auth,
    deployments: std::collections::BTreeMap<String, Protocol>,
) -> Result<PathBuf, String> {
    foundry::save(endpoint, auth, deployments)
}

#[derive(Debug)]
pub struct Status {
    pub config_path: PathBuf,
    pub endpoint: String,
    pub auth: &'static str,
    pub variables: Vec<VariableStatus>,
    pub deployments: Vec<DeploymentStatus>,
}

#[derive(Debug)]
pub struct VariableStatus {
    pub name: &'static str,
    pub set: bool,
}

#[derive(Debug)]
pub struct DeploymentStatus {
    pub name: String,
    pub model_reference: String,
    pub protocol: &'static str,
    pub inference_url: String,
}

/// Inspect local configuration only, without constructing credentials.
pub fn status() -> Result<Status, String> {
    let description = foundry::describe()?;
    let variables = if matches!(description.auth, "client-secret" | "default") {
        SERVICE_PRINCIPAL_VARIABLES
            .into_iter()
            .map(|name| VariableStatus {
                name,
                set: std::env::var_os(name).is_some_and(|value| !value.is_empty()),
            })
            .collect()
    } else {
        Vec::new()
    };
    Ok(Status {
        config_path: description.config_path,
        endpoint: description.endpoint,
        auth: description.auth,
        variables,
        deployments: description
            .deployments
            .into_iter()
            .map(|deployment| DeploymentStatus {
                model_reference: format!("model://foundry/{}", deployment.name),
                name: deployment.name,
                protocol: deployment.protocol,
                inference_url: deployment.inference_url,
            })
            .collect(),
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    SignIn,
    Permission,
    UnknownDeployment,
    UnsupportedApi,
    Throttled,
    Connectivity,
    Other,
}

impl std::fmt::Display for FailureKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[derive(Debug)]
pub struct Failure {
    pub kind: FailureKind,
    pub detail: String,
}

impl Failure {
    pub fn next_step(&self) -> &'static str {
        match self.kind {
            FailureKind::SignIn => "For cli/default, run az login (with --tenant for another tenant); for client-secret, check the three service-principal variables shown by gremlins auth foundry status; for managed-identity, run where the identity is assigned.",
            FailureKind::Permission => "Ask for the Cognitive Services User (or Azure AI User) role on the resource.",
            FailureKind::UnknownDeployment => "Check the deployment name in the Foundry portal under Models + endpoints and the deployments key in providers.yaml.",
            FailureKind::UnsupportedApi => "The deployment may use the other protocol; change its protocol mapping in providers.yaml.",
            FailureKind::Throttled => "Access works but is rate limited; retry later.",
            FailureKind::Connectivity => "Check the endpoint shown by status and your network or proxy.",
            FailureKind::Other => "Report the HTTP status and error detail.",
        }
    }

    fn other(detail: String) -> Self {
        Self {
            kind: FailureKind::Other,
            detail: format!("HTTP status: none; {detail}"),
        }
    }
}

/// Acquire a credential without sending an inference request.
pub async fn check_sign_in() -> Result<(), Failure> {
    let connection = Connection::load().map_err(|detail| Failure {
        kind: FailureKind::SignIn,
        detail,
    })?;
    check_sign_in_with(&connection).await
}

pub(crate) async fn check_sign_in_with(connection: &Connection) -> Result<(), Failure> {
    connection.sign_in().await.map_err(|detail| Failure {
        kind: FailureKind::SignIn,
        detail,
    })
}

/// Send exactly one small, potentially billable request to a configured deployment.
pub async fn probe(deployment: &str) -> Result<(), Failure> {
    let connection = Connection::load().map_err(Failure::other)?;
    probe_with(&connection, deployment).await
}

pub(crate) async fn probe_with(connection: &Connection, deployment: &str) -> Result<(), Failure> {
    let backend = super::backends::foundry::dispatch(
        connection,
        deployment,
        &Default::default(),
        &Default::default(),
    )
    .map_err(Failure::other)?;
    let model = backend
        .build_model(&format!("foundry/{deployment}"))
        .ok_or_else(|| Failure::other("probe model is unavailable".into()))?;
    let request = CompletionRequest::from(vec![Message::user("Reply with OK.")]).max_tokens(16);
    let mut stream = model.stream(request).map_err(classify)?;
    while let Some(item) = stream.next().await {
        item.map_err(classify)?;
    }
    Ok(())
}

fn classify(error: ProviderError) -> Failure {
    let status = error.provider_response_status();
    let body = error.provider_response_json().ok().flatten();
    let code = body
        .as_ref()
        .and_then(|body| body.pointer("/error/code"))
        .and_then(serde_json::Value::as_str);
    let error_type = body
        .as_ref()
        .and_then(|body| body.pointer("/error/type"))
        .and_then(serde_json::Value::as_str);
    let message = body
        .as_ref()
        .and_then(|body| body.pointer("/error/message"))
        .and_then(serde_json::Value::as_str);
    let kind = match status.map(|status| status.as_u16()) {
        Some(401) => FailureKind::SignIn,
        Some(403) => FailureKind::Permission,
        Some(404) if code == Some("DeploymentNotFound") => FailureKind::UnknownDeployment,
        Some(404) => FailureKind::UnsupportedApi,
        Some(400 | 405)
            if code.is_some_and(unsupported_operation)
                || error_type.is_some_and(unsupported_operation) =>
        {
            FailureKind::UnsupportedApi
        }
        Some(429) => FailureKind::Throttled,
        None if matches!(error.kind(), ErrorKind::Http | ErrorKind::Timeout) => {
            FailureKind::Connectivity
        }
        _ => FailureKind::Other,
    };
    let detail = match (code.or(error_type), message) {
        (Some(code), Some(message)) => format!("{code}: {message}"),
        (Some(code), None) => code.to_string(),
        (None, Some(message)) => message.to_string(),
        _ => format!("{:?}", error.kind()),
    };
    let detail = if kind == FailureKind::Other {
        format!(
            "HTTP status: {}; {detail}",
            status
                .map(|status| status.to_string())
                .unwrap_or_else(|| "none".into())
        )
    } else {
        detail
    };
    Failure {
        kind,
        detail: sanitize_detail(&detail),
    }
}

fn sanitize_detail(detail: &str) -> String {
    static CREDENTIAL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i:\bBearer\s+)[A-Za-z0-9.+/~_=-]+|\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b")
            .expect("valid credential redaction pattern")
    });
    CREDENTIAL.replace_all(detail, "[redacted]").into_owned()
}

fn unsupported_operation(code: &str) -> bool {
    matches!(
        code.to_ascii_lowercase().as_str(),
        "operationnotsupported"
            | "unsupportedoperation"
            | "unsupportedapi"
            | "apinotsupported"
            | "unsupported_api"
            | "unsupported_operation"
            | "not_supported_error"
            | "unsupported_api_error"
            | "unsupported_operation_error"
    )
}

#[cfg(test)]
mod tests;
