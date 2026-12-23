//! Read-only Azure CLI discovery for Foundry setup.

use std::fmt;
use std::process::Command;

use serde::Deserialize;

use super::foundry::{protocol_for_format, resource_endpoint, Protocol};

#[derive(Debug, PartialEq, Eq)]
pub struct Account {
    pub id: String,
    pub name: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Subscription {
    pub id: String,
    pub name: String,
    pub is_default: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Resource {
    pub name: String,
    pub resource_group: String,
    pub kind: String,
    pub location: String,
    pub endpoint: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Deployment {
    pub name: String,
    pub model_name: String,
    pub model_version: String,
    pub format: String,
    pub protocol: Option<Protocol>,
}

#[derive(Debug)]
pub struct Unavailable {
    reason: String,
    cli_missing: bool,
    sign_in_required: bool,
}

impl fmt::Display for Unavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for Unavailable {}

impl Unavailable {
    pub fn is_cli_missing(&self) -> bool {
        self.cli_missing
    }

    /// Whether Azure CLI explicitly requested authentication.
    pub fn requires_sign_in(&self) -> bool {
        self.sign_in_required
    }

    fn other(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            cli_missing: false,
            sign_in_required: false,
        }
    }
}

fn run(args: &[&str]) -> Result<Vec<u8>, Unavailable> {
    let output = Command::new("az")
        .args(args)
        .args(["-o", "json"])
        .output()
        .map_err(|error| Unavailable {
            reason: format!("could not run Azure CLI: {error}"),
            cli_missing: error.kind() == std::io::ErrorKind::NotFound,
            sign_in_required: false,
        })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let reason = stderr
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("Azure CLI exited with {}", output.status));
        let diagnostic = stderr.to_ascii_lowercase();
        let sign_in_required = args == ["account", "show"]
            && ["please run 'az login'", "please run \"az login\""]
                .iter()
                .any(|marker| diagnostic.contains(marker));
        return Err(Unavailable {
            reason,
            cli_missing: false,
            sign_in_required,
        });
    }
    Ok(output.stdout)
}

pub fn account() -> Result<Account, Unavailable> {
    parse_account(&run(&["account", "show"])?)
}

pub fn subscriptions() -> Result<Vec<Subscription>, Unavailable> {
    parse_subscriptions(&run(&[
        "account",
        "list",
        "--query",
        "[?state=='Enabled']",
    ])?)
}

pub fn resources(subscription: &str) -> Result<Vec<Resource>, Unavailable> {
    parse_resources(&run(&[
        "cognitiveservices",
        "account",
        "list",
        "--subscription",
        subscription,
    ])?)
}

pub fn deployments(
    subscription: &str,
    group: &str,
    name: &str,
) -> Result<Vec<Deployment>, Unavailable> {
    parse_deployments(&run(&[
        "cognitiveservices",
        "account",
        "deployment",
        "list",
        "--subscription",
        subscription,
        "--resource-group",
        group,
        "--name",
        name,
    ])?)
}

fn parse<T: serde::de::DeserializeOwned>(json: &[u8]) -> Result<T, Unavailable> {
    serde_json::from_slice(json)
        .map_err(|error| Unavailable::other(format!("invalid Azure CLI JSON: {error}")))
}

#[derive(Deserialize)]
struct AccountJson {
    id: String,
    name: String,
}

fn parse_account(json: &[u8]) -> Result<Account, Unavailable> {
    let raw: AccountJson = parse(json)?;
    Ok(Account {
        id: raw.id,
        name: raw.name,
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubscriptionJson {
    id: String,
    name: String,
    #[serde(default)]
    is_default: bool,
}

fn parse_subscriptions(json: &[u8]) -> Result<Vec<Subscription>, Unavailable> {
    let raw: Vec<SubscriptionJson> = parse(json)?;
    Ok(raw
        .into_iter()
        .map(|item| Subscription {
            id: item.id,
            name: item.name,
            is_default: item.is_default,
        })
        .collect())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResourceJson {
    name: String,
    resource_group: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    location: String,
    #[serde(default)]
    properties: ResourceProperties,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResourceProperties {
    custom_sub_domain_name: Option<String>,
}

fn parse_resources(json: &[u8]) -> Result<Vec<Resource>, Unavailable> {
    let raw: Vec<ResourceJson> = parse(json)?;
    Ok(raw
        .into_iter()
        .filter_map(|item| {
            let endpoint = resource_endpoint(
                &item.kind,
                item.properties.custom_sub_domain_name.as_deref(),
            )?;
            Some(Resource {
                name: item.name,
                resource_group: item.resource_group,
                kind: item.kind,
                location: item.location,
                endpoint,
            })
        })
        .collect())
}

#[derive(Deserialize)]
struct DeploymentJson {
    name: String,
    properties: DeploymentProperties,
}

#[derive(Deserialize)]
struct DeploymentProperties {
    model: ModelJson,
}

#[derive(Deserialize)]
struct ModelJson {
    #[serde(default)]
    name: String,
    #[serde(default)]
    version: String,
    #[serde(default)]
    format: String,
}

fn parse_deployments(json: &[u8]) -> Result<Vec<Deployment>, Unavailable> {
    let raw: Vec<DeploymentJson> = parse(json)?;
    Ok(raw
        .into_iter()
        .map(|item| {
            let model = item.properties.model;
            Deployment {
                name: item.name,
                protocol: protocol_for_format(&model.format),
                model_name: model.name,
                model_version: model.version,
                format: model.format,
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsing_table() {
        #[derive(Debug, PartialEq, Eq)]
        enum Expected {
            Account(Account),
            Subscriptions(Vec<Subscription>),
            Resources(Vec<Resource>),
            Deployments(Vec<Deployment>),
        }

        for (command, fixture, expected) in [
            (
                "account",
                r#"{"id":"sub-1","name":"Work"}"#,
                Expected::Account(Account {
                    id: "sub-1".into(),
                    name: "Work".into(),
                }),
            ),
            (
                "subscriptions",
                r#"[
                    {"id":"sub-1","name":"Work","isDefault":true},
                    {"id":"sub-2","name":"Personal","isDefault":false}
                ]"#,
                Expected::Subscriptions(vec![
                    Subscription {
                        id: "sub-1".into(),
                        name: "Work".into(),
                        is_default: true,
                    },
                    Subscription {
                        id: "sub-2".into(),
                        name: "Personal".into(),
                        is_default: false,
                    },
                ]),
            ),
            (
                "resources",
                r#"[
                    {"name":"ai-resource","resourceGroup":"ai-group","kind":"AIServices","location":"eastus","properties":{"customSubDomainName":"my-ai"}},
                    {"name":"openai-resource","resourceGroup":"openai-group","kind":"OpenAI","location":"westus","properties":{"customSubDomainName":"my-openai"}},
                    {"name":"missing-subdomain","resourceGroup":"ai-group","kind":"AIServices","location":"eastus","properties":{}},
                    {"name":"unsupported","resourceGroup":"other-group","kind":"TextAnalytics","location":"westus","properties":{"customSubDomainName":"unsupported"}}
                ]"#,
                Expected::Resources(vec![
                    Resource {
                        name: "ai-resource".into(),
                        resource_group: "ai-group".into(),
                        kind: "AIServices".into(),
                        location: "eastus".into(),
                        endpoint: "https://my-ai.services.ai.azure.com".into(),
                    },
                    Resource {
                        name: "openai-resource".into(),
                        resource_group: "openai-group".into(),
                        kind: "OpenAI".into(),
                        location: "westus".into(),
                        endpoint: "https://my-openai.openai.azure.com".into(),
                    },
                ]),
            ),
            (
                "deployments",
                r#"[
                    {"name":"gpt-deployment","properties":{"model":{"name":"gpt-5","version":"2025-08-07","format":"OpenAI"}}},
                    {"name":"claude-deployment","properties":{"model":{"name":"claude-sonnet","version":"2025-09-29","format":"Anthropic"}}},
                    {"name":"llama-deployment","properties":{"model":{"name":"llama","version":"3.3","format":"Meta"}}}
                ]"#,
                Expected::Deployments(vec![
                    Deployment {
                        name: "gpt-deployment".into(),
                        model_name: "gpt-5".into(),
                        model_version: "2025-08-07".into(),
                        format: "OpenAI".into(),
                        protocol: Some(Protocol::OpenaiResponses),
                    },
                    Deployment {
                        name: "claude-deployment".into(),
                        model_name: "claude-sonnet".into(),
                        model_version: "2025-09-29".into(),
                        format: "Anthropic".into(),
                        protocol: Some(Protocol::AnthropicMessages),
                    },
                    Deployment {
                        name: "llama-deployment".into(),
                        model_name: "llama".into(),
                        model_version: "3.3".into(),
                        format: "Meta".into(),
                        protocol: None,
                    },
                ]),
            ),
        ] {
            let json = fixture.as_bytes();
            let actual = match &expected {
                Expected::Account(_) => Expected::Account(parse_account(json).unwrap()),
                Expected::Subscriptions(_) => {
                    Expected::Subscriptions(parse_subscriptions(json).unwrap())
                }
                Expected::Resources(_) => Expected::Resources(parse_resources(json).unwrap()),
                Expected::Deployments(_) => Expected::Deployments(parse_deployments(json).unwrap()),
            };
            assert_eq!(actual, expected, "{command}");
        }
    }
}
