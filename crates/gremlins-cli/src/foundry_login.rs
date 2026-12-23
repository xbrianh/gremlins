//! Interactive setup; configuration and discovery stay behind foundry_auth.
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, IsTerminal, Write};
use std::process::{Command, Stdio};

use gremlins::clients::foundry_auth::{self, Auth, Deployment, Protocol};

pub fn run() -> Result<(), String> {
    if !io::stdin().is_terminal() {
        return Err("Foundry login requires terminal stdin. See README.md, Microsoft Foundry, for hand-written configuration.".into());
    }
    let signed_in = account()?;
    let (endpoint, deployments, auth) = if signed_in {
        match discover()? {
            Some(connection) => connection,
            None => manual(true)?,
        }
    } else {
        manual(false)?
    };
    eprintln!("Endpoint: {endpoint}\nAuth: {auth}\nDeployments:");
    for (name, protocol) in &deployments {
        eprintln!("  {name}: {protocol}");
    }
    if foundry_auth::is_configured()?
        && !confirm("Replace the existing Foundry connection? [y/N] ", false)?
    {
        return Err("Foundry login cancelled; configuration unchanged".into());
    }
    let references: Vec<_> = deployments
        .keys()
        .map(|name| format!("model://foundry/{name}"))
        .collect();
    let path = foundry_auth::save(&endpoint, auth, deployments)?;
    println!("Saved Foundry connection to {}", path.display());
    for reference in references {
        println!("{reference}");
    }
    println!("Run gremlins auth foundry status to inspect it, or gremlins auth foundry test to verify access (billable).");
    Ok(())
}

fn account() -> Result<bool, String> {
    match foundry_auth::account() {
        Ok(account) => {
            eprintln!("Azure account: {} ({})", account.name, account.id);
            return Ok(true);
        }
        Err(error) if error.is_cli_missing() => {
            eprintln!("Azure CLI (az) is not on PATH; continuing with manual setup.");
            return Ok(false);
        }
        Err(error) => {
            eprintln!("Azure discovery unavailable: {error}");
            if !error.requires_sign_in() {
                return Ok(false);
            }
        }
    }
    if !confirm("Run az login? [Y/n] ", true)? {
        return Ok(false);
    }
    let result = Command::new("az")
        .arg("login")
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status();
    match result {
        Ok(status) if status.success() => {}
        Ok(status) if status.code().is_none() => {
            return Err("Foundry login interrupted; configuration unchanged".into());
        }
        Ok(_) => eprintln!("az login failed; checking the account once more."),
        Err(error) => {
            eprintln!("Could not run az login: {error}. Continuing with manual setup.");
            return Ok(false);
        }
    }
    match foundry_auth::account() {
        Ok(account) => {
            eprintln!("Azure account: {} ({})", account.name, account.id);
            Ok(true)
        }
        Err(error) => {
            eprintln!("Azure discovery unavailable after login: {error}");
            Ok(false)
        }
    }
}

type Connection = (String, BTreeMap<String, Protocol>, Auth);

fn discover() -> Result<Option<Connection>, String> {
    let subscriptions = match foundry_auth::subscriptions() {
        Ok(items) if !items.is_empty() => items,
        Ok(_) => {
            eprintln!("No subscriptions found; continuing with manual setup.");
            return Ok(None);
        }
        Err(error) => {
            eprintln!("Cannot list subscriptions: {error}. Continuing with manual setup.");
            return Ok(None);
        }
    };
    let subscription = if subscriptions.len() == 1 {
        &subscriptions[0]
    } else {
        for (index, item) in subscriptions.iter().enumerate() {
            eprintln!(
                "  {}) {} ({}){}",
                index + 1,
                item.name,
                item.id,
                if item.is_default { " [default]" } else { "" }
            );
        }
        let default = subscriptions.iter().position(|item| item.is_default);
        let names: Vec<_> = subscriptions
            .iter()
            .map(|item| vec![item.name.as_str(), item.id.as_str()])
            .collect();
        &subscriptions[choose_item("Subscription (number, name or ID)", &names, default)?]
    };
    eprintln!("Subscription: {} ({})", subscription.name, subscription.id);
    let resources = match foundry_auth::resources(&subscription.id) {
        Ok(items) if !items.is_empty() => items,
        Ok(_) => {
            eprintln!("No Foundry resources found; continuing with manual setup.");
            return Ok(None);
        }
        Err(error) => {
            eprintln!("Cannot list resources: {error}. Continuing with manual setup.");
            return Ok(None);
        }
    };
    for (index, resource) in resources.iter().enumerate() {
        eprintln!(
            "  {}) {} | group: {} | kind: {} | location: {} | endpoint: {}",
            index + 1,
            resource.name,
            resource.resource_group,
            resource.kind,
            resource.location,
            resource.endpoint
        );
    }
    let names: Vec<_> = resources
        .iter()
        .map(|item| vec![item.name.as_str()])
        .collect();
    let resource = &resources[choose_item("Resource (number or name)", &names, None)?];
    let endpoint = foundry_auth::normalize_endpoint(&resource.endpoint)?;
    let deployments = match foundry_auth::deployments(
        &subscription.id,
        &resource.resource_group,
        &resource.name,
    ) {
        Ok((items, not_offered)) => {
            if !not_offered.is_empty() {
                let descriptions: Vec<_> = not_offered
                    .iter()
                    .map(|item| format!("{} ({})", item.name, item.capabilities.join(", ")))
                    .collect();
                eprintln!(
                    "Not offered (no chat completion): {}",
                    descriptions.join(", ")
                );
            }
            if items.is_empty() {
                eprintln!("No chat-capable deployments found. Enter deployment names manually for {endpoint}.");
                manual_deployments()?
            } else {
                choose_deployments(&items)?
            }
        }
        Err(error) => {
            eprintln!("Cannot list deployments: {error}. Keeping endpoint {endpoint}; enter deployments manually.");
            manual_deployments()?
        }
    };
    if !subscription.is_default {
        eprintln!(
            "Discovery used this subscription without changing the Azure CLI default. Inference uses the active Azure CLI tenant. If the tenants differ, run `az account set --subscription {}` before testing or using this connection.",
            subscription.id
        );
    }
    Ok(Some((endpoint, deployments, Auth::Cli)))
}

fn choose_deployments(items: &[Deployment]) -> Result<BTreeMap<String, Protocol>, String> {
    for (index, item) in items.iter().enumerate() {
        let protocol = item
            .protocol
            .map(|value| value.to_string())
            .unwrap_or_else(|| "unknown; choose explicitly or skip".into());
        eprintln!(
            "  {}) {} | model: {} | version: {} | format: {} | protocol: {}",
            index + 1,
            item.name,
            item.model_name,
            item.model_version,
            item.format,
            protocol
        );
    }
    let names: Vec<_> = items.iter().map(|item| vec![item.name.as_str()]).collect();
    loop {
        let answer = prompt("Deployments (numbers or names, comma-separated, or all): ")?;
        let indices = match resolve_deployments(&answer, &names) {
            Ok(indices) => indices,
            Err(error) => {
                eprintln!("{error}");
                continue;
            }
        };
        let mut selected = BTreeMap::new();
        for index in indices {
            let item = &items[index];
            let protocol = match item.protocol {
                Some(protocol) => Some(protocol),
                None => {
                    eprintln!("Choose a protocol for {}. The deployment name does not determine its protocol.", item.name);
                    choose_protocol(true)?
                }
            };
            if let Some(protocol) = protocol {
                selected.insert(item.name.clone(), protocol);
            }
        }
        if !selected.is_empty() {
            return Ok(selected);
        }
        eprintln!("At least one deployment is required.");
    }
}

fn manual(signed_in: bool) -> Result<Connection, String> {
    eprintln!("Manual setup needs only invoke permission, not permission to list resources. Find the endpoint on the resource's Overview or Keys and Endpoint page in the Azure Portal, or the project Overview in the Foundry portal.");
    let endpoint = loop {
        let input = prompt("Resource name or endpoint: ")?;
        match foundry_auth::normalize_endpoint(&input) {
            Ok(endpoint) => break endpoint,
            Err(error) => eprintln!("Invalid endpoint: {error}"),
        }
    };
    let deployments = manual_deployments()?;
    let auths = [
        Auth::Cli,
        Auth::ClientSecret,
        Auth::ManagedIdentity,
        Auth::Default,
    ];
    let default = if signed_in { Auth::Cli } else { Auth::Default };
    let auth = choose_value("Credential method", &auths, Some(default))?;
    Ok((endpoint, deployments, auth))
}

fn manual_deployments() -> Result<BTreeMap<String, Protocol>, String> {
    eprintln!("Deployment names appear under Models + endpoints in the Foundry portal.");
    let mut deployments = BTreeMap::new();
    loop {
        let name = prompt("Deployment name (blank to finish): ")?;
        if name.is_empty() {
            if deployments.is_empty() {
                eprintln!("At least one deployment is required.");
                continue;
            }
            return Ok(deployments);
        }
        if deployments.contains_key(&name) {
            eprintln!("That deployment is already selected.");
            continue;
        }
        if let Some(protocol) = choose_protocol(false)? {
            deployments.insert(name, protocol);
        }
    }
}

fn choose_protocol(skip: bool) -> Result<Option<Protocol>, String> {
    let protocols = [Protocol::AnthropicMessages, Protocol::OpenaiResponses];
    for (index, protocol) in protocols.iter().enumerate() {
        eprintln!("  {}) {protocol}", index + 1);
    }
    if skip {
        eprintln!("  3) Skip this deployment");
    }
    loop {
        let answer = prompt("Protocol (name or number): ")?;
        if skip && (answer.eq_ignore_ascii_case("skip") || answer == "3") {
            return Ok(None);
        }
        if let Some(protocol) = match_value(&answer, &protocols) {
            return Ok(Some(protocol));
        }
        eprintln!(
            "Choose a listed protocol{}.",
            if skip { " or skip" } else { "" }
        );
    }
}

fn match_value<T: Copy + std::fmt::Display>(answer: &str, values: &[T]) -> Option<T> {
    values.iter().enumerate().find_map(|(index, value)| {
        (answer.eq_ignore_ascii_case(&value.to_string()) || answer == (index + 1).to_string())
            .then_some(*value)
    })
}

fn choose_value<T: Copy + std::fmt::Display>(
    label: &str,
    values: &[T],
    default: Option<T>,
) -> Result<T, String> {
    for (index, value) in values.iter().enumerate() {
        eprintln!("  {}) {value}", index + 1);
    }
    let suffix = default
        .map(|value| format!(" [{value}]"))
        .unwrap_or_default();
    loop {
        let answer = prompt(&format!("{label} (name or number){suffix}: "))?;
        if answer.is_empty() {
            if let Some(value) = default {
                return Ok(value);
            }
        }
        if let Some(value) = match_value(&answer, values) {
            return Ok(value);
        }
        eprintln!("Choose a listed value.");
    }
}

fn resolve_choice(answer: &str, items: &[Vec<&str>]) -> Result<usize, String> {
    let answer = answer.trim();
    let lowercase = answer.to_lowercase();
    let matches: Vec<_> = items
        .iter()
        .enumerate()
        .filter(|(_, names)| names.iter().any(|name| name.to_lowercase() == lowercase))
        .map(|(index, _)| index)
        .collect();
    match matches.as_slice() {
        [index] => Ok(*index),
        [] => answer
            .parse::<usize>()
            .ok()
            .and_then(|number| number.checked_sub(1))
            .filter(|&index| index < items.len())
            .ok_or_else(|| format!("No match for: {answer}.")),
        _ => Err(format!(
            "Ambiguous: {answer}. Enter the number or a unique name."
        )),
    }
}

fn resolve_deployments(answer: &str, items: &[Vec<&str>]) -> Result<BTreeSet<usize>, String> {
    if answer.trim().eq_ignore_ascii_case("all") {
        return Ok((0..items.len()).collect());
    }
    let mut indices = BTreeSet::new();
    let mut errors = Vec::new();
    for part in answer.split(',') {
        match resolve_choice(part, items) {
            Ok(index) => {
                indices.insert(index);
            }
            Err(error) => errors.push(error),
        }
    }
    if errors.is_empty() {
        Ok(indices)
    } else {
        Err(errors.join(" "))
    }
}

fn choose_item(label: &str, names: &[Vec<&str>], default: Option<usize>) -> Result<usize, String> {
    let suffix = default
        .map(|index| format!(" [{}]", index + 1))
        .unwrap_or_default();
    loop {
        let answer = prompt(&format!("{label}{suffix}: "))?;
        if answer.is_empty() {
            if let Some(index) = default {
                return Ok(index);
            }
        }
        match resolve_choice(&answer, names) {
            Ok(index) => return Ok(index),
            Err(error) => eprintln!("{error}"),
        }
    }
}

fn confirm(message: &str, default: bool) -> Result<bool, String> {
    loop {
        match prompt(message)?.to_ascii_lowercase().as_str() {
            "" => return Ok(default),
            "y" | "yes" => return Ok(true),
            "n" | "no" => return Ok(false),
            _ => eprintln!("Enter yes or no."),
        }
    }
}

fn prompt(message: &str) -> Result<String, String> {
    eprint!("{message}");
    io::stderr().flush().map_err(|error| error.to_string())?;
    let mut answer = String::new();
    if io::stdin()
        .read_line(&mut answer)
        .map_err(|error| error.to_string())?
        == 0
    {
        return Err("Foundry login aborted: end of input; configuration unchanged".into());
    }
    Ok(answer.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn choice_resolution_table() {
        let subscriptions = vec![
            vec!["Équipe", "sub-1"],
            vec!["équipe", "sub-2"],
            vec!["Équipe, West", "2"],
        ];
        let resources = vec![vec!["All"], vec!["Other"]];
        for (items, answer, expected) in [
            (&subscriptions, "1", 0),
            (&subscriptions, "éQUIPE, west", 2),
            (&subscriptions, "sub-2", 1),
            (&subscriptions, "2", 2),
            (&resources, "All", 0),
        ] {
            assert_eq!(resolve_choice(answer, items).unwrap(), expected, "{answer}");
        }
        let deployments = vec![vec!["GPT-Chat"], vec!["Claude-Sonnet"]];
        for (answer, expected) in [
            ("1, Claude-Sonnet", BTreeSet::from([0, 1])),
            ("all", BTreeSet::from([0, 1])),
        ] {
            assert_eq!(
                resolve_deployments(answer, &deployments).unwrap(),
                expected,
                "{answer}"
            );
        }
        let error = resolve_choice("Équipe", &subscriptions).unwrap_err();
        assert!(error.contains("Équipe"), "{error}");
        assert!(error.to_lowercase().contains("ambigu"), "{error}");
        let error = resolve_deployments("2, nope", &deployments).unwrap_err();
        assert!(error.contains("nope"), "{error}");
    }
}
