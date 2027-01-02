use std::collections::HashMap;
use std::io;
use std::path::Path;

use log::warn;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

use crate::config::StrictString;

/// The `allowed_tools` entry of `native_block`, if any.
pub(crate) fn tool_filter(native_block: &HashMap<String, Vec<String>>) -> Option<Vec<String>> {
    native_block.get("allowed_tools").cloned()
}

// ---------------------------------------------------------------------------
// Providers — loaded from providers.yaml
// ---------------------------------------------------------------------------

/// Parsed content of providers.yaml.
#[derive(Debug, Clone, Default)]
pub struct Providers {
    api_keys: HashMap<String, String>,
    base_urls: HashMap<String, String>,
    tokens: HashMap<String, String>,
    client_ids: HashMap<String, String>,
    refresh_tokens: HashMap<String, String>,
    github_tokens: HashMap<String, String>,
}

/// Typed structure for providers.yaml — a newtype over the provider map.
/// The reserved `foundry` section is excluded when reading provider entries.
///
/// Uses `StrictString` for credential fields so non-string values (e.g.
/// integers) are rejected at the deserialization layer rather than silently
/// coerced by serde_yaml.
#[derive(Debug, Serialize, Clone, Default)]
pub struct ProvidersFile(pub HashMap<String, ProviderEntry>);

impl<'de> Deserialize<'de> for ProvidersFile {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut entries = HashMap::<String, serde_yaml::Value>::deserialize(deserializer)?;
        entries.remove("foundry");
        entries
            .into_iter()
            .map(|(name, value)| {
                serde_yaml::from_value(value)
                    .map_err(|error| serde::de::Error::custom(format!("{name}: {error}")))
                    .map(|entry| (name, entry))
            })
            .collect::<Result<HashMap<_, _>, _>>()
            .map(Self)
    }
}

/// Typed structure for a single provider entry in providers.yaml.
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
pub struct ProviderEntry {
    #[serde(rename = "api-key", default, skip_serializing_if = "Option::is_none")]
    api_key: Option<StrictString>,
    #[serde(rename = "base-url", default, skip_serializing_if = "Option::is_none")]
    base_url: Option<StrictString>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    token: Option<StrictString>,
    #[serde(rename = "client-id", default, skip_serializing_if = "Option::is_none")]
    client_id: Option<StrictString>,
    #[serde(
        rename = "refresh-token",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    refresh_token: Option<StrictString>,
    #[serde(
        rename = "github-token",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    github_token: Option<StrictString>,
}

impl ProviderEntry {
    /// The provider's API key, if set.
    pub fn api_key(&self) -> Option<&str> {
        self.api_key.as_ref().map(|s| s.0.as_str())
    }

    /// The provider's OAuth client id, if set.
    pub fn client_id(&self) -> Option<&str> {
        self.client_id.as_ref().map(|s| s.0.as_str())
    }

    /// The provider's OAuth refresh token, if set.
    pub fn refresh_token(&self) -> Option<&str> {
        self.refresh_token.as_ref().map(|s| s.0.as_str())
    }

    /// The provider's static GitHub access token, if set.
    pub fn github_token(&self) -> Option<&str> {
        self.github_token.as_ref().map(|s| s.0.as_str())
    }

    /// The provider's base URL, if set.
    pub fn base_url(&self) -> Option<&str> {
        self.base_url.as_ref().map(|s| s.0.as_str())
    }

    /// Set the provider's OAuth client id.
    pub fn set_client_id(&mut self, v: String) {
        self.client_id = Some(StrictString(v));
    }

    /// Set the provider's OAuth refresh token.
    pub fn set_refresh_token(&mut self, v: String) {
        self.refresh_token = Some(StrictString(v));
    }

    /// Set the provider's static GitHub access token.
    pub fn set_github_token(&mut self, v: String) {
        self.github_token = Some(StrictString(v));
    }

    /// Clear the provider's OAuth credentials (client id + refresh token + github token).
    pub fn clear_oauth(&mut self) {
        self.client_id = None;
        self.refresh_token = None;
        self.github_token = None;
    }

    /// Whether every field is unset.
    pub fn is_empty(&self) -> bool {
        self.api_key.is_none()
            && self.base_url.is_none()
            && self.token.is_none()
            && self.client_id.is_none()
            && self.refresh_token.is_none()
            && self.github_token.is_none()
    }
}

impl Providers {
    /// Load from `user_config_root() / "providers.yaml"`.
    pub(crate) fn load() -> Self {
        let path = providers_path();
        match parse_api_keys(&path) {
            Ok(providers) => providers,
            Err(e) => {
                if !matches!(&e, ProvidersError::Io(io_err) if io_err.kind() == std::io::ErrorKind::NotFound)
                {
                    warn!("failed to load {}: {e}", path.display());
                }
                Providers::default()
            }
        }
    }

    /// Get the API key for a provider name (e.g. "openai", "xai").
    pub(crate) fn get(&self, provider: &str) -> Option<&str> {
        self.api_keys
            .get(provider)
            .map(|s| s.as_str())
            .filter(|s| !s.trim().is_empty())
    }

    /// Get the base_url for a provider name.
    pub(crate) fn base_url(&self, provider: &str) -> Option<&str> {
        self.base_urls
            .get(provider)
            .map(|s| s.as_str())
            .filter(|s| !s.trim().is_empty())
    }

    /// Get the auth token for a provider name.
    pub(crate) fn token(&self, provider: &str) -> Option<&str> {
        self.tokens
            .get(provider)
            .map(|s| s.as_str())
            .filter(|s| !s.trim().is_empty())
    }

    /// Get the OAuth client id for a provider name.
    pub(crate) fn client_id(&self, provider: &str) -> Option<&str> {
        self.client_ids
            .get(provider)
            .map(|s| s.as_str())
            .filter(|s| !s.trim().is_empty())
    }

    /// Get the OAuth refresh token for a provider name.
    pub(crate) fn refresh_token(&self, provider: &str) -> Option<&str> {
        self.refresh_tokens
            .get(provider)
            .map(|s| s.as_str())
            .filter(|s| !s.trim().is_empty())
    }

    /// Get the static GitHub access token for a provider name.
    pub(crate) fn github_token(&self, provider: &str) -> Option<&str> {
        self.github_tokens
            .get(provider)
            .map(|s| s.as_str())
            .filter(|s| !s.trim().is_empty())
    }
}

/// Normalize a [`StrictString`] config value: trim surrounding whitespace
/// and drop values that become empty.
fn normalize(value: Option<StrictString>) -> Option<String> {
    value
        .map(|s| s.0)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Read an env var, trimming surrounding whitespace and ignoring empty values.
fn env_value(env_var_name: &str) -> Option<String> {
    std::env::var(env_var_name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn parse_api_keys(path: &Path) -> Result<Providers, ProvidersError> {
    let content = read_providers_text(path)?;
    let providers_file: ProvidersFile = serde_yaml::from_str(&content)?;
    let mut api_keys = HashMap::new();
    let mut base_urls = HashMap::new();
    let mut tokens = HashMap::new();
    let mut client_ids = HashMap::new();
    let mut refresh_tokens = HashMap::new();
    let mut github_tokens = HashMap::new();
    for (k, v) in providers_file.0 {
        if let Some(api_key) = normalize(v.api_key) {
            api_keys.insert(k.clone(), api_key);
        }
        if let Some(base_url) = normalize(v.base_url) {
            base_urls.insert(k.clone(), base_url);
        }
        if let Some(token) = normalize(v.token) {
            tokens.insert(k.clone(), token);
        }
        // Validate: refresh-token without client-id is an error — skip OAuth
        // fields for this entry but keep any non-OAuth fields that were
        // already processed above.
        let client_id = normalize(v.client_id);
        let refresh_token = normalize(v.refresh_token);
        if refresh_token.is_some() && client_id.is_none() {
            warn!(
                "providers.yaml entry {k:?} has refresh-token without client-id — ignoring OAuth fields"
            );
        } else {
            if let Some(cid) = client_id {
                client_ids.insert(k.clone(), cid);
            }
            if let Some(rt) = refresh_token {
                refresh_tokens.insert(k.clone(), rt);
            }
        }
        if let Some(gt) = normalize(v.github_token) {
            github_tokens.insert(k.clone(), gt);
        }
        if !api_keys.contains_key(&k)
            && !base_urls.contains_key(&k)
            && !tokens.contains_key(&k)
            && !client_ids.contains_key(&k)
            && !refresh_tokens.contains_key(&k)
            && !github_tokens.contains_key(&k)
        {
            warn!("providers.yaml entry {k:?} has no non-empty fields — skipping");
        }
    }
    Ok(Providers {
        api_keys,
        base_urls,
        tokens,
        client_ids,
        refresh_tokens,
        github_tokens,
    })
}

#[derive(Debug, thiserror::Error)]
pub enum ProvidersError {
    #[error("providers lock error: {0}")]
    Lock(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Yaml(#[from] serde_yaml::Error),
}

/// Resolve an API key for `provider`. Checks the named env var first,
/// then falls back to `providers.yaml`. Returns None if neither is set.
pub(crate) fn api_key(env_var_name: &str, provider_name: &str) -> Option<String> {
    if let Some(key) = env_value(env_var_name) {
        return Some(key);
    }
    Providers::load()
        .get(provider_name)
        .map(|s| s.trim().to_string())
}

/// Resolve base_url for a provider. Checks env var first, then providers.yaml, then default.
pub(crate) fn base_url(env_var_name: &str, provider_name: &str, default: &str) -> String {
    if let Some(val) = env_value(env_var_name) {
        return val;
    }
    Providers::load()
        .base_url(provider_name)
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|| default.to_string())
}

/// A statically configured secret together with the source that supplied it.
pub(crate) struct StaticSecret {
    /// Human-readable label of the winning source (never the secret itself).
    pub(crate) source: String,
    pub(crate) secret: String,
}

/// Look up a static auth token: a nonblank env var wins over providers.yaml's `token`.
pub(crate) fn static_token(env_var_name: &str, provider_name: &str) -> Option<StaticSecret> {
    if let Some(secret) = env_value(env_var_name) {
        return Some(StaticSecret {
            source: env_var_name.to_string(),
            secret,
        });
    }
    Providers::load()
        .token(provider_name)
        .map(|s| StaticSecret {
            source: format!("{provider_name}.token in providers.yaml"),
            secret: s.trim().to_string(),
        })
}

// ---------------------------------------------------------------------------
// providers.yaml read/write helpers
// ---------------------------------------------------------------------------

/// Path to `providers.yaml` under the user config root.
pub fn providers_path() -> std::path::PathBuf {
    crate::config::user_config_root().join("providers.yaml")
}

/// Content identity of `providers.yaml`, or a distinct identity when absent.
#[derive(PartialEq, Eq, Hash)]
pub(crate) struct ProvidersRevision(Option<[u8; 32]>);

tokio::task_local! {
    static PROVIDERS_SNAPSHOT: Option<Vec<u8>>;
}

pub(crate) fn with_providers_revision<T>(
    f: impl FnOnce(ProvidersRevision) -> Result<T, String>,
) -> Result<T, String> {
    let path = providers_path();
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("failed to read {}: {error}", path.display())),
    };
    let revision = ProvidersRevision(bytes.as_deref().map(|bytes| Sha256::digest(bytes).into()));
    PROVIDERS_SNAPSHOT.sync_scope(bytes, || f(revision))
}

fn read_providers_text(path: &Path) -> io::Result<String> {
    PROVIDERS_SNAPSHOT
        .try_with(|bytes| {
            let bytes = bytes
                .as_deref()
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
            std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
        })
        .unwrap_or_else(|_| std::fs::read_to_string(path))
}

/// Read the reserved Foundry section without interpreting its contents.
pub(crate) fn read_foundry_section() -> Result<Option<serde_yaml::Value>, ProvidersError> {
    let content = match read_providers_text(&providers_path()) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let root: serde_yaml::Value = serde_yaml::from_str(&content)?;
    Ok(root.get("foundry").cloned())
}

/// Replace only the reserved Foundry section, preserving all other values.
pub(crate) fn replace_foundry_section(
    section: serde_yaml::Value,
) -> Result<std::path::PathBuf, String> {
    let _lock = acquire_providers_lock()?;
    let path = providers_path();
    let mut root: serde_yaml::Value = match std::fs::read_to_string(&path) {
        Ok(content) => serde_yaml::from_str(&content)
            .map_err(|error| format!("failed to parse {}: {error}", path.display()))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            serde_yaml::Value::Mapping(serde_yaml::Mapping::new())
        }
        Err(error) => return Err(format!("failed to read {}: {error}", path.display())),
    };
    let mapping = root
        .as_mapping_mut()
        .ok_or_else(|| format!("{} is not a mapping", path.display()))?;
    mapping.insert(serde_yaml::Value::String("foundry".into()), section);
    let yaml = serde_yaml::to_string(&root)
        .map_err(|error| format!("failed to serialize {}: {error}", path.display()))?;
    #[cfg(not(unix))]
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| format!("failed to create {}: {error}", parent.display()))?;
    }
    write_atomic(&path, &yaml)
        .map_err(|error| format!("failed to write {}: {error}", path.display()))?;
    Ok(path)
}

/// Path to the advisory lock file for cross-process coordination of
/// providers.yaml mutations.
pub fn providers_lock_path() -> std::path::PathBuf {
    let mut p = providers_path().into_os_string();
    p.push(".lock");
    std::path::PathBuf::from(p)
}

/// An exclusive providers-file mutation guard. Dropping it releases the lock.
pub(crate) struct ProvidersLock {
    #[cfg(unix)]
    _file: std::fs::File,
}

/// Non-Unix platforms retain best-effort safety through atomic writes.
pub(crate) fn acquire_providers_lock() -> Result<ProvidersLock, String> {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;

        let path = providers_lock_path();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create dir for providers lock: {e}"))?;
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .map_err(|e| format!("failed to open providers lock {}: {e}", path.display()))?;
        let ret = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if ret != 0 {
            return Err(format!(
                "failed to lock providers.lock: {}",
                std::io::Error::last_os_error()
            ));
        }
        Ok(ProvidersLock { _file: file })
    }
    #[cfg(not(unix))]
    Ok(ProvidersLock {})
}

/// Read the OAuth client-id and refresh-token for `provider` directly from
/// `providers.yaml` on disk, bypassing any in-memory cache.
///
/// Returns `Ok((None, None))` when the file is absent.  Propagates parse
/// errors so malformed YAML is never silently overwritten.
pub(crate) fn read_oauth_credential(
    provider: &str,
) -> Result<(Option<String>, Option<String>), String> {
    let path = providers_path();
    let content = match std::fs::read_to_string(&path) {
        Ok(c) => c,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok((None, None));
        }
        Err(e) => return Err(format!("failed to read {}: {e}", path.display())),
    };
    let root: serde_yaml::Value = serde_yaml::from_str(&content)
        .map_err(|e| format!("failed to parse {}: {e}", path.display()))?;

    let entry = root.get(provider).and_then(|v| v.as_mapping());
    let client_id = entry
        .and_then(|m| m.get(serde_yaml::Value::String("client-id".into())))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let refresh_token = entry
        .and_then(|m| m.get(serde_yaml::Value::String("refresh-token".into())))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    Ok((client_id, refresh_token))
}

/// Load and parse `providers.yaml`, returning an empty file when it is absent.
pub fn load_providers_file() -> Result<ProvidersFile, ProvidersError> {
    let path = providers_path();
    match std::fs::read_to_string(&path) {
        Ok(content) => Ok(serde_yaml::from_str(&content)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(ProvidersFile::default()),
        Err(e) => Err(ProvidersError::Io(e)),
    }
}

/// Serialize `file` and write it to `providers.yaml`, creating the parent dir.
///
/// Loads the existing file as a `serde_yaml::Value` and patches individual
/// known fields per provider so that unknown keys, comments (best-effort),
/// and ordering for all providers are preserved.  Fields present in `file`
/// are upserted; fields set to `None` in the serialized entry are removed
/// from the mapping.  A provider whose entry is fully empty is removed
/// from the file.
pub fn save_providers_file(file: &ProvidersFile) -> Result<(), ProvidersError> {
    let _lock = acquire_providers_lock().map_err(ProvidersError::Lock)?;
    let path = providers_path();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    // Load existing file as Value to preserve unknown keys and key order.
    let mut root: serde_yaml::Value = match std::fs::read_to_string(&path) {
        Ok(content) => serde_yaml::from_str(&content)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            serde_yaml::Value::Mapping(serde_yaml::Mapping::new())
        }
        Err(e) => return Err(ProvidersError::Io(e)),
    };

    let mapping = match &mut root {
        serde_yaml::Value::Mapping(m) => m,
        _ => {
            // File exists but isn't a mapping; overwrite.
            root = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
            root.as_mapping_mut().unwrap()
        }
    };

    // Patch individual known fields so unknown keys in each provider
    // entry are preserved.  Fully-empty entries are removed.
    for (provider, entry) in &file.0 {
        if provider != "foundry" {
            patch_provider_entry(mapping, provider, entry);
        }
    }

    let yaml = serde_yaml::to_string(&root)?;
    write_atomic(&path, &yaml)?;
    Ok(())
}

/// Patch (or remove) the fields of a single provider inside the YAML
/// mapping, leaving unknown keys intact.
fn patch_provider_entry(mapping: &mut serde_yaml::Mapping, provider: &str, entry: &ProviderEntry) {
    let key = serde_yaml::Value::String(provider.to_string());

    // Determine which known fields are present.
    let has_fields = entry.api_key.is_some()
        || entry.base_url.is_some()
        || entry.token.is_some()
        || entry.client_id.is_some()
        || entry.refresh_token.is_some()
        || entry.github_token.is_some();

    if !has_fields {
        mapping.remove(&key);
        return;
    }

    let prov_entry = mapping
        .entry(key)
        .or_insert(serde_yaml::Value::Mapping(serde_yaml::Mapping::new()));

    let prov_map = match prov_entry {
        serde_yaml::Value::Mapping(m) => m,
        _ => {
            *prov_entry = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
            prov_entry.as_mapping_mut().unwrap()
        }
    };

    upsert_string(
        prov_map,
        "api-key",
        entry.api_key.as_ref().map(|s| s.0.as_str()),
    );
    upsert_string(
        prov_map,
        "base-url",
        entry.base_url.as_ref().map(|s| s.0.as_str()),
    );
    upsert_string(
        prov_map,
        "token",
        entry.token.as_ref().map(|s| s.0.as_str()),
    );
    upsert_string(
        prov_map,
        "client-id",
        entry.client_id.as_ref().map(|s| s.0.as_str()),
    );
    upsert_string(
        prov_map,
        "refresh-token",
        entry.refresh_token.as_ref().map(|s| s.0.as_str()),
    );
    upsert_string(
        prov_map,
        "github-token",
        entry.github_token.as_ref().map(|s| s.0.as_str()),
    );
}

/// Upsert or remove a string field in a YAML mapping.
fn upsert_string(map: &mut serde_yaml::Mapping, key: &str, value: Option<&str>) {
    let k = serde_yaml::Value::String(key.to_string());
    match value {
        Some(v) => {
            map.insert(k, serde_yaml::Value::String(v.to_string()));
        }
        None => {
            map.remove(&k);
        }
    }
}

/// Persist a provider's OAuth refresh token to `providers.yaml`.
///
/// Works directly with `serde_yaml::Value` so that only the single
/// `refresh-token` key is touched — all other keys, comments (best-effort),
/// and key ordering are preserved.
pub(crate) fn persist_refresh_token(provider: &str, refresh_token: &str) -> Result<(), String> {
    let path = providers_path();
    let mut root: serde_yaml::Value = match std::fs::read_to_string(&path) {
        Ok(content) => serde_yaml::from_str(&content)
            .map_err(|e| format!("failed to parse {}: {e}", path.display()))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            serde_yaml::Value::Mapping(serde_yaml::Mapping::new())
        }
        Err(e) => {
            return Err(format!("failed to read {}: {e}", path.display()));
        }
    };

    let mapping = root
        .as_mapping_mut()
        .ok_or_else(|| format!("{} is not a mapping", path.display()))?;

    let entry = mapping
        .entry(serde_yaml::Value::String(provider.to_string()))
        .or_insert(serde_yaml::Value::Mapping(serde_yaml::Mapping::new()));

    if let serde_yaml::Value::Mapping(entry_map) = entry {
        entry_map.insert(
            serde_yaml::Value::String("refresh-token".to_string()),
            serde_yaml::Value::String(refresh_token.to_string()),
        );
    }

    let yaml = serde_yaml::to_string(&root)
        .map_err(|e| format!("failed to serialize {}: {e}", path.display()))?;

    write_atomic_str(&path, &yaml)
        .map_err(|e| format!("failed to write {}: {e}", path.display()))?;

    Ok(())
}

/// Write `content` to `path` atomically: write to a same-directory temp file
/// with restricted permissions, sync, then rename over the target.
#[allow(unused_mut)]
fn write_atomic(path: &Path, content: &str) -> Result<(), std::io::Error> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let mut tmp = tempfile::Builder::new()
        .prefix(".providers")
        .suffix(".tmp")
        .tempfile_in(dir)?;
    #[cfg(unix)]
    {
        let mut perms = std::fs::metadata(tmp.path())?.permissions();
        perms.set_mode(0o600);
        std::fs::set_permissions(tmp.path(), perms)?;
    }
    std::io::Write::write_all(&mut tmp, content.as_bytes())?;
    tmp.as_file_mut().sync_all()?;
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}

/// Convenience wrapper for callers that already have a `String` error type.
fn write_atomic_str(path: &Path, content: &str) -> Result<(), String> {
    write_atomic(path, content).map_err(|e| format!("I/O error: {e}"))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{EnvGuard, Sandbox};

    #[test]
    fn tool_filter_preserves_an_explicit_empty_allowlist() {
        let mut block = HashMap::new();
        assert_eq!(tool_filter(&block), None);
        block.insert("allowed_tools".into(), vec![]);
        assert_eq!(tool_filter(&block), Some(vec![]));
    }

    // -----------------------------------------------------------------------
    // Providers tests
    // -----------------------------------------------------------------------

    #[test]
    fn provider_updates_preserve_the_reserved_foundry_section() {
        let _sandbox = Sandbox::with_providers(
            "copilot:\n  github-token: before\nfoundry:\n  opaque: [one, two]\n  nested:\n    value: true\n",
        );
        let original = read_foundry_section().unwrap().unwrap();
        let mut file = load_providers_file().unwrap();
        assert!(!file.0.contains_key("foundry"));
        file.0
            .get_mut("copilot")
            .unwrap()
            .set_github_token("after".into());
        file.0.insert("foundry".into(), ProviderEntry::default());
        save_providers_file(&file).unwrap();
        assert_eq!(read_foundry_section().unwrap(), Some(original.clone()));
        let mut injected = ProviderEntry::default();
        injected.set_github_token("must-not-write".into());
        file.0.insert("foundry".into(), injected);
        save_providers_file(&file).unwrap();
        assert_eq!(read_foundry_section().unwrap(), Some(original));
        assert_eq!(
            load_providers_file().unwrap().0["copilot"].github_token(),
            Some("after")
        );
    }

    #[cfg(unix)]
    #[test]
    fn foundry_writer_waits_for_refresh_lock_and_preserves_updates() {
        use std::sync::mpsc;
        use std::time::Duration;

        let _sandbox =
            Sandbox::with_providers("copilot:\n  client-id: client\n  refresh-token: before\n");
        let lock = acquire_providers_lock().unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            replace_foundry_section(serde_yaml::from_str("opaque: [one, two]").unwrap()).unwrap();
            done_tx.send(()).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(matches!(
            done_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        persist_refresh_token("copilot", "rotated").unwrap();
        drop(lock);
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        writer.join().unwrap();
        assert_eq!(
            read_oauth_credential("copilot").unwrap().1.as_deref(),
            Some("rotated")
        );
        assert_eq!(
            read_foundry_section().unwrap(),
            Some(serde_yaml::from_str("opaque: [one, two]").unwrap())
        );
    }

    #[cfg(unix)]
    #[test]
    fn provider_save_waits_for_lock_and_preserves_foundry_updates() {
        use std::sync::mpsc;
        use std::time::Duration;

        let _sandbox = Sandbox::with_providers("copilot:\n  github-token: before\n");
        let mut file = load_providers_file().unwrap();
        file.0
            .get_mut("copilot")
            .unwrap()
            .set_github_token("after".into());
        let lock = acquire_providers_lock().unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            save_providers_file(&file).unwrap();
            done_tx.send(()).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(matches!(
            done_rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        write_atomic(
            &providers_path(),
            "copilot:\n  github-token: before\nfoundry:\n  opaque: [one, two]\n",
        )
        .unwrap();
        drop(lock);
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        writer.join().unwrap();
        assert_eq!(
            read_foundry_section().unwrap(),
            Some(serde_yaml::from_str("opaque: [one, two]").unwrap())
        );
        assert_eq!(
            load_providers_file().unwrap().0["copilot"].github_token(),
            Some("after")
        );
    }

    #[test]
    fn test_providers_load_missing() {
        let _sandbox = Sandbox::new();
        let keys = Providers::load();
        assert!(keys.get("openai").is_none());
    }

    #[test]
    fn test_providers_load_valid() {
        let sandbox = Sandbox::new();
        let config_dir = sandbox.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(
            config_dir.join("providers.yaml"),
            r#"{"openai": {"api-key": "sk-test"}, "xai": {"api-key": "xai-test"}}"#,
        )
        .unwrap();
        let keys = Providers::load();
        assert_eq!(keys.get("openai"), Some("sk-test"));
        assert_eq!(keys.get("xai"), Some("xai-test"));
    }

    #[test]
    fn test_providers_object_whitespace_api_key_ignored() {
        let _sandbox = Sandbox::with_providers(r#"{"openai": {"api-key": "   "}}"#);
        let keys = Providers::load();
        assert!(keys.get("openai").is_none());
    }

    #[test]
    fn test_providers_object_integer_api_key_rejected() {
        // Non-string api-key values (e.g. integers) must be rejected —
        // YAML type coercion would otherwise turn 42 into "42".
        let _sandbox = Sandbox::with_providers(r#"{"openai": {"api-key": 42}}"#);
        let keys = Providers::load();
        assert!(
            keys.get("openai").is_none(),
            "integer api-key must be rejected"
        );
    }

    #[test]
    fn test_providers_malformed_yaml() {
        let _sandbox = Sandbox::with_providers("{bad");
        let keys = Providers::load();
        assert!(keys.get("openai").is_none());
    }

    #[test]
    fn test_providers_string_value_ignored() {
        // YAML will reject a string value where a mapping is expected.
        let _sandbox = Sandbox::with_providers(r#"{"openai": "sk-test"}"#);
        let keys = Providers::load();
        assert!(keys.get("openai").is_none());
    }

    #[test]
    fn test_api_key_env_precedence() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(
            config_dir.join("providers.yaml"),
            r#"{"openai": {"api-key": "from-file"}}"#,
        )
        .unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", dir.path());
        env.set("TEST_API_KEY", "from-env");
        let result = api_key("TEST_API_KEY", "openai");
        assert_eq!(result, Some("from-env".to_string()));
    }

    #[test]
    fn test_api_key_fallback_to_file() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(
            config_dir.join("providers.yaml"),
            r#"{"openai": {"api-key": "from-file"}}"#,
        )
        .unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", dir.path());
        let result = api_key("TEST_API_KEY_NONEXISTENT", "openai");
        assert_eq!(result, Some("from-file".to_string()));
    }

    #[test]
    fn test_base_url_env_precedence() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(
            config_dir.join("providers.yaml"),
            r#"{"openai": {"base-url": "https://file.example.com"}}"#,
        )
        .unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", dir.path());
        env.set("TEST_BASE_URL", "https://env.example.com");
        let result = base_url("TEST_BASE_URL", "openai", "https://default.example.com");
        assert_eq!(result, "https://env.example.com");
    }

    #[test]
    fn test_base_url_fallback_to_file() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(
            config_dir.join("providers.yaml"),
            r#"{"openai": {"base-url": "https://file.example.com"}}"#,
        )
        .unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", dir.path());
        let result = base_url(
            "TEST_BASE_URL_NONEXISTENT",
            "openai",
            "https://default.example.com",
        );
        assert_eq!(result, "https://file.example.com");
    }

    #[test]
    fn test_base_url_fallback_to_default() {
        let _env = EnvGuard::lock();
        let result = base_url(
            "TEST_BASE_URL_NONEXISTENT",
            "openai",
            "https://default.example.com",
        );
        assert_eq!(result, "https://default.example.com");
    }

    // --- ProviderEntry github-token round-trip ---

    #[test]
    fn test_provider_entry_github_token_roundtrip() {
        let yaml = "github-token: gho_static123\n";
        let entry: ProviderEntry = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(entry.github_token(), Some("gho_static123"));
        assert!(entry.refresh_token().is_none());
        assert!(entry.client_id().is_none());

        let serialized = serde_yaml::to_string(&entry).unwrap();
        let round: ProviderEntry = serde_yaml::from_str(&serialized).unwrap();
        assert_eq!(round.github_token(), Some("gho_static123"));
    }
}
