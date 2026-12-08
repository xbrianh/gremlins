// Drag config model — deserialized from JSON5.
//
// The bundled config (compiled in via include_str!) captures the current
// hard-coded defaults.  When --config or GREMLINS_DRAG_CLI_CONFIG is used
// the external config is merged on top of the bundled config: keys present
// in the external config replace bundled values (including nested objects
// wholesale), while omitted keys keep their bundled defaults.
//
// The --model CLI flag always wins: it replaces the model field from
// whichever source was resolved.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Bundled config compiled into the binary.
const BUNDLED_CONFIG: &str = include_str!("../config/bundled.json5");

// ---------------------------------------------------------------------------
// Root config
// ---------------------------------------------------------------------------

#[derive(Deserialize, Clone, Debug)]
#[serde(default)]
pub struct DragConfig {
    #[serde(default)]
    pub weights: WeightsConfig,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default = "default_tokenizer")]
    pub tokenizer: String,
    #[serde(default = "default_estimates")]
    pub estimates_per_survey: usize,
    #[serde(default)]
    pub skip_maintainability: bool,
    #[serde(default)]
    pub verbose: bool,
    #[serde(default)]
    pub format: OutputFormat,
    #[serde(default)]
    pub cache: Option<PathBuf>,
    #[serde(default)]
    pub comprehensibility: ComprehensibilityConfig,
    #[serde(default)]
    pub maintainability: MaintainabilityConfig,
}

fn default_tokenizer() -> String {
    String::new()
}
fn default_estimates() -> usize {
    0
}

impl Default for DragConfig {
    fn default() -> Self {
        Self {
            weights: WeightsConfig::default(),
            model: None,
            tokenizer: String::new(),
            estimates_per_survey: 0,
            skip_maintainability: false,
            verbose: false,
            format: OutputFormat::Human,
            cache: None,
            comprehensibility: ComprehensibilityConfig::default(),
            maintainability: MaintainabilityConfig::default(),
        }
    }
}

impl DragConfig {
    /// Resolve the config via the precedence chain:
    ///   bundled → --config path | GREMLINS_DRAG_CLI_CONFIG env var → --model override
    ///
    /// `--config` and the env var are mutually exclusive.
    pub fn load(
        config_path: Option<PathBuf>,
        model_override: Option<String>,
    ) -> Result<Self, String> {
        Self::load_with_env(
            config_path,
            model_override,
            std::env::var("GREMLINS_DRAG_CLI_CONFIG").ok(),
        )
    }

    fn load_with_env(
        config_path: Option<PathBuf>,
        model_override: Option<String>,
        env_val: Option<String>,
    ) -> Result<Self, String> {
        let env_val = env_val.filter(|v| !v.is_empty());
        if config_path.is_some() && env_val.is_some() {
            return Err(
                "--config and GREMLINS_DRAG_CLI_CONFIG are mutually exclusive. \
                 Use one or the other."
                    .to_string(),
            );
        }

        // Load the bundled config as a JSON Value to serve as the base.
        let mut merged: serde_json::Value = serde_json5::from_str(BUNDLED_CONFIG)
            .map_err(|e| format!("internal error: bundled config is invalid: {e}"))?;

        // If an external config is present, parse it and merge its keys on top
        // of the bundled Value.  Shallow key-level merge: when a key appears in
        // both, the external value wins (including nested objects wholesale).
        let external_source: Option<String> = match (&config_path, &env_val) {
            (Some(_), Some(_)) => unreachable!("config sources were validated above"),
            (Some(path), None) => {
                let content = std::fs::read_to_string(path)
                    .map_err(|e| format!("failed to read config file {}: {e}", path.display()))?;
                let external: serde_json::Value = serde_json5::from_str(&content)
                    .map_err(|e| format!("invalid config in {}: {e}", path.display()))?;
                merge_json_values(&mut merged, &external)
                    .map_err(|e| format!("invalid config in {}: {e}", path.display()))?;
                Some(path.display().to_string())
            }
            (None, Some(env_path)) => {
                let content = std::fs::read_to_string(env_path)
                    .map_err(|e| format!("GREMLINS_DRAG_CLI_CONFIG: {}: {e}", env_path))?;
                let external: serde_json::Value = serde_json5::from_str(&content)
                    .map_err(|e| format!("GREMLINS_DRAG_CLI_CONFIG: {}: {e}", env_path))?;
                merge_json_values(&mut merged, &external)
                    .map_err(|e| format!("GREMLINS_DRAG_CLI_CONFIG: {}: {e}", env_path))?;
                Some(env_path.to_string())
            }
            (None, None) => {
                // No external config; use bundled as-is.
                None
            }
        };

        // Deserialize the merged Value into DragConfig.
        let mut config: DragConfig = serde_json::from_value(merged).map_err(|e| {
            if let Some(ref src) = external_source {
                format!("invalid config in {src}: {e}")
            } else {
                format!("internal error: failed to deserialize bundled config: {e}")
            }
        })?;

        // --model always wins (single-field surgical override).
        if let Some(model) = model_override {
            config.model = Some(model);
        }

        // Reject duplicate dimension keys — scoring stores results in maps
        // keyed by these strings, so duplicates would silently mask failures.
        {
            let mut seen = std::collections::HashSet::new();
            for dim in &config.comprehensibility.dimensions {
                if !seen.insert(&dim.key) {
                    return Err(format!(
                        "comprehensibility config: duplicate dimension key {:?}",
                        dim.key
                    ));
                }
            }
        }
        {
            let mut seen = std::collections::HashSet::new();
            for dim in &config.maintainability.dimensions {
                if !seen.insert(&dim.key) {
                    return Err(format!(
                        "maintainability config: duplicate dimension key {:?}",
                        dim.key
                    ));
                }
            }
        }

        Ok(config)
    }

    /// Compute a hash of the comprehensibility survey definition for cache-key
    /// poisoning.  Any change to dimensions, descriptions, or anchors produces
    /// a different hash, preventing cross-config cache hits.
    pub fn comprehensibility_hash(&self) -> String {
        // Serialize with sorted keys for deterministic output across
        // processes (structural_anchors is a BTreeMap, but other maps
        // may be added in the future).
        let json = serde_json::to_string(&self.comprehensibility)
            .expect("comprehensibility config must serialize");
        blake3::hash(json.as_bytes()).to_hex()[..16].to_string()
    }

    /// Compute a hash of the maintainability survey definition for cache-key
    /// poisoning.
    pub fn maintainability_hash(&self) -> String {
        let json = serde_json::to_string(&self.maintainability)
            .expect("maintainability config must serialize");
        blake3::hash(json.as_bytes()).to_hex()[..16].to_string()
    }
}

/// Shallow key-level merge of JSON objects.
///
/// When `external` contains a key present in `base`, the external value
/// replaces the base value wholesale (including nested objects).  Keys
/// only in `external` are inserted into `base`.
///
/// Returns an error if `external` is not a JSON object (e.g. an array,
/// string, or number).
fn merge_json_values(
    base: &mut serde_json::Value,
    external: &serde_json::Value,
) -> Result<(), String> {
    match (base, external) {
        (serde_json::Value::Object(base_map), serde_json::Value::Object(ext_map)) => {
            for (k, v) in ext_map {
                base_map.insert(k.clone(), v.clone());
            }
            Ok(())
        }
        (_, serde_json::Value::Object(_)) => {
            // base is not an object — this is a programming error (bundled
            // config is always an object).
            Err("internal error: bundled config is not a JSON object".to_string())
        }
        _ => Err("config must be a JSON object, not an array, string, or scalar".to_string()),
    }
}

// ---------------------------------------------------------------------------
// Weights
// ---------------------------------------------------------------------------

#[derive(Deserialize, Clone, Debug)]
#[serde(default)]
pub struct WeightsConfig {
    #[serde(default = "default_w2")]
    pub w2: f64,
    #[serde(default = "default_m")]
    pub m: f64,
    #[serde(default = "default_p")]
    pub p: f64,
}

fn default_w2() -> f64 {
    0.5
}
fn default_m() -> f64 {
    2.5
}
fn default_p() -> f64 {
    2.5
}

impl Default for WeightsConfig {
    fn default() -> Self {
        Self {
            w2: 0.5,
            m: 2.5,
            p: 2.5,
        }
    }
}

// ---------------------------------------------------------------------------
// Output format
// ---------------------------------------------------------------------------

#[derive(Deserialize, Clone, Debug, Default)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    #[default]
    Human,
    Json,
}

// ---------------------------------------------------------------------------
// Comprehensibility config
// ---------------------------------------------------------------------------

#[derive(Deserialize, Serialize, Clone, Debug, Default)]
#[serde(default)]
pub struct ComprehensibilityConfig {
    /// Preamble text inserted before the dimension list.
    #[serde(default)]
    pub preamble: String,
    /// Generic 0–4 scale anchors applied to all dimensions.
    #[serde(default)]
    pub generic_anchors: String,
    /// Ordered list of dimensions to score.
    #[serde(default)]
    pub dimensions: Vec<ComprehensibilityDimensionDef>,
    /// Per-dimension structural anchors, keyed by dimension key.
    /// BTreeMap provides deterministic serialization for cache-key hashing.
    #[serde(default)]
    pub structural_anchors: BTreeMap<String, String>,
}

#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct ComprehensibilityDimensionDef {
    /// Machine-readable key (also used as the JSON field name in LLM output).
    pub key: String,
    /// Human-readable label.
    #[serde(default)]
    pub label: String,
    /// One-line description of what this dimension measures.
    #[serde(default)]
    pub description: String,
}

// ---------------------------------------------------------------------------
// Maintainability config
// ---------------------------------------------------------------------------

#[derive(Deserialize, Serialize, Clone, Debug, Default)]
#[serde(default)]
pub struct MaintainabilityConfig {
    /// Preamble text inserted before the dimension-specific prompt.
    #[serde(default)]
    pub preamble: String,
    /// Ordered list of dimensions to score.
    #[serde(default)]
    pub dimensions: Vec<MaintainabilityDimensionDef>,
}

#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct MaintainabilityDimensionDef {
    /// Machine-readable key (used as the dimension identifier).
    pub key: String,
    /// Human-readable label for logging.
    #[serde(default)]
    pub label: String,
    /// One-paragraph description of what the dimension measures.
    #[serde(default)]
    pub description: String,
    /// Concrete 0–4 anchors tailored to this dimension.
    #[serde(default)]
    pub anchors: String,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comprehensibility_hash_changes_with_dimensions() {
        let mut cfg1 = DragConfig::default();
        cfg1.comprehensibility
            .dimensions
            .push(ComprehensibilityDimensionDef {
                key: "foo".into(),
                label: "Foo".into(),
                description: "desc".into(),
            });
        let h1 = cfg1.comprehensibility_hash();

        let mut cfg2 = DragConfig::default();
        cfg2.comprehensibility
            .dimensions
            .push(ComprehensibilityDimensionDef {
                key: "bar".into(),
                label: "Bar".into(),
                description: "desc".into(),
            });
        let h2 = cfg2.comprehensibility_hash();

        assert_ne!(h1, h2);
    }

    #[test]
    fn comprehensibility_hash_stable() {
        let mut cfg = DragConfig::default();
        cfg.comprehensibility
            .dimensions
            .push(ComprehensibilityDimensionDef {
                key: "test".into(),
                label: "Test".into(),
                description: "desc".into(),
            });
        let h1 = cfg.comprehensibility_hash();
        let h2 = cfg.comprehensibility_hash();
        assert_eq!(h1, h2);
    }

    #[test]
    fn maintainability_hash_stable() {
        let mut cfg = DragConfig::default();
        cfg.maintainability
            .dimensions
            .push(MaintainabilityDimensionDef {
                key: "test".into(),
                label: "Test".into(),
                description: "desc".into(),
                anchors: "0: bad\n4: good".into(),
            });
        let h1 = cfg.maintainability_hash();
        let h2 = cfg.maintainability_hash();
        assert_eq!(h1, h2);
    }

    #[test]
    fn load_with_config_file_merges_over_bundled() {
        // End-to-end test: write a minimal config to a temp file, call
        // load with --config and no environment override, and verify the merge worked.
        let dir = tempfile::tempdir().expect("tempdir");
        let config_path = dir.path().join("drag-config.json5");
        let external = r#"{"tokenizer": "cl100k_base"}"#;
        std::fs::write(&config_path, external).expect("write temp config");

        let config =
            DragConfig::load_with_env(Some(config_path), None, None).expect("load must succeed");

        // External override wins.
        assert_eq!(config.tokenizer, "cl100k_base");
        // Bundled survey dimensions are preserved.
        assert_eq!(config.comprehensibility.dimensions.len(), 8);
        assert_eq!(config.maintainability.dimensions.len(), 10);
        assert_eq!(config.weights.w2, 0.5);
        assert_eq!(config.estimates_per_survey, 5);
        // Bundled model is null; no override given.
        assert!(config.model.is_none());
    }

    #[test]
    fn load_with_config_file_and_model_override() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config_path = dir.path().join("drag-config.json5");
        let external = r#"{"tokenizer": "cl100k_base"}"#;
        std::fs::write(&config_path, external).expect("write temp config");

        let config =
            DragConfig::load_with_env(Some(config_path), Some("openai/gpt-4o".into()), None)
                .expect("load must succeed");

        assert_eq!(config.tokenizer, "cl100k_base");
        // --model wins over everything.
        assert_eq!(config.model.as_deref(), Some("openai/gpt-4o"));
        assert_eq!(config.comprehensibility.dimensions.len(), 8);
    }

    #[test]
    fn load_rejects_config_file_and_environment_override() {
        let err = DragConfig::load_with_env(
            Some(PathBuf::from("config.json5")),
            None,
            Some("env-config.json5".into()),
        )
        .unwrap_err();

        assert!(err.contains("mutually exclusive"));
    }

    #[test]
    fn load_with_environment_override() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config_path = dir.path().join("drag-config.json5");
        std::fs::write(&config_path, r#"{"model": "env-model"}"#).expect("write temp config");

        let config = DragConfig::load_with_env(
            None,
            None,
            Some(config_path.to_str().expect("UTF-8 path").into()),
        )
        .expect("load must succeed");

        assert_eq!(config.model.as_deref(), Some("env-model"));
        assert_eq!(config.comprehensibility.dimensions.len(), 8);
    }

    #[test]
    fn load_ignores_empty_environment_override() {
        let config =
            DragConfig::load_with_env(None, None, Some(String::new())).expect("load must succeed");

        assert!(config.model.is_none());
        assert_eq!(config.comprehensibility.dimensions.len(), 8);
    }

    #[test]
    fn merge_json_values_rejects_non_object_external() {
        let mut base: serde_json::Value =
            serde_json5::from_str(BUNDLED_CONFIG).expect("bundled must parse");
        let external: serde_json::Value =
            serde_json5::from_str(r#"[1, 2, 3]"#).expect("array parse");
        let err = merge_json_values(&mut base, &external).unwrap_err();
        assert!(err.contains("JSON object"));
    }
}
