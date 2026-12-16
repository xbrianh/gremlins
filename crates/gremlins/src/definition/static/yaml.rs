//! JSON5 ingestion for StaticDefinition.
//!
//! All JSON5-reading logic lives here: the public [`StaticDefinition::from_json5_file`]
//! constructor, the private `from_expanded_value` dispatcher, per-stage JSON→builder
//! conversion helpers, and the small helper functions that extract fields from a JSON
//! object.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use indexmap::IndexMap;
use serde_json::{Map, Value};

use crate::builders::agent::AgentBuilder;
use crate::builders::artifacts::{InterpolationValue, OutputTarget};
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::builders::definition::{fill_builder_names, DefinitionBuilder, LandBuilder};
use crate::builders::exec::ExecBuilder;
use crate::clients::client::validate_task_model_spec;
use crate::config;
use crate::core::discovery::markdown_definition_name;
use crate::definition::r#static::expand;
use crate::model_uri::ModelURI;
use crate::schemas::bootstrap::Bootstrap;
use crate::schemas::error::SchemaError;
use crate::stage_spec::node::StageSpec;
use crate::stage_spec::parallel::ErrorPolicy;
use crate::task_kind::TaskKind;

use super::error::StageError;
use super::{ResolvedModelSelection, StaticDefinition};

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// The message emitted when no layer supplied a default model.
const MISSING_DEFAULT_MODEL: &str = "gremlin definition is missing 'default_model' — set a \
     'default_model' in the JSON5 definition, pass --model on the command line, or set \
     'default-model' in settings.yaml";

/// Legacy model-selection keys carried over from the `client` grammar.
///
/// These were renamed in #1928/#1931 with **no** backward-compatibility
/// aliases. A JSON5 file that still uses them is rejected rather than silently
/// ignoring the model selection and falling back to a default (or losing a
/// stage override).
const LEGACY_DEFAULT_MODEL_KEYS: [(&str, &str); 2] = [
    ("default_client", "default_model"),
    ("default_task_clients", "default_task_models"),
];
const LEGACY_STAGE_MODEL_KEYS: [(&str, &str); 2] =
    [("client", "model"), ("task-clients", "task-models")];

// ---------------------------------------------------------------------------
// Public constructors
// ---------------------------------------------------------------------------

impl StaticDefinition {
    /// Load a JSON5 definition or a flat `<name>.gremlin.md` definition.
    /// Both formats use the same builders and settings-based model resolution.
    pub fn from_source_file(
        path: &Path,
        model_override: Option<&str>,
        config_default_model: Option<&str>,
    ) -> Result<Self, SchemaError> {
        if markdown_definition_name(path).is_none() {
            return Self::from_json5_file(path, model_override, config_default_model);
        }
        let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        if !path.is_file() {
            return Err(SchemaError::DefinitionFileNotFound {
                path: path.display().to_string(),
            });
        }
        let project_root = project_root_for(&path);
        let overlay = config::overlay_dir_without_env(&project_root);
        let (expanded, sources) = super::markdown::parse_with_sources(&path, &overlay)?;
        let settings = config::global_config()
            .map_err(|e| SchemaError::Generic(format!("failed to load settings.yaml: {e}")))?;
        let mut definition = from_expanded_value(
            expanded.clone(),
            &path,
            model_override,
            config_default_model,
            Some(&settings),
        )
        .map_err(|error| contextual_error(error, &sources, &path))?;
        definition.warnings = super::markdown::diagnostics::check(&expanded, &sources)?;
        Ok(definition)
    }

    /// Load a definition from a JSON5 file, expanding includes, stage-definitions,
    /// and prompts. `model_override` is the CLI `--model` value; consulted only
    /// when the JSON5 declares none.
    pub fn from_json5_file(
        path: &Path,
        model_override: Option<&str>,
        config_default_model: Option<&str>,
    ) -> Result<Self, SchemaError> {
        let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        if !path.exists() {
            return Err(SchemaError::DefinitionFileNotFound {
                path: path.display().to_string(),
            });
        }

        let project_root = project_root_for(&path);
        let overlay_dir = config::overlay_dir_without_env(&project_root);
        let expanded = expand::parse_definition_file(&path, &project_root, &overlay_dir)?;

        let settings = config::global_config()
            .map_err(|e| SchemaError::Generic(format!("failed to load settings.yaml: {e}")))?;
        from_expanded_value(
            expanded,
            &path,
            model_override,
            config_default_model,
            Some(&settings),
        )
        .map_err(|error| error.error)
    }

    /// Parse already-expanded JSON bytes directly — no file I/O, no
    /// project-root walk.
    ///
    /// Strips the `__gremlins_expanded__` sentinel if present, but tolerates
    /// its absence.
    pub fn from_expanded_bytes(
        data: &[u8],
        model_override: Option<&str>,
        config_default_model: Option<&str>,
    ) -> Result<Self, SchemaError> {
        let mut expanded = parse_expanded_json(data)?;
        if let Some(object) = expanded.as_object_mut() {
            object.remove("__gremlins_expanded__");
        }
        from_expanded_value(
            expanded,
            Path::new("definition.json5"),
            model_override,
            config_default_model,
            None,
        )
        .map_err(|error| error.error)
    }
}

// ---------------------------------------------------------------------------
// Private: parse_expanded_json
// ---------------------------------------------------------------------------

/// Parse already-expanded JSON bytes without changing the persisted object.
///
/// The hermetic snapshot is written as plain JSON, but its readers honor the
/// JSON5-on-read contract: comments, unquoted keys, single-quoted strings, and
/// trailing commas are all accepted here. The same non-representable numeric
/// literal validation used by the file reader is applied.
pub(crate) fn parse_expanded_json(data: &[u8]) -> Result<Value, SchemaError> {
    let label = Path::new("definition.json");
    let text = std::str::from_utf8(data).map_err(|e| {
        SchemaError::Generic(format!(
            "failed to parse definition JSON: invalid UTF-8: {e}"
        ))
    })?;
    expand::reject_json5_numeric_literals(text, label)?;
    let expanded: Value = json5::from_str(text).map_err(|e| SchemaError::YamlParse {
        label: label.display().to_string(),
        msg: e.to_string(),
    })?;
    Ok(expanded)
}

// ---------------------------------------------------------------------------
// Private: from_expanded_value
// ---------------------------------------------------------------------------

/// Shared extraction: turn an already-expanded JSON [`Value`] into a
/// [`StaticDefinition`] via the builder path.
fn from_expanded_value(
    expanded: Value,
    path: &Path,
    default_model_override: Option<&str>,
    config_default_model: Option<&str>,
    settings: Option<&config::Config>,
) -> Result<StaticDefinition, StageError> {
    let root = expanded
        .as_object()
        .ok_or_else(|| SchemaError::YamlNotMapping {
            label: path.display().to_string(),
            got: format!("{expanded:?}"),
        })?;

    reject_legacy_default_model_keys(root)?;

    let name = root
        .get("name")
        .and_then(Value::as_str)
        .map(String::from)
        .or_else(|| {
            path.file_stem()
                .and_then(|stem| stem.to_str())
                .map(String::from)
        })
        .unwrap_or_default();

    let raw_json_default_model = default_model_from_json(root)?;
    base_ref_from_json(root)?;

    let raw_stages = stages_from_json(root)?;

    // Capture profile names from raw default-model sources before
    // resolution. These determine which profile's `task-models`
    // stages inherit when they don't supply their own model.
    let json_default_profile: Option<String> = raw_json_default_model
        .as_ref()
        .and_then(|raw| config::profile_name(raw).map(|s| s.to_string()));
    let override_default_profile: Option<String> =
        default_model_override.and_then(|raw| config::profile_name(raw).map(|s| s.to_string()));
    let config_default_profile: Option<String> =
        config_default_model.and_then(|raw| config::profile_name(raw).map(|s| s.to_string()));

    // Bake every stage and default model with the current settings profile
    // (source-definition path only). Expanded definitions from
    // `from_expanded_bytes` passes `None` here:
    // their values are already concrete `provider/model[?k=v]` strings, so
    // no profile resolution is needed and a missing/malformed settings.yaml
    // must not block resuming from a baked definition.
    let json_default_model = match settings {
        Some(settings) => raw_json_default_model
            .map(|c| resolve_model(&c, settings).map_err(SchemaError::Generic))
            .transpose()?,
        None => raw_json_default_model,
    };
    let config_default_model = match settings {
        Some(settings) => config_default_model
            .map(|c| resolve_model(c, settings).map_err(SchemaError::Generic))
            .transpose()?,
        None => config_default_model.map(String::from),
    };
    let default_model_override = match settings {
        Some(settings) => default_model_override
            .map(|c| resolve_model(c, settings).map_err(SchemaError::Generic))
            .transpose()?,
        None => default_model_override.map(String::from),
    };

    // Determine which profile (if any) contributes the effective default
    // model.  This mirrors resolve_default_model's precedence:
    // JSON > CLI override > settings.yaml.
    let effective_profile: Option<&str> = if json_default_model.is_some() {
        json_default_profile.as_deref()
    } else if default_model_override
        .as_ref()
        .is_some_and(|s| !s.is_empty())
    {
        override_default_profile.as_deref()
    } else {
        config_default_profile.as_deref()
    };

    // Parse stages through the per-type JSON→builder dispatch.
    let mut stages: Vec<StageSpec> = Vec::new();
    for raw in &raw_stages {
        let mapping = raw
            .as_object()
            .ok_or_else(|| SchemaError::Generic("each stage must be a mapping".to_string()))?;
        stages.push(stage_from_json(mapping, settings, effective_profile)?);
    }

    // Bootstrap.
    let bootstrap = match root.get("bootstrap") {
        None | Some(Value::Null) => Bootstrap::default(),
        Some(value) => Bootstrap::from_json(Some(value))?,
    };

    // Land.
    let (land, clean_cmds) = if let Some(land_val) = root.get("land").filter(|v| !v.is_null()) {
        let land_mapping = land_val
            .as_object()
            .ok_or_else(|| SchemaError::Generic("'land' must be a mapping".to_string()))?;
        let (land_stage, clean) = land_from_json_builder(land_mapping, settings)
            .map_err(|error| StageError::from(error).in_stage("land"))?;
        (Some(land_stage), clean)
    } else {
        (None, Vec::new())
    };

    let default_model = resolve_default_model(
        json_default_model,
        default_model_override.as_deref(),
        config_default_model.as_deref(),
    )?;

    // Read or resolve default_task_models.
    // If the JSON already contains a `default_task_models` key (from a
    // previously expanded definition), use it directly — values are
    // already resolved.  Otherwise resolve the global
    // `default-task-models` through profiles so the expanded output
    // includes only concrete `provider/model[?k=v]` strings.
    let default_task_models = json_default_task_models(root, settings)?;

    let builder = DefinitionBuilder {
        name,
        default_model,
        prompt_dir: path.parent().map(Path::to_path_buf),
        bootstrap,
        stages,
        land,
        clean_cmds,
        default_task_models,
        inherited_artifact_inputs: json_string_list(root, "inherited_artifact_inputs")?,
    };

    let selection: Option<ResolvedModelSelection> = root
        .get("resolved_model_selection")
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()
        .map_err(|e| SchemaError::Generic(format!("invalid resolved_model_selection: {e}")))?
        .flatten();
    let mut definition = builder.build_with_context()?;
    if let Some(selection) = selection {
        definition
            .apply_resolved_model_selection(selection)
            .map_err(|e| SchemaError::Generic(e.to_string()))?;
    }
    Ok(definition)
}

// ---------------------------------------------------------------------------
// Per-stage JSON → builder conversion
// ---------------------------------------------------------------------------

/// Dispatch a single stage mapping to the appropriate per-type builder.
fn stage_from_json(
    mapping: &Map<String, Value>,
    settings: Option<&config::Config>,
    effective_profile: Option<&str>,
) -> Result<StageSpec, StageError> {
    let name = mapping
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    let stage_type = mapping.get("type").and_then(Value::as_str).unwrap_or("");
    if stage_type.is_empty() {
        return Err(StageError::from(SchemaError::Generic(format!(
            "stage {name:?}: must have a 'type' field"
        )))
        .in_stage(&name));
    }
    reject_legacy_stage_model_keys(mapping, &name)
        .map_err(|error| StageError::from(error).in_stage(&name))?;

    let result =
        match stage_type {
            "agent" => agent_from_json(mapping, &name, settings, effective_profile)
                .map_err(StageError::from),
            "exec" => exec_from_json(mapping, &name, settings, effective_profile)
                .map_err(StageError::from),
            "sequence" => sequence_from_json(mapping, &name, settings, effective_profile),
            "parallel" => parallel_from_json(mapping, &name, settings, effective_profile),
            other => {
                Err(SchemaError::Generic(format!("stage {name:?}: unknown type {other:?}")).into())
            }
        };
    result.map_err(|error| error.in_stage(&name))
}

/// Read a JSON string key, returning `None` when absent or null.
fn json_str(mapping: &Map<String, Value>, key: &str) -> Option<String> {
    mapping
        .get(key)
        .filter(|v| !v.is_null())
        .and_then(Value::as_str)
        .map(String::from)
}

/// Reject legacy top-level model-selection keys on a definition mapping.
fn reject_legacy_default_model_keys(root: &Map<String, Value>) -> Result<(), SchemaError> {
    for (legacy, replacement) in LEGACY_DEFAULT_MODEL_KEYS {
        if root.contains_key(legacy) {
            return Err(SchemaError::Generic(format!(
                "top-level '{legacy}' is no longer supported; use '{replacement}' instead"
            )));
        }
    }
    Ok(())
}

/// Reject legacy stage-level model-selection keys on a stage mapping.
fn reject_legacy_stage_model_keys(
    mapping: &Map<String, Value>,
    label: &str,
) -> Result<(), SchemaError> {
    for (legacy, replacement) in LEGACY_STAGE_MODEL_KEYS {
        if mapping.contains_key(legacy) {
            return Err(SchemaError::Generic(format!(
                "{label}: '{legacy}' is no longer supported; use '{replacement}' instead"
            )));
        }
    }
    Ok(())
}

/// Read the nested `interpolation:` structure: `{inputs: {…}, outputs: {…}}`.
/// Returns (inputs_map, outputs_map). If `interpolation` is absent, returns
/// empty maps.
///
/// Rejects legacy flat `interpolation:` (keys other than `inputs`/`outputs`),
/// non-mapping values, and the deprecated top-level `bind:` key.
#[allow(clippy::type_complexity)]
fn json_interpolation_nested(
    mapping: &Map<String, Value>,
) -> Result<(HashMap<String, String>, HashMap<String, String>), SchemaError> {
    // Reject legacy top-level `bind:` key
    if mapping.contains_key("bind") {
        return Err(SchemaError::Generic(
            "top-level 'bind:' is no longer supported; use 'interpolation: {outputs: {\u{2026}}}' instead"
                .to_string(),
        ));
    }
    if let Some(interp_val) = mapping.get("interpolation").filter(|v| !v.is_null()) {
        let interp_map = interp_val
            .as_object()
            .ok_or_else(|| SchemaError::Generic("'interpolation' must be a mapping".to_string()))?;
        // Reject unknown or non-string sub-keys — only "inputs" and "outputs" are valid
        for key in interp_map.keys() {
            match key.as_str() {
                "inputs" | "outputs" => {}
                other => {
                    return Err(SchemaError::Generic(format!(
                        "unknown key {other:?} in 'interpolation'; expected 'inputs' or 'outputs'"
                    )));
                }
            }
        }
        let inputs = json_string_map(interp_map, "inputs")?;
        let outputs = json_string_map(interp_map, "outputs")?;
        return Ok((inputs, outputs));
    }
    Ok((HashMap::new(), HashMap::new()))
}

/// Read a JSON string→string mapping, returning an empty map when absent.
fn json_string_map(
    mapping: &Map<String, Value>,
    key: &str,
) -> Result<HashMap<String, String>, SchemaError> {
    let Some(raw) = mapping.get(key).filter(|v| !v.is_null()) else {
        return Ok(HashMap::new());
    };
    let map = raw
        .as_object()
        .ok_or_else(|| SchemaError::Generic(format!("'{key}' must be a mapping")))?;
    let mut result = HashMap::new();
    for (k, v) in map {
        let ks = k.as_str();
        let vs = v
            .as_str()
            .ok_or_else(|| SchemaError::Generic(format!("'{key}' values must be strings")))?;
        result.insert(ks.to_string(), vs.to_string());
    }
    Ok(result)
}

/// Read a JSON string→string mapping, preserving declaration order.
fn json_string_map_ordered(
    mapping: &Map<String, Value>,
    key: &str,
) -> Result<Option<IndexMap<String, String>>, SchemaError> {
    let Some(raw) = mapping.get(key).filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let map = raw
        .as_object()
        .ok_or_else(|| SchemaError::Generic("'task-models' must be a mapping".to_string()))?;
    let mut result = IndexMap::new();
    for (k, v) in map {
        let ks = k.as_str();
        let vs = v.as_str().ok_or_else(|| {
            SchemaError::Generic("'task-models' values must be strings".to_string())
        })?;
        if TaskKind::parse(ks) == Some(TaskKind::Fork) {
            return Err(SchemaError::Generic(
                "Fork cannot be configured — it always inherits the parent model".to_string(),
            ));
        }
        if TaskKind::parse(ks).is_none() {
            return Err(SchemaError::Generic(format!(
                "unknown task-models key {ks:?}: expected one of {}",
                TaskKind::CONFIGURABLE
                    .iter()
                    .map(|k| k.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        result.insert(ks.to_string(), vs.to_string());
    }
    Ok(Some(result))
}

/// Read a JSON sequence of strings.
fn json_string_list(mapping: &Map<String, Value>, key: &str) -> Result<Vec<String>, SchemaError> {
    let Some(raw) = mapping.get(key).filter(|v| !v.is_null()) else {
        return Ok(Vec::new());
    };
    let seq = raw
        .as_array()
        .ok_or_else(|| SchemaError::Generic(format!("'{key}' must be a sequence")))?;
    let mut result = Vec::new();
    for (i, v) in seq.iter().enumerate() {
        let s = v
            .as_str()
            .ok_or_else(|| SchemaError::Generic(format!("'{key}'[{i}] must be a string")))?;
        result.push(s.to_string());
    }
    Ok(result)
}

/// Read `options` as a `HashMap<String, serde_json::Value>`.
fn json_options(
    mapping: &Map<String, Value>,
) -> Result<HashMap<String, serde_json::Value>, SchemaError> {
    let Some(raw) = mapping.get("options").filter(|v| !v.is_null()) else {
        return Ok(HashMap::new());
    };
    let opts = raw
        .as_object()
        .ok_or_else(|| SchemaError::Generic("'options' must be a mapping".to_string()))?;
    let mut result = HashMap::new();
    for (k, v) in opts {
        let ks = k.as_str();
        let jv = serde_json::to_value(v).map_err(|e| {
            SchemaError::Generic(format!("'options' value for '{ks}' is not valid: {e}"))
        })?;
        result.insert(ks.to_string(), jv);
    }
    Ok(result)
}

/// Read `skip_if_exists` — empty string when absent.
fn json_skip_if_exists(mapping: &Map<String, Value>) -> String {
    json_str(mapping, "skip_if_exists").unwrap_or_default()
}

/// Read `model` — None when absent. Values are resolved through profiles
/// when settings are supplied; otherwise they are assumed to already be
/// concrete `provider/model[?k=v]` strings.
fn json_model(
    mapping: &Map<String, Value>,
    settings: Option<&config::Config>,
) -> Result<Option<ModelURI>, SchemaError> {
    let Some(raw) = json_str(mapping, "model") else {
        return Ok(None);
    };
    let resolved = match settings {
        Some(settings) => resolve_model(&raw, settings).map_err(SchemaError::Generic)?,
        None => raw,
    };
    Ok(Some(
        ModelURI::parse(&resolved).map_err(SchemaError::Generic)?,
    ))
}

/// Validate a single resolved task-model spec with a consistent error shape.
fn validate_task_model_entry(key: &str, value: &str) -> Result<(), SchemaError> {
    validate_task_model_spec(value)
        .map(|_| ())
        .map_err(|message| {
            SchemaError::Generic(format!(
                "invalid task-models entry {key:?} ({value:?}): {message}"
            ))
        })
}

/// Read `task-models` — an ordered string→string map, resolved through
/// profiles when settings are supplied. Returns `None` when the stage has no
/// `task-models` key and no profile contributes task-models.
/// Global `default-task-models` are NOT merged here; that happens at
/// runtime so composite-stage inheritance works correctly.
///
/// When the stage's `model` references a profile (e.g. `profile/foo`),
/// that profile's `task_models` are used as a base layer; the stage's own
/// `task-models` entries win on key conflict.  When the stage has no
/// `model` of its own but `effective_profile` names a profile (because
/// the definition default-model, CLI --model, or settings.yaml
/// default-model selected a profile), that profile's `task_models` also
/// serve as the base layer.
fn json_task_models(
    mapping: &Map<String, Value>,
    settings: Option<&config::Config>,
    effective_profile: Option<&str>,
) -> Result<Option<IndexMap<String, String>>, SchemaError> {
    let stage = json_string_map_ordered(mapping, "task-models")?;

    // Resolve which profile (if any) contributes task-models as a base.
    // Priority: the stage's own `model: profile/<name>` wins; otherwise the
    // effective default-profile from the definition.
    let profile_name: Option<String> = json_str(mapping, "model")
        .and_then(|raw| config::profile_name(&raw).map(|name| name.to_string()))
        .or_else(|| effective_profile.map(|s| s.to_string()));

    let profile_task_models: Option<IndexMap<String, String>> = settings.and_then(|settings| {
        profile_name
            .as_ref()
            .and_then(|name| settings.model_profiles().get(name))
            .and_then(|profile| profile.task_models.clone())
    });

    if stage.is_none() && profile_task_models.is_none() {
        return Ok(None);
    }

    // Merge: profile base + stage overrides (stage wins on conflict).
    // Validate each layer as it is resolved — a stage override must not be
    // able to hide an invalid profile entry.
    let mut resolved = IndexMap::new();
    if let Some(settings) = settings {
        if let Some(ref profile_tc) = profile_task_models {
            for (key, value) in profile_tc {
                let resolved_value = config::resolve_model_reference(value, settings)
                    .map_err(SchemaError::Generic)?;
                validate_task_model_entry(key, &resolved_value)?;
                resolved.insert(key.clone(), resolved_value);
            }
        }
        if let Some(ref stage_tc) = stage {
            for (key, value) in stage_tc {
                let resolved_value = config::resolve_model_reference(value, settings)
                    .map_err(SchemaError::Generic)?;
                validate_task_model_entry(key, &resolved_value)?;
                resolved.insert(key.clone(), resolved_value);
            }
        }
    } else if let Some(ref stage_tc) = stage {
        for (key, value) in stage_tc {
            validate_task_model_entry(key, value)?;
            resolved.insert(key.clone(), value.clone());
        }
    }
    Ok(Some(resolved))
}

fn resolve_model(raw: &str, settings: &config::Config) -> Result<String, String> {
    config::resolve_model_reference(raw, settings)
}

/// Build an [`AgentBuilder`] from a JSON stage mapping.
fn agent_from_json(
    mapping: &Map<String, Value>,
    name: &str,
    settings: Option<&config::Config>,
    effective_profile: Option<&str>,
) -> Result<StageSpec, SchemaError> {
    let prompts = json_string_list(mapping, "prompt")?;
    let (interpolation_map, bind_map) = json_interpolation_nested(mapping)?;
    let options = json_options(mapping)?;
    if let Some(check) = options.get("done_check") {
        if !check.as_str().is_some_and(|s| !s.trim().is_empty()) {
            return Err(SchemaError::Stage {
                name: name.to_string(),
                msg: "option \"done_check\" must be a nonblank string".into(),
            });
        }
    }
    let model = json_model(mapping, settings)?;
    let task_models = json_task_models(mapping, settings, effective_profile)?;

    let mut builder = AgentBuilder::new(name);
    for p in prompts {
        builder = builder.prompt(p);
    }
    for (k, v) in interpolation_map {
        builder = builder.interpolate(k, InterpolationValue(v));
    }
    for (k, v) in bind_map {
        builder = builder.output(k, OutputTarget(v));
    }
    for (k, v) in options {
        builder = builder.option(k, v);
    }
    builder = builder.option(
        crate::stage_spec::constants::DSL_STAGE_KEY,
        serde_json::Value::Bool(true),
    );
    if let Some(c) = model {
        builder = builder.model(c);
    }
    if let Some(tc) = task_models {
        builder = builder.task_models(tc);
    }

    builder.build()
}

/// Build an [`ExecBuilder`] from a JSON stage mapping.
fn exec_from_json(
    mapping: &Map<String, Value>,
    name: &str,
    settings: Option<&config::Config>,
    effective_profile: Option<&str>,
) -> Result<StageSpec, SchemaError> {
    let (interpolation_map, bind_map) = json_interpolation_nested(mapping)?;
    let options = json_options(mapping)?;
    let model = json_model(mapping, settings)?;
    let task_models = json_task_models(mapping, settings, effective_profile)?;

    let mut builder = ExecBuilder::new(name);
    for (k, v) in interpolation_map {
        builder = builder.interpolate(k, InterpolationValue(v));
    }
    for (k, v) in bind_map {
        builder = builder.output(k, OutputTarget(v));
    }
    for (k, v) in options {
        builder = builder.option(k, v);
    }
    if let Some(c) = model {
        builder = builder.model(c);
    }
    if let Some(tc) = task_models {
        builder = builder.task_models(tc);
    }

    builder.build()
}

/// Build a [`SequenceBuilder`] from a JSON stage mapping.
fn sequence_from_json(
    mapping: &Map<String, Value>,
    name: &str,
    settings: Option<&config::Config>,
    effective_profile: Option<&str>,
) -> Result<StageSpec, StageError> {
    let max_iterations = match mapping.get("max-iterations").filter(|v| !v.is_null()) {
        None => 1u32,
        Some(v) => {
            if let Some(n) = v.as_u64().and_then(|n| u32::try_from(n).ok()) {
                n
            } else {
                return Err(SchemaError::Generic(format!(
                    "'max-iterations' must be a positive integer, got {v:?}"
                ))
                .into());
            }
        }
    };
    let skip_if_exists = json_skip_if_exists(mapping);
    let model = json_model(mapping, settings)?;
    let task_models = json_task_models(mapping, settings, effective_profile)?;

    // Interval from top-level key.  Only accepts numbers (JSON integers
    // coerce to f64 via as_f64).  Reject non-numeric values with a
    // SchemaError.
    let interval = match mapping.get("interval") {
        None | Some(Value::Null) => None,
        Some(v) => match v.as_f64() {
            Some(f) => Some(f),
            None => {
                return Err(SchemaError::Generic(format!(
                    "'interval' must be a number, got {v:?}"
                ))
                .into());
            }
        },
    };

    let body = json_children(mapping, "body", settings, effective_profile)?;

    let mut builder = SequenceBuilder::new(name)
        .max_iterations(max_iterations)
        .stages(body);
    if let Some(secs) = interval {
        builder = builder.interval(secs);
    }
    if !skip_if_exists.is_empty() {
        builder = builder.skip_if_exists(skip_if_exists);
    }
    if let Some(c) = model {
        builder = builder.model(c);
    }
    if let Some(tc) = task_models {
        builder = builder.task_models(tc);
    }

    builder.build().map_err(StageError::from)
}

/// Build a [`ParallelBuilder`] from a JSON stage mapping.
fn parallel_from_json(
    mapping: &Map<String, Value>,
    name: &str,
    settings: Option<&config::Config>,
    effective_profile: Option<&str>,
) -> Result<StageSpec, StageError> {
    let max_concurrent = match mapping.get("max_concurrent").filter(|v| !v.is_null()) {
        None => None,
        Some(v) => {
            let n = v
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| {
                    SchemaError::Generic(format!(
                        "'max_concurrent' must be a positive integer, got {v:?}"
                    ))
                })?;
            Some(n)
        }
    };
    let cancel_on_error = match mapping.get("cancel_on_error").filter(|v| !v.is_null()) {
        None => false,
        Some(v) => v.as_bool().ok_or_else(|| {
            SchemaError::Generic(format!("'cancel_on_error' must be a boolean, got {v:?}"))
        })?,
    };
    let error_policy = match mapping.get("error_policy").filter(|v| !v.is_null()) {
        None => ErrorPolicy::Any,
        Some(v) => {
            let raw = v.as_str().ok_or_else(|| {
                SchemaError::Generic(format!(
                    "'error_policy' must be a string (\"any\" or \"all\"), got {v:?}"
                ))
            })?;
            ErrorPolicy::parse(raw).ok_or_else(|| {
                SchemaError::Generic(format!(
                    "'error_policy' must be \"any\" or \"all\", got {raw:?}"
                ))
            })?
        }
    };
    let skip_if_exists = json_skip_if_exists(mapping);
    let model = json_model(mapping, settings)?;
    let task_models = json_task_models(mapping, settings, effective_profile)?;

    let body = json_children(mapping, "body", settings, effective_profile)?;

    // Parse fork and join specs
    let fork = json_fork_join(mapping, "fork")?;
    let join = json_fork_join(mapping, "join")?;

    let mut builder = ParallelBuilder::new(name)
        .stages(body)
        .cancel_on_error(cancel_on_error)
        .error_policy(error_policy);
    if let Some(mc) = max_concurrent {
        builder = builder.max_concurrent(mc);
    }
    if !skip_if_exists.is_empty() {
        builder = builder.skip_if_exists(skip_if_exists);
    }
    if let Some(c) = model {
        builder = builder.model(c);
    }
    if let Some(tc) = task_models {
        builder = builder.task_models(tc);
    }
    if let Some(fork_cmds) = fork {
        builder = builder.fork(fork_cmds);
    }
    if let Some(join_cmds) = join {
        builder = builder.join(join_cmds);
    }

    builder.build().map_err(StageError::from)
}

/// Parse a `fork` or `join` key from a parallel stage mapping.
/// Each is a mapping with a `cmds:` sequence of strings.
fn json_fork_join(
    mapping: &Map<String, Value>,
    key: &str,
) -> Result<Option<Vec<String>>, SchemaError> {
    let Some(raw) = mapping.get(key).filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let fmap = raw
        .as_object()
        .ok_or_else(|| SchemaError::Generic(format!("'{key}' must be a mapping")))?;
    let cmds = json_string_list(fmap, "cmds")?;
    Ok(Some(cmds))
}

/// Parse children from a composite's `key` ("body") through
/// the same per-type dispatch.
fn json_children(
    mapping: &Map<String, Value>,
    key: &str,
    settings: Option<&config::Config>,
    effective_profile: Option<&str>,
) -> Result<Vec<StageSpec>, StageError> {
    let Some(raw) = mapping.get(key).filter(|v| !v.is_null()) else {
        return Ok(Vec::new());
    };
    let seq = raw
        .as_array()
        .ok_or_else(|| SchemaError::Generic(format!("'{key}' must be a sequence")))?;
    let mut children = Vec::new();
    for entry in seq {
        let child_map = entry.as_object().ok_or_else(|| {
            SchemaError::Generic("each child stage must be a mapping".to_string())
        })?;
        children.push(stage_from_json(child_map, settings, effective_profile)?);
    }
    fill_builder_names(&mut children)?;
    Ok(children)
}

/// Build the land stage from its JSON mapping, forcing name=land and
/// type=exec through [`LandBuilder`]. Returns the land stage and clean_cmds.
fn land_from_json_builder(
    mapping: &Map<String, Value>,
    settings: Option<&config::Config>,
) -> Result<(StageSpec, Vec<String>), SchemaError> {
    reject_legacy_stage_model_keys(mapping, "land")?;

    let (interpolation_map, bind_map) = json_interpolation_nested(mapping)?;
    let options = json_options(mapping)?;
    // Reject legacy options.cmds — land_cmds / clean_cmds are the only
    // supported command keys in the land mapping.
    if options.contains_key("cmds") {
        return Err(SchemaError::Generic(
            "land: options.cmds is no longer supported — use land_cmds and clean_cmds instead"
                .to_string(),
        ));
    }
    let model = json_model(mapping, settings)?;

    let land_cmds = json_string_list(mapping, "land_cmds")?;
    let clean_cmds = json_string_list(mapping, "clean_cmds")?;

    let mut builder = LandBuilder::new();
    for (k, v) in interpolation_map {
        builder = builder.interpolate(k, InterpolationValue(v));
    }
    for (k, v) in bind_map {
        builder = builder.output(k, OutputTarget(v));
    }
    for (k, v) in options {
        builder = builder.option(k, v);
    }
    if let Some(c) = model {
        builder = builder.model(c);
    }
    if !land_cmds.is_empty() {
        builder = builder.land_cmds(land_cmds);
    }
    if !clean_cmds.is_empty() {
        builder = builder.clean_cmds(clean_cmds.clone());
    }

    builder.build()
}

// ---------------------------------------------------------------------------
// Helper functions (moved from definition/static/mod.rs)
// ---------------------------------------------------------------------------

/// The project root: the parent of the nearest ancestor `.gremlins` directory,
/// falling back to the definition's own directory.
pub(super) fn project_root_for(path: &Path) -> PathBuf {
    let mut current = path.parent();
    while let Some(directory) = current {
        if directory
            .file_name()
            .is_some_and(|name| name == config::overlay_dirname())
        {
            if let Some(parent) = directory.parent() {
                return parent.to_path_buf();
            }
            break;
        }
        current = directory.parent();
    }
    path.parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn default_model_from_json(root: &Map<String, Value>) -> Result<Option<String>, SchemaError> {
    let Some(value) = root.get("default_model").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let model = value
        .as_str()
        .ok_or_else(|| SchemaError::Generic("default_model must be a string".to_string()))?;
    if model.trim().is_empty() {
        return Err(SchemaError::Generic(
            "default_model must be a non-empty string".to_string(),
        ));
    }
    Ok(Some(model.to_string()))
}

fn base_ref_from_json(root: &Map<String, Value>) -> Result<(), SchemaError> {
    if root.contains_key("base_ref") {
        return Err(SchemaError::Generic(
            "top-level 'base_ref:' is no longer supported. Use bootstrap.source to declare a base_ref input and set up the worktree in launch_cmds with: git worktree add --detach \"$GREMLIN_WORKDIR\" \"$SHA\"".to_string(),
        ));
    }
    Ok(())
}

fn stages_from_json(root: &Map<String, Value>) -> Result<Vec<Value>, SchemaError> {
    match root.get("stages") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(stages)) => Ok(stages.clone()),
        Some(_) => Err(SchemaError::Generic("'stages' must be a list".to_string())),
    }
}

/// Read `default_task_models` from the already-expanded JSON, or resolve
/// the global `default-task-models` through profiles.
///
/// When the JSON already carries a `default_task_models` key (round-tripped
/// from a previous expansion), values are treated as already-resolved
/// `provider/model[?k=v]` strings and returned as-is.  Otherwise the global
/// `default-task-models` map is read from settings.yaml and every value is
/// resolved through the profile table so the expanded output only contains
/// concrete model specs.
fn json_default_task_models(
    root: &Map<String, Value>,
    settings: Option<&config::Config>,
) -> Result<Option<IndexMap<String, String>>, SchemaError> {
    // If the expanded JSON already carries default_task_models, use them
    // directly — they were resolved during a previous expansion.
    if let Some(raw) = root.get("default_task_models").filter(|v| !v.is_null()) {
        let map = raw.as_object().ok_or_else(|| {
            SchemaError::Generic("'default_task_models' must be a mapping".to_string())
        })?;
        let mut result = IndexMap::new();
        for (k, v) in map {
            let key = k.as_str();
            let value = v.as_str().ok_or_else(|| {
                SchemaError::Generic("'default_task_models' values must be strings".to_string())
            })?;
            if TaskKind::parse(key) == Some(TaskKind::Fork) {
                return Err(SchemaError::Generic(
                    "Fork cannot be configured — it always inherits the parent model".to_string(),
                ));
            }
            if TaskKind::parse(key).is_none() {
                return Err(SchemaError::Generic(format!(
                    "unknown default_task_models key {key:?}: expected one of {}",
                    TaskKind::CONFIGURABLE
                        .iter()
                        .map(|k| k.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )));
            }
            validate_task_model_spec(value).map_err(|message| {
                SchemaError::Generic(format!(
                    "invalid default_task_models entry {key:?} ({value:?}): {message}"
                ))
            })?;
            result.insert(key.to_string(), value.to_string());
        }
        if result.is_empty() {
            return Ok(None);
        }
        return Ok(Some(result));
    }

    // Otherwise, resolve the global default-task-models through profiles.
    let settings = match settings {
        Some(settings) => settings,
        None => return Ok(None),
    };
    let global = match settings.default_task_models() {
        Some(g) => g,
        None => return Ok(None),
    };
    let mut resolved = IndexMap::new();
    for (key, value) in global {
        let resolved_value = resolve_model(value, settings).map_err(SchemaError::Generic)?;
        validate_task_model_spec(&resolved_value).map_err(|message| {
            SchemaError::Generic(format!(
                "invalid default-task-models entry {key:?} ({resolved_value:?}): {message}"
            ))
        })?;
        resolved.insert(key.clone(), resolved_value);
    }
    if resolved.is_empty() {
        Ok(None)
    } else {
        Ok(Some(resolved))
    }
}

fn resolve_default_model(
    json_default: Option<String>,
    override_model: Option<&str>,
    config_default_model: Option<&str>,
) -> Result<ModelURI, SchemaError> {
    let raw = if let Some(model) = json_default {
        model
    } else if let Some(model) = override_model
        .map(str::trim)
        .filter(|model| !model.is_empty())
    {
        model.to_string()
    } else {
        config_default_model
            .map(String::from)
            .ok_or_else(|| SchemaError::Generic(MISSING_DEFAULT_MODEL.to_string()))?
    };
    ModelURI::parse(&raw).map_err(|message| {
        SchemaError::Generic(format!("invalid default model {raw:?}: {message}"))
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

static PRODUCER_STAGE_RE: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"stage '([^']+)'").unwrap());

fn contextual_error(
    error: StageError,
    sources: &super::markdown::Sources,
    file: &Path,
) -> SchemaError {
    let StageError { path, error } = error;
    if let Some(path) = path {
        if let Some(source) = sources.stages.get(&path) {
            let message = match error {
                SchemaError::Stage { msg, .. } => msg,
                SchemaError::UnusedStageKey { key, map, .. } => format!(
                    "key {key:?} declared in {map}: is not referenced in any prompt or command"
                ),
                error => {
                    let message = error.to_string();
                    let message = if message.starts_with("duplicate artifact producer:") {
                        let parent = path.rsplit_once('.').map(|(parent, _)| parent);
                        PRODUCER_STAGE_RE
                            .replace_all(&message, |captures: &regex::Captures| match parent {
                                Some(parent) => format!("stage '{}.{}'", parent, &captures[1]),
                                None => captures[0].to_owned(),
                            })
                            .into_owned()
                    } else {
                        message
                    };
                    let leaf = path.rsplit('.').next().unwrap();
                    message
                        .strip_prefix(&format!("stage {leaf}: "))
                        .or_else(|| message.strip_prefix(&format!("stage {leaf:?}: ")))
                        .unwrap_or(&message)
                        .to_owned()
                }
            };
            return source.error(&path, &message);
        }
        return SchemaError::Generic(format!("{}: {error}", file.display()));
    }
    SchemaError::Generic(format!("{}: {error}", file.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builders::agent::AgentBuilder;
    use crate::builders::artifacts::output;
    use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
    use crate::builders::exec::ExecBuilder;
    use crate::clients::client::ModelURI;
    use crate::definition::GremlinDefinition;
    use crate::stage_spec::parallel::ErrorPolicy;
    use crate::test_support::Sandbox;
    use std::fs;
    use std::path::PathBuf;

    fn model(spec: &str) -> ModelURI {
        ModelURI::parse(spec).unwrap()
    }

    // ------------------------------------------------------------------
    // Profile-reference JSON5-loader regression tests
    // ------------------------------------------------------------------

    const PROFILE_SETTINGS: &str = r#"
model-profiles:
  demo:
    model: cmd/echo
    task-models:
      Scout: openai/scout
      Implement: openai/implement
"#;

    const DEFINITION_WITH_DEFAULT_PROFILE: &str = r#"
{
  default_model: "profile/demo",
  stages: [
    {
      name: "plan",
      type: "agent",
      prompt: ["hello\n"],
      "task-models": {
        Implement: "openai/stage-implement",
      },
    },
  ],
}
"#;

    const DEFINITION_WITHOUT_DEFAULT: &str = r#"
{
  stages: [
    {
      name: "plan",
      type: "agent",
      prompt: ["hello\n"],
      "task-models": {
        Implement: "openai/stage-implement",
      },
    },
  ],
}
"#;

    const DEFINITION_WITH_STAGE_PROFILE: &str = r#"
{
  default_model: "cmd/default",
  stages: [
    {
      name: "plan",
      type: "agent",
      prompt: ["hello\n"],
      model: "profile/demo",
      "task-models": {
        Implement: "openai/stage-implement",
      },
    },
  ],
}
"#;

    fn stage_name_fixture(stage_type: &str, name: &str) -> Value {
        let child = serde_json::json!({"type": "exec", "name": "child", "cmds": ["true"]});
        match stage_type {
            "agent" => serde_json::json!({"type": "agent", "name": name, "prompt": ["hello\n"]}),
            "exec" => serde_json::json!({"type": "exec", "name": name, "cmds": ["true"]}),
            "sequence" | "parallel" => {
                serde_json::json!({"type": stage_type, "name": name, "body": [child]})
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn loaders_reject_hierarchy_separator_in_stage_names_at_any_depth() {
        let sandbox = Sandbox::new();
        let nesting_paths: &[&[&str]] = &[
            &[],
            &["sequence"],
            &["parallel"],
            &["sequence", "sequence"],
            &["sequence", "parallel"],
            &["parallel", "sequence"],
            &["parallel", "parallel"],
            &[
                "sequence", "parallel", "sequence", "parallel", "sequence", "parallel", "sequence",
                "parallel",
            ],
        ];
        for stage_type in ["agent", "exec", "sequence", "parallel"] {
            for name in [".", ".leading", "trailing.", "parent.child", "a..b"] {
                for nesting in nesting_paths {
                    let mut stage = stage_name_fixture(stage_type, name);
                    for (depth, container) in nesting.iter().enumerate() {
                        stage = serde_json::json!({
                            "type": container,
                            "name": format!("container-{depth}"),
                            "body": [stage],
                        });
                    }
                    let definition = serde_json::json!({
                        "default_model": "cmd/echo",
                        "stages": [stage],
                    });
                    let json = serde_json::to_string(&definition).unwrap();
                    let path = write_definition(&sandbox, &json);
                    for (loader, result) in [
                        ("file", StaticDefinition::from_json5_file(&path, None, None)),
                        (
                            "expanded",
                            StaticDefinition::from_expanded_bytes(json.as_bytes(), None, None),
                        ),
                    ] {
                        let context =
                            format!("{loader}: {stage_type} {name:?} nested in {nesting:?}");
                        let error = result.expect_err(&context).to_string();
                        assert!(
                            error.contains(name),
                            "{context}: error must include offending name: {error}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn repository_overlay_definitions_load() {
        let _sandbox = Sandbox::new();
        let overlay = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.gremlins");
        let mut paths: Vec<_> = fs::read_dir(&overlay)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_file() && path.extension().is_some_and(|ext| ext == "json5"))
            .collect();
        paths.sort();
        assert!(
            !paths.is_empty(),
            "repository overlay must contain definitions"
        );
        for path in paths {
            StaticDefinition::from_json5_file(&path, Some("cmd/echo"), None)
                .unwrap_or_else(|error| panic!("{} must load: {error}", path.display()));
        }
    }

    fn write_definition(sandbox: &Sandbox, json5: &str) -> PathBuf {
        let overlay = sandbox.path().join("project").join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();
        let definition_path = overlay.join("demo.json5");
        fs::write(&definition_path, json5).unwrap();
        definition_path
    }

    fn load_with_profile_settings(
        definition_json5: &str,
        model_override: Option<&str>,
        config_default_model: Option<&str>,
    ) -> (Sandbox, StaticDefinition) {
        let sandbox = Sandbox::with_config(Some(PROFILE_SETTINGS));
        let definition_path = write_definition(&sandbox, definition_json5);
        let def = StaticDefinition::from_json5_file(
            &definition_path,
            model_override,
            config_default_model,
        )
        .expect("profile reference must resolve through the JSON5 loader");
        (sandbox, def)
    }

    /// Shared assertions for profile-derived `task-models` inheritance and
    /// hermetic baking: the profile's entries are preserved, stage entries win
    /// on conflict, and the serialized definition contains only concrete specs
    /// and round-trips through `from_expanded_bytes` without settings.
    fn assert_profile_definition_round_trips(
        def: &StaticDefinition,
        default_model: &str,
        stage_model: Option<&str>,
    ) {
        assert_eq!(def.default_model().to_string(), default_model);

        let stage = &def.stages[0];
        let task_models = stage
            .task_models()
            .expect("profile task-models must be inherited");
        assert_eq!(
            task_models.get("Scout").map(String::as_str),
            Some("openai/scout")
        );
        assert_eq!(
            task_models.get("Implement").map(String::as_str),
            Some("openai/stage-implement")
        );
        match stage_model {
            Some(expected) => assert_eq!(stage.model().unwrap().to_string(), expected),
            None => assert!(stage.model().is_none()),
        }

        let json = def.to_expanded_json();
        let json_str = serde_json::to_string(&json).unwrap();
        assert!(
            !json_str.contains("profile/"),
            "baked definition must not keep a profile reference: {json_str}"
        );
        assert!(
            json_str.contains(default_model),
            "baked definition must carry the concrete default model: {json_str}"
        );
        assert!(
            json_str.contains("openai/scout") && json_str.contains("openai/stage-implement"),
            "baked definition must carry resolved profile task-models: {json_str}"
        );

        let bytes = def
            .serialize()
            .expect("serialized definition must be valid JSON");
        let reloaded = StaticDefinition::from_expanded_bytes(&bytes, None, None)
            .expect("baked definition must reload without settings");
        assert_eq!(reloaded.default_model().to_string(), default_model);

        let reloaded_stage = &reloaded.stages[0];
        let reloaded_task_models = reloaded_stage
            .task_models()
            .expect("reloaded definition must keep profile task-models");
        assert_eq!(
            reloaded_task_models.get("Scout").map(String::as_str),
            Some("openai/scout")
        );
        assert_eq!(
            reloaded_task_models.get("Implement").map(String::as_str),
            Some("openai/stage-implement")
        );
        match stage_model {
            Some(expected) => assert_eq!(reloaded_stage.model().unwrap().to_string(), expected),
            None => assert!(reloaded_stage.model().is_none()),
        }
    }

    // ------------------------------------------------------------------
    // to_json / from_json round-trip symmetry
    // ------------------------------------------------------------------

    /// Helper: serialize a StageSpec to a JSON object and parse it back
    /// through stage_from_json, asserting the two are equal.
    fn assert_round_trip(stage: &StageSpec) {
        let settings = config::Config::default();
        let json_val = stage.to_json();
        let mapping = json_val
            .as_object()
            .expect("to_json must produce an object");
        let round_tripped = stage_from_json(mapping, Some(&settings), None)
            .expect("stage_from_json must accept to_json output");
        assert_eq!(
            stage,
            &round_tripped,
            "round-trip mismatch for stage {} (type {})",
            stage.name(),
            stage.stage_type()
        );
    }

    #[test]
    fn done_check_option_must_be_nonblank_string() {
        let settings = config::Config::default();
        for bad in [serde_json::json!("  "), serde_json::json!(3)] {
            let m = serde_json::json!({"type":"agent","name":"a","prompt":["p"],"options":{"done_check":bad}});
            let err = stage_from_json(m.as_object().unwrap(), Some(&settings), None);
            assert!(err.is_err());
        }
        let m = serde_json::json!({"type":"agent","name":"a","prompt":["p"],"options":{"done_check":"true"}});
        let stage = stage_from_json(m.as_object().unwrap(), Some(&settings), None).unwrap();
        assert_round_trip(&stage);
    }

    #[test]
    fn agent_to_json_round_trip() {
        let stage = AgentBuilder::new("plan")
            .option(crate::stage_spec::constants::DSL_STAGE_KEY, true)
            .prompt("write the plan using {input} to {plan}")
            .interpolate(
                "input",
                crate::builders::artifacts::InterpolationValue::from(
                    "content(\"artifact://input.md\")",
                ),
            )
            .output("plan", output("artifact://plan.md"))
            .option("model", "xai/grok-4")
            .model(model("xai/grok-4"))
            .build()
            .unwrap();
        assert_round_trip(&stage);
    }

    #[test]
    fn agent_to_json_round_trip_minimal() {
        let stage = AgentBuilder::new("min")
            .option(crate::stage_spec::constants::DSL_STAGE_KEY, true)
            .prompt("hi")
            .build()
            .unwrap();
        assert_round_trip(&stage);
    }

    #[test]
    fn agent_landscape_not_in_json_and_defaults_true_on_reparse() {
        // Build with landscape: false, verify the field does NOT appear in
        // serialized JSON, and that a re-parsed stage always gets landscape: true.
        let stage = AgentBuilder::new("plan")
            .option(crate::stage_spec::constants::DSL_STAGE_KEY, true)
            .prompt("hi")
            .landscape(false)
            .build()
            .unwrap();

        let json_val = stage.to_json();
        let json_str = serde_json::to_string(&json_val).unwrap();
        assert!(
            !json_str.contains("landscape"),
            "landscape field must not appear in JSON: {json_str}"
        );

        // Re-parse through stage_from_json — landscape must default to true.
        let mapping = json_val
            .as_object()
            .expect("to_json must produce an object");
        let settings = config::Config::default();
        let round_tripped = stage_from_json(mapping, Some(&settings), None)
            .expect("stage_from_json must accept to_json output");
        match round_tripped {
            StageSpec::Agent { stage, .. } => {
                assert!(
                    stage.landscape,
                    "landscape must default to true when parsed from JSON"
                );
            }
            other => panic!("expected Agent, got {other:?}"),
        }
    }

    #[test]
    fn exec_to_json_round_trip() {
        let stage = ExecBuilder::new("run")
            .cmd("echo {input} > {out}")
            .interpolate(
                "input",
                crate::builders::artifacts::InterpolationValue::from(
                    "content(\"artifact://in.txt\")",
                ),
            )
            .output("out", output("artifact://out.txt"))
            .option("timeout", "30")
            .model(model("cmd/true"))
            .build()
            .unwrap();
        assert_round_trip(&stage);
    }

    #[test]
    fn exec_to_json_round_trip_minimal() {
        let stage = ExecBuilder::new("cmd").cmd("true").build().unwrap();
        assert_round_trip(&stage);
    }

    #[test]
    fn sequence_to_json_round_trip() {
        let stage = SequenceBuilder::new("workflow")
            .stage(ExecBuilder::new("step-a").cmd("echo a").build().unwrap())
            .stage(ExecBuilder::new("step-b").cmd("echo b").build().unwrap())
            .max_iterations(3)
            .interval(1.5)
            .skip_if_exists("artifact://done.txt")
            .model(model("xai/grok-4"))
            .build()
            .unwrap();
        assert_round_trip(&stage);
    }

    #[test]
    fn sequence_interval_from_string_is_rejected() {
        // String-valued interval must be rejected — only JSON numbers accepted.
        let mut m = Map::new();
        m.insert("name".to_string(), Value::String("poll".into()));
        m.insert("type".to_string(), Value::String("sequence".into()));
        m.insert("max-iterations".to_string(), Value::Number(20.into()));
        m.insert("interval".to_string(), Value::String("60".into()));
        // body: one minimal exec child
        let mut child = Map::new();
        child.insert("name".to_string(), Value::String("poll".into()));
        child.insert("type".to_string(), Value::String("exec".into()));
        child.insert(
            "options".to_string(),
            Value::Object({
                let mut opts = Map::new();
                opts.insert(
                    "cmds".to_string(),
                    Value::Array(vec![Value::String("true".into())]),
                );
                opts
            }),
        );
        m.insert("body".to_string(), Value::Array(vec![Value::Object(child)]));
        // String interval must produce a SchemaError.
        let err = stage_from_json(&m, Some(&config::Config::default()), None).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("interval"),
            "error must mention 'interval', got: {msg}"
        );
    }

    #[test]
    fn from_expanded_bytes_accepts_json5_syntax() {
        // JSON5-on-read: comments, unquoted keys, single quotes, and trailing
        // commas must all survive the expanded-byte path.
        let json5 = r#"{
            // resume snapshot
            __gremlins_expanded__: true,
            name: 'resume-me',
            default_model: "openai/gpt-4",
            stages: [],
        }"#;
        let def = StaticDefinition::from_expanded_bytes(json5.as_bytes(), None, None).unwrap();
        assert_eq!(def.default_model(), &model("openai/gpt-4"));
    }

    #[test]
    fn from_expanded_bytes_rejects_non_representable_numeric_literals() {
        let bad = "{ __gremlins_expanded__: true, default_model: 'openai/gpt-4', stages: [NaN] }";
        let err = StaticDefinition::from_expanded_bytes(bad.as_bytes(), None, None)
            .expect_err("unrepresentable numeric literals must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("not supported"), "{msg}");
    }

    #[test]
    fn from_expanded_bytes_does_not_load_settings() {
        // Expanded definitions are already concrete and must deserialize even
        // when settings.yaml is malformed / unavailable.
        let _sandbox = crate::test_support::Sandbox::with_config(Some("default-model: [\n"));

        let json = r#"{"__gremlins_expanded__": true, "name": "resume-me", "default_model": "openai/gpt-4", "stages": []}"#;
        let def = StaticDefinition::from_expanded_bytes(json.as_bytes(), None, None).unwrap();
        assert_eq!(def.default_model(), &model("openai/gpt-4"));
    }

    #[test]
    fn sequence_interval_from_number() {
        // JSON float interval must be accepted.
        let mut m = Map::new();
        m.insert("name".to_string(), Value::String("poll".into()));
        m.insert("type".to_string(), Value::String("sequence".into()));
        m.insert("max-iterations".to_string(), Value::Number(20.into()));
        m.insert("interval".to_string(), Value::Number(60.into()));
        let mut child = Map::new();
        child.insert("name".to_string(), Value::String("poll".into()));
        child.insert("type".to_string(), Value::String("exec".into()));
        child.insert(
            "options".to_string(),
            Value::Object({
                let mut opts = Map::new();
                opts.insert(
                    "cmds".to_string(),
                    Value::Array(vec![Value::String("true".into())]),
                );
                opts
            }),
        );
        m.insert("body".to_string(), Value::Array(vec![Value::Object(child)]));
        let stage = stage_from_json(&m, Some(&config::Config::default()), None)
            .expect("numeric interval should parse");
        let json = stage.to_json();
        let mapping = json.as_object().unwrap();
        let interval = mapping.get("interval").and_then(|v| v.as_f64());
        assert_eq!(
            interval,
            Some(60.0),
            "numeric interval 60 must round-trip as float 60.0"
        );
    }

    #[test]
    fn sequence_to_json_round_trip_minimal() {
        let stage = SequenceBuilder::new("seq")
            .stage(ExecBuilder::new("x").cmd("true").build().unwrap())
            .build()
            .unwrap();
        assert_round_trip(&stage);
    }

    #[test]
    fn parallel_to_json_round_trip() {
        let stage = ParallelBuilder::new("reviews")
            .stage(
                AgentBuilder::new("review-a")
                    .option(crate::stage_spec::constants::DSL_STAGE_KEY, true)
                    .prompt("review")
                    .build()
                    .unwrap(),
            )
            .stage(
                AgentBuilder::new("review-b")
                    .option(crate::stage_spec::constants::DSL_STAGE_KEY, true)
                    .prompt("review")
                    .build()
                    .unwrap(),
            )
            .max_concurrent(2)
            .cancel_on_error(true)
            .error_policy(ErrorPolicy::All)
            .skip_if_exists("artifact://reviews-done")
            .model(model("xai/grok-4"))
            .build()
            .unwrap();
        assert_round_trip(&stage);
    }

    #[test]
    fn parallel_definition_validates_group_names() {
        for name in ["", "a.b", "a:b", "a/b", "a\\b", "a b", "café", "Group_1-A"] {
            let value = serde_json::json!({
                "name": name,
                "type": "parallel",
                "body": [{
                    "name": "child",
                    "type": "exec",
                    "options": {"cmds": ["true"]}
                }]
            });
            let result = stage_from_json(value.as_object().unwrap(), None, None);
            if name == "Group_1-A" {
                assert!(result.is_ok(), "{result:?}");
            } else {
                let err = result.unwrap_err().to_string();
                assert!(err.contains("parallel group name"), "{name:?}: {err}");
            }
        }
    }

    #[test]
    fn parallel_to_json_round_trip_minimal() {
        let stage = ParallelBuilder::new("par")
            .stage(ExecBuilder::new("a").cmd("true").build().unwrap())
            .stage(ExecBuilder::new("b").cmd("true").build().unwrap())
            .build()
            .unwrap();
        assert_round_trip(&stage);
    }

    #[test]
    fn task_models_unknown_key_is_a_schema_error() {
        // A minimal agent stage carrying a `task-models` map with a
        // non-`TaskKind` key must be rejected at load time.
        for bad_key in ["", "scout", "Scout*"] {
            let mut m = Map::new();
            m.insert("name".to_string(), Value::String("plan".into()));
            m.insert("type".to_string(), Value::String("agent".into()));
            m.insert(
                "prompt".to_string(),
                Value::Array(vec![Value::String("hi".into())]),
            );
            let mut tc = Map::new();
            tc.insert(bad_key.to_string(), Value::String("openai/mini".into()));
            m.insert("task-models".to_string(), Value::Object(tc));

            let err = stage_from_json(&m, Some(&config::Config::default()), None)
                .expect_err("an unknown task-models key must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains("unknown task-models key"),
                "error must name the bad key, got: {msg}"
            );
            assert!(
                msg.contains("Scout"),
                "error must list the allowed kinds, got: {msg}"
            );
        }
    }

    #[test]
    fn from_json5_file_rejects_legacy_top_level_model_keys() {
        let sandbox = crate::test_support::Sandbox::new();
        let project = sandbox.path().join("project");
        let overlay = project.join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();

        for (legacy, replacement) in [
            ("default_client", "default_model"),
            ("default_task_clients", "default_task_models"),
        ] {
            let definition_path = overlay.join(format!("legacy-{legacy}.json5"));
            fs::write(
                &definition_path,
                format!("{{ {legacy}: \"openai/gpt-4\", stages: [] }}"),
            )
            .unwrap();

            let err = StaticDefinition::from_json5_file(&definition_path, None, None)
                .expect_err("legacy top-level model keys must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains(legacy) && msg.contains(replacement),
                "error must name {legacy:?} and its replacement {replacement:?}, got: {msg}"
            );
        }
    }

    #[test]
    fn from_json5_file_rejects_legacy_stage_model_keys() {
        let sandbox = crate::test_support::Sandbox::new();
        let project = sandbox.path().join("project");
        let overlay = project.join(".gremlins");
        fs::create_dir_all(&overlay).unwrap();

        for (legacy, replacement) in [("client", "model"), ("task-clients", "task-models")] {
            let definition_path = overlay.join(format!("legacy-stage-{legacy}.json5"));
            let value = match legacy {
                "client" => "\"openai/gpt-4\"",
                _ => "{ Scout: \"openai/gpt-4\" }",
            };
            fs::write(
                &definition_path,
                format!(
                    "{{ default_model: \"openai/gpt-4\", stages: [ {{ name: \"plan\", type: \"agent\", \"{legacy}\": {value} }} ] }}"
                ),
            )
            .unwrap();

            let err = StaticDefinition::from_json5_file(&definition_path, None, None)
                .expect_err("legacy stage model keys must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains(legacy) && msg.contains(replacement),
                "error must name {legacy:?} and its replacement {replacement:?}, got: {msg}"
            );
        }
    }

    #[test]
    fn from_expanded_bytes_rejects_legacy_model_keys() {
        let _sandbox = crate::test_support::Sandbox::new();

        for (kind, json) in [
            (
                "default_client",
                r#"{"__gremlins_expanded__": true, "name": "old", "default_client": "openai/gpt-4", "stages": []}"#,
            ),
            (
                "default_task_clients",
                r#"{"__gremlins_expanded__": true, "name": "old", "default_model": "openai/gpt-4", "default_task_clients": {"Scout": "openai/gpt-4"}, "stages": []}"#,
            ),
            (
                "stage-client",
                r#"{"__gremlins_expanded__": true, "name": "old", "default_model": "openai/gpt-4", "stages": [{"name": "plan", "type": "agent", "client": "openai/gpt-4"}]}"#,
            ),
            (
                "stage-task-clients",
                r#"{"__gremlins_expanded__": true, "name": "old", "default_model": "openai/gpt-4", "stages": [{"name": "plan", "type": "agent", "task-clients": {"Scout": "openai/gpt-4"}}]}"#,
            ),
        ] {
            let err = StaticDefinition::from_expanded_bytes(json.as_bytes(), None, None)
                .expect_err("expanded definitions with legacy keys must be rejected");
            let msg = err.to_string();
            assert!(
                msg.contains("no longer supported"),
                "{kind}: expected a legacy-key rejection, got: {msg}"
            );
        }
    }

    #[test]
    fn json_task_models_rejects_invalid_specs_without_settings() {
        for spec in ["no-slash", "fake/model", "cmd/true"] {
            let mut mapping = Map::new();
            let mut task_models = Map::new();
            task_models.insert("Scout".to_string(), Value::String(spec.into()));
            mapping.insert("task-models".to_string(), Value::Object(task_models));

            let err = json_task_models(&mapping, None, None)
                .expect_err("an invalid task-models spec must fail at definition load");
            let msg = err.to_string();
            assert!(
                msg.contains("invalid task-models entry"),
                "error must name the bad entry, got: {msg}"
            );
            assert!(
                msg.contains("Scout") && msg.contains(spec),
                "error must name the offending key and spec, got: {msg}"
            );
        }
    }

    #[test]
    fn json_default_task_models_rejects_invalid_concrete_specs() {
        for spec in ["no-slash", "fake/model", "cmd/true"] {
            let mut root = Map::new();
            let mut task_models = Map::new();
            task_models.insert("Scout".to_string(), Value::String(spec.into()));
            root.insert(
                "default_task_models".to_string(),
                Value::Object(task_models),
            );

            let err = json_default_task_models(&root, None)
                .expect_err("an invalid default_task_models spec must fail at definition load");
            let msg = err.to_string();
            assert!(
                msg.contains("invalid default_task_models entry"),
                "error must name the bad entry, got: {msg}"
            );
            assert!(
                msg.contains("Scout") && msg.contains(spec),
                "error must name the offending key and spec, got: {msg}"
            );
        }
    }

    #[test]
    fn settings_default_task_models_invalid_spec_fails_definition_load() {
        for spec in ["no-slash", "fake/model", "cmd/true"] {
            let settings = format!("default-task-models:\n  Scout: {spec}\n");
            let sandbox = Sandbox::with_config(Some(&settings));
            let definition_path =
                write_definition(&sandbox, r#"{ default_model: "cmd/true", stages: [] }"#);

            let err = StaticDefinition::from_json5_file(&definition_path, None, None)
                .expect_err("an invalid settings default-task-models spec must fail the load");
            let msg = err.to_string();
            assert!(
                msg.contains("invalid default-task-models entry"),
                "error must name the bad default-task-models entry, got: {msg}"
            );
            assert!(
                msg.contains("Scout") && msg.contains(spec),
                "error must name the offending key and spec, got: {msg}"
            );
        }
    }

    #[test]
    fn json_loader_resolves_definition_default_profile_task_models() {
        let (_sandbox, def) =
            load_with_profile_settings(DEFINITION_WITH_DEFAULT_PROFILE, None, None);
        assert_profile_definition_round_trips(&def, "cmd/echo", None);
    }

    #[test]
    fn json_loader_resolves_cli_model_override_profile_task_models() {
        let (_sandbox, def) =
            load_with_profile_settings(DEFINITION_WITHOUT_DEFAULT, Some("profile/demo"), None);
        assert_profile_definition_round_trips(&def, "cmd/echo", None);
    }

    #[test]
    fn json_loader_resolves_settings_default_profile_task_models() {
        let (_sandbox, def) =
            load_with_profile_settings(DEFINITION_WITHOUT_DEFAULT, None, Some("profile/demo"));
        assert_profile_definition_round_trips(&def, "cmd/echo", None);
    }

    #[test]
    fn json_loader_resolves_per_stage_profile_task_models() {
        let (_sandbox, def) = load_with_profile_settings(DEFINITION_WITH_STAGE_PROFILE, None, None);
        assert_profile_definition_round_trips(&def, "cmd/default", Some("cmd/echo"));
    }

    #[test]
    fn json_loader_rejects_invalid_profile_task_model_hidden_by_stage_override() {
        let settings = r#"
model-profiles:
  demo:
    model: cmd/echo
    task-models:
      Scout: cmd/true
"#;
        let definition = r#"
{
  default_model: "profile/demo",
  stages: [
    {
      name: "plan",
      type: "agent",
      prompt: ["hello\n"],
      "task-models": {
        Scout: "openai/scout",
      },
    },
  ],
}
"#;

        let sandbox = Sandbox::with_config(Some(settings));
        let definition_path = write_definition(&sandbox, definition);

        let err = StaticDefinition::from_json5_file(&definition_path, None, None).expect_err(
            "an invalid profile task-model overridden by a stage entry must still be rejected",
        );
        let msg = err.to_string();
        assert!(
            msg.contains("invalid task-models entry"),
            "error must name the bad entry, got: {msg}"
        );
        assert!(
            msg.contains("Scout") && msg.contains("cmd/true"),
            "error must name the offending key and spec, got: {msg}"
        );
    }
}
