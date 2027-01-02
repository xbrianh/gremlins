use std::collections::HashMap;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use indexmap::IndexMap;
use log::warn;
use serde::{Deserialize, Serialize};

use crate::task_kind::{TaskKind, TaskModelKey};

mod inspect;

/// Default name of the project-local overlay directory.
///
/// Keep this constant and `overlay_dirname()` until the static definition loader
/// can migrate its callers together; it currently depends on both interfaces.
pub(crate) const OVERLAY_DIRNAME: &str = ".gremlins";

/// Default turn-level retry backoff schedule in seconds.
pub(crate) const DEFAULT_TURN_RETRY_BACKOFF: [f64; 5] = [2.0, 5.0, 10.0, 60.0, 120.0];

/// Default idle-timeout retry backoff schedule in seconds.
pub(crate) const DEFAULT_TIMEOUT_RETRY_BACKOFF: [f64; 3] = [5.0, 15.0, 30.0];

// ---------------------------------------------------------------------------
// Path overrides from settings.yaml "paths" section
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct PathOverrides {
    pub state_root: Option<PathBuf>,
    pub work_root: Option<PathBuf>,
    pub(crate) config_root: Option<PathBuf>,
    pub project_root: Option<PathBuf>,
    pub(crate) overlay_dir: Option<PathBuf>,
}

/// The `paths` section of settings.yaml.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PathsSection {
    #[serde(
        rename = "state-root",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    state_root: Option<StrictString>,
    #[serde(rename = "work-root", default, skip_serializing_if = "Option::is_none")]
    work_root: Option<StrictString>,
    #[serde(
        rename = "config-root",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    config_root: Option<StrictString>,
    #[serde(
        rename = "project-root",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    project_root: Option<StrictString>,
    #[serde(
        rename = "overlay-dir",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    overlay_dir: Option<StrictString>,
}

impl From<PathsSection> for PathOverrides {
    fn from(paths: PathsSection) -> Self {
        PathOverrides {
            state_root: paths.state_root.map(|s| PathBuf::from(s.0)),
            work_root: paths.work_root.map(|s| PathBuf::from(s.0)),
            config_root: paths.config_root.map(|s| PathBuf::from(s.0)),
            project_root: paths.project_root.map(|s| PathBuf::from(s.0)),
            overlay_dir: paths.overlay_dir.map(|s| PathBuf::from(s.0)),
        }
    }
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

/// Per-skill visibility and invocation override from `settings.yaml`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SkillOverride {
    On,
    NameOnly,
    UserInvocableOnly,
    Off,
}

/// A named model profile from `settings.yaml`.
///
/// A profile is flat: one concrete `model:` spec and an optional
/// `task-models` map. No inheritance, no merging between profiles.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ModelProfile {
    pub model: String,
    pub task_models: Option<IndexMap<String, String>>,
    pub model_by_stage: Option<IndexMap<String, String>>,
}

/// Effective retry backoff schedules from `settings.yaml`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct BackoffConfig {
    pub(crate) turn_retry: Vec<f64>,
    pub(crate) timeout_retry: Vec<f64>,
}

impl Default for BackoffConfig {
    fn default() -> Self {
        Self {
            turn_retry: DEFAULT_TURN_RETRY_BACKOFF.to_vec(),
            timeout_retry: DEFAULT_TIMEOUT_RETRY_BACKOFF.to_vec(),
        }
    }
}

/// Effective limits and retry schedules captured for a run.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RunLimits {
    pub(crate) max_tool_output_bytes: u64,
    pub(crate) max_prompt_bytes: u64,
    pub(crate) done_nudge: bool,
    pub(crate) compaction_threshold_tokens: Option<NonZeroU64>,
    pub(crate) max_landscape_tool_tokens: Option<u64>,
    pub(crate) max_read_tokens: NonZeroU64,
    pub(crate) turn_retry_backoff: Vec<f64>,
    pub(crate) timeout_retry_backoff: Vec<f64>,
}

impl Default for RunLimits {
    fn default() -> Self {
        Self {
            max_tool_output_bytes: DEFAULT_MAX_TOOL_OUTPUT_BYTES,
            max_prompt_bytes: DEFAULT_MAX_PROMPT_BYTES,
            done_nudge: true,
            compaction_threshold_tokens: NonZeroU64::new(DEFAULT_COMPACTION_THRESHOLD_TOKENS),
            max_landscape_tool_tokens: None,
            max_read_tokens: DEFAULT_MAX_READ_TOKENS,
            turn_retry_backoff: DEFAULT_TURN_RETRY_BACKOFF.to_vec(),
            timeout_retry_backoff: DEFAULT_TIMEOUT_RETRY_BACKOFF.to_vec(),
        }
    }
}

/// Ordered shell hooks from user and project settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) struct Hooks {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pre_tool_use: Vec<Hook>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub post_tool_use: Vec<Hook>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stop: Vec<StopHook>,
}

impl Hooks {
    pub(crate) fn is_empty(&self) -> bool {
        self.pre_tool_use.is_empty() && self.post_tool_use.is_empty() && self.stop.is_empty()
    }
}

/// Ordered hooks declared by a stage definition.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) struct DefinitionHooks {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) pre_tool_use: Vec<Hook>,
}

/// Root-free hook declarations, retaining their source's failure policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StageHooks {
    Definition(DefinitionHooks),
    Settings(Hooks),
}

impl StageHooks {
    pub(crate) fn bind(&self, project_root: PathBuf) -> ToolHooks {
        let (settings, failure_policy) = match self {
            Self::Definition(hooks) => (
                Hooks {
                    pre_tool_use: hooks.pre_tool_use.clone(),
                    ..Default::default()
                },
                HookFailurePolicy::Fail,
            ),
            Self::Settings(hooks) => (hooks.clone(), HookFailurePolicy::Warn),
        };
        ToolHooks {
            settings,
            project_root,
            failure_policy,
        }
    }
}

/// How operational hook failures affect the agent run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum HookFailurePolicy {
    #[default]
    Warn,
    Fail,
}

/// Hook settings captured for an agent at its project root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ToolHooks {
    pub(crate) settings: Hooks,
    pub(crate) project_root: PathBuf,
    pub(crate) failure_policy: HookFailurePolicy,
}

/// A shell command run before the chat agent ends its turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StopHook {
    #[serde(deserialize_with = "hook_command")]
    pub command: String,
}

fn hook_command<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let command = StrictString::deserialize(deserializer)?.0;
    if command.trim().is_empty() {
        return Err(serde::de::Error::custom("hook command must not be blank"));
    }
    Ok(command)
}

/// A shell command run around matching tool calls.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Hook {
    pub command: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
}

impl<'de> Deserialize<'de> for Hook {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Entry {
            #[serde(deserialize_with = "hook_command")]
            command: String,
            #[serde(default, deserialize_with = "present_tool")]
            tool: Option<StrictString>,
        }
        let entry = Entry::deserialize(deserializer)?;
        let tool = entry.tool.map(|tool| tool.0);
        if let Some(name) = tool.as_deref() {
            if !crate::tool_catalog::is_hook_tool(name) {
                return Err(serde::de::Error::custom(format!(
                    "hook tool {name:?} must be an exact registered tool name other than Done"
                )));
            }
        }
        Ok(Self {
            command: entry.command,
            tool,
        })
    }
}

fn present_tool<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<StrictString>, D::Error> {
    Option::<StrictString>::deserialize(deserializer)?
        .map(Some)
        .ok_or_else(|| serde::de::Error::custom("hook tool must not be null"))
}

/// Parsed content of settings.yaml.
#[derive(Debug, Clone, Default)]
pub struct Config {
    default_model: Option<String>,
    tui_model: Option<String>,
    exact_stage_models: HashMap<String, String>,
    prefix_stage_models: HashMap<String, String>,
    profile_exact_stage_models: HashMap<String, String>,
    profile_prefix_stage_models: HashMap<String, String>,
    default_task_models: Option<IndexMap<String, String>>,
    model_profiles: IndexMap<String, ModelProfile>,
    skill_overrides: IndexMap<String, SkillOverride>,
    hooks: Hooks,
    path_overrides: PathOverrides,
    limits: RunLimits,
    chat_done_nudge: bool,
    chat_compaction_threshold_tokens: Option<NonZeroU64>,
    scratchpad: ScratchpadConfig,
}

/// A string newtype that rejects non-string YAML scalars (numbers,
/// booleans, etc.) instead of silently coercing them via `serde_yaml`.
#[derive(Debug, Clone)]
pub(crate) struct StrictString(pub(crate) String);

impl<'de> Deserialize<'de> for StrictString {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = StrictString;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a string")
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<StrictString, E> {
                Ok(StrictString(v.to_owned()))
            }

            fn visit_string<E: serde::de::Error>(self, v: String) -> Result<StrictString, E> {
                Ok(StrictString(v))
            }

            fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<StrictString, E> {
                Err(serde::de::Error::invalid_type(
                    serde::de::Unexpected::Bool(v),
                    &self,
                ))
            }

            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<StrictString, E> {
                Err(serde::de::Error::invalid_type(
                    serde::de::Unexpected::Signed(v),
                    &self,
                ))
            }

            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<StrictString, E> {
                Err(serde::de::Error::invalid_type(
                    serde::de::Unexpected::Unsigned(v),
                    &self,
                ))
            }

            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<StrictString, E> {
                Err(serde::de::Error::invalid_type(
                    serde::de::Unexpected::Float(v),
                    &self,
                ))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

impl Serialize for StrictString {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "kebab-case")]
struct ScratchpadConfig {
    clear_after_chat_turn: bool,
    clear_after_pipeline_stage: bool,
}

impl Default for ScratchpadConfig {
    fn default() -> Self {
        Self {
            clear_after_chat_turn: false,
            clear_after_pipeline_stage: true,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct ScratchpadSection {
    clear_after_chat_turn: Option<bool>,
    clear_after_pipeline_stage: Option<bool>,
}

/// The `done-nudge` section of settings.yaml.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DoneNudgeSection {
    pipeline: Option<bool>,
    chat: Option<bool>,
}

/// The `compaction` section of settings.yaml.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CompactionSection {
    /// Headless (pipeline) soft trigger in tokens.
    #[serde(rename = "threshold-tokens", default)]
    threshold_tokens: Option<u64>,
    /// Session chat and its descendants; defaults to 150000 tokens, or 0 to disable.
    #[serde(rename = "chat-threshold-tokens", default)]
    chat_threshold_tokens: Option<u64>,
}

/// User settings contain both run settings and daemon settings.
#[derive(Debug, Clone, Default)]
struct ConfigFile {
    project: ProjectConfigFile,
    daemon: DaemonConfigFile,
}

// Declare each key once, while retaining direct serde deserialization for
// user settings so diagnostics keep their field context and YAML locations.
macro_rules! settings_schemas {
    (
        project {
            $( $(#[$project_attr:meta])* $project:ident: $project_type:ty, )*
        }
        daemon {
            $( $(#[$daemon_attr:meta])* $daemon:ident: $daemon_type:ty, )*
        }
    ) => {
        #[derive(Debug, Clone, Default, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct ProjectConfigFile {
            #[serde(default, deserialize_with = "deserialize_project_identifier")]
            project: Option<String>,
            $( $(#[$project_attr])* $project: $project_type, )*
        }

        #[derive(Debug, Clone, Default, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct DaemonConfigFile {
            $( $(#[$daemon_attr])* $daemon: $daemon_type, )*
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct UserConfigFile {
            $( $(#[$project_attr])* $project: $project_type, )*
            $( $(#[$daemon_attr])* $daemon: $daemon_type, )*
        }

        impl<'de> Deserialize<'de> for ConfigFile {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let user = UserConfigFile::deserialize(deserializer)?;
                Ok(Self {
                    project: ProjectConfigFile {
                        project: None,
                        $( $project: user.$project, )*
                    },
                    daemon: DaemonConfigFile {
                        $( $daemon: user.$daemon, )*
                    },
                })
            }
        }
    };
}

settings_schemas! {
    project {
        #[serde(rename = "model")]
        model: Option<StrictString>,
        #[serde(rename = "tui-model")]
        tui_model: Option<StrictString>,
        #[serde(rename = "model-by-stage")]
        model_by_stage: Option<IndexMap<String, StrictString>>,
        #[serde(rename = "task-models")]
        task_models: Option<IndexMap<String, StrictString>>,
        #[serde(rename = "model-profiles")]
        model_profiles: Option<IndexMap<String, ProfileFile>>,
        #[serde(rename = "skill-overrides")]
        skill_overrides: Option<IndexMap<String, SkillOverride>>,
        #[serde(rename = "max-tool-output-bytes", default)]
        max_tool_output_bytes: Option<u64>,
        #[serde(default)]
        compaction: Option<CompactionSection>,
        #[serde(rename = "done-nudge", default)]
        done_nudge: Option<DoneNudgeSection>,
        #[serde(default)]
        scratchpad: Option<ScratchpadSection>,
        #[serde(rename = "max-prompt-bytes", default)]
        max_prompt_bytes: Option<u64>,
        #[serde(default)]
        hooks: Hooks,
        backoff: Option<BackoffSection>,
        landscape: Option<LandscapeSection>,
        read: Option<ReadSection>,
    }
    daemon {
        paths: Option<PathsSection>,
    }
}

fn deserialize_project_identifier<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    let project = StrictString::deserialize(deserializer)?.0;
    if project.is_empty()
        || !project.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
    {
        return Err(serde::de::Error::custom(format!(
            "invalid project identifier {project:?}: expected one or more ASCII lowercase letters, digits, '-' or '_'"
        )));
    }
    Ok(Some(project))
}

fn merge_settings_map<T>(
    base: &mut Option<IndexMap<String, T>>,
    project: Option<IndexMap<String, T>>,
) {
    if let Some(project) = project {
        base.get_or_insert_with(IndexMap::new).extend(project);
    }
}

impl ProjectConfigFile {
    fn normalize_task_models(&mut self) -> Result<(), ConfigError> {
        normalize_task_models_keys(&mut self.task_models)?;
        if let Some(profiles) = self.model_profiles.as_mut() {
            for profile in profiles.values_mut() {
                normalize_task_models_keys(&mut profile.task_models)?;
            }
        }
        Ok(())
    }

    fn merge_project(&mut self, project: ProjectConfigFile) {
        self.model = project
            .model
            .filter(|s| !s.0.is_empty())
            .or(self.model.take());
        self.tui_model = project
            .tui_model
            .filter(|s| !s.0.is_empty())
            .or(self.tui_model.take());
        self.max_tool_output_bytes = project.max_tool_output_bytes.or(self.max_tool_output_bytes);
        self.max_prompt_bytes = project.max_prompt_bytes.or(self.max_prompt_bytes);
        merge_settings_map(&mut self.model_by_stage, project.model_by_stage);
        merge_settings_map(&mut self.task_models, project.task_models);
        merge_settings_map(&mut self.skill_overrides, project.skill_overrides);
        self.hooks.pre_tool_use.extend(project.hooks.pre_tool_use);
        self.hooks.post_tool_use.extend(project.hooks.post_tool_use);
        self.hooks.stop.extend(project.hooks.stop);
        // Profiles are replaced as complete entries, never inherited field by field.
        merge_settings_map(&mut self.model_profiles, project.model_profiles);
        if let Some(mut section) = project.backoff {
            if let Some(base) = self.backoff.take() {
                section.turn_retry = section.turn_retry.or(base.turn_retry);
                section.timeout_retry = section.timeout_retry.or(base.timeout_retry);
            }
            self.backoff = Some(section);
        }
        if let Some(mut section) = project.scratchpad {
            if let Some(base) = self.scratchpad.take() {
                section.clear_after_chat_turn =
                    section.clear_after_chat_turn.or(base.clear_after_chat_turn);
                section.clear_after_pipeline_stage = section
                    .clear_after_pipeline_stage
                    .or(base.clear_after_pipeline_stage);
            }
            self.scratchpad = Some(section);
        }
        if let Some(mut section) = project.done_nudge {
            if let Some(base) = self.done_nudge.take() {
                section.pipeline = section.pipeline.or(base.pipeline);
                section.chat = section.chat.or(base.chat);
            }
            self.done_nudge = Some(section);
        }
        if let Some(mut section) = project.compaction {
            if let Some(base) = self.compaction.take() {
                section.threshold_tokens = section.threshold_tokens.or(base.threshold_tokens);
                section.chat_threshold_tokens =
                    section.chat_threshold_tokens.or(base.chat_threshold_tokens);
            }
            self.compaction = Some(section);
        }
        if let Some(mut section) = project.read {
            if let Some(base) = self.read.take() {
                section.max_tokens = section.max_tokens.or(base.max_tokens);
            }
            self.read = Some(section);
        }
        if let Some(mut section) = project.landscape {
            if let Some(base) = self.landscape.take() {
                section.max_tool_tokens = section.max_tool_tokens.or(base.max_tool_tokens);
            }
            self.landscape = Some(section);
        }
    }
}

/// The `backoff` section of settings.yaml.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BackoffSection {
    #[serde(rename = "turn-retry", default)]
    turn_retry: Option<Vec<f64>>,
    #[serde(rename = "timeout-retry", default)]
    timeout_retry: Option<Vec<f64>>,
}

/// The `read` section of settings.yaml.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct ReadSection {
    max_tokens: Option<NonZeroU64>,
}

/// The `landscape` section of settings.yaml.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LandscapeSection {
    #[serde(rename = "max-tool-tokens", default)]
    max_tool_tokens: Option<u64>,
}

/// A single `model-profiles` entry as it appears in `settings.yaml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileFile {
    model: Option<StrictString>,
    #[serde(rename = "task-models", default)]
    task_models: Option<IndexMap<String, StrictString>>,
    #[serde(rename = "model-by-stage", default)]
    model_by_stage: Option<IndexMap<String, StrictString>>,
}

fn validate_backoff_schedule(name: &str, schedule: Vec<f64>) -> Result<Vec<f64>, ConfigError> {
    if schedule.is_empty() {
        return Err(ConfigError::Backoff(format!(
            "backoff.{name} must contain at least one delay"
        )));
    }
    for delay in &schedule {
        if !delay.is_finite() || *delay <= 0.0 {
            return Err(ConfigError::Backoff(format!(
                "backoff.{name} entries must be positive finite delays in seconds, got {delay:?}"
            )));
        }
        if std::time::Duration::try_from_secs_f64(*delay).is_err() {
            return Err(ConfigError::Backoff(format!(
                "backoff.{name} entry {delay:?} is outside the representable Duration range"
            )));
        }
    }
    Ok(schedule)
}

impl BackoffConfig {
    fn from_section(section: BackoffSection) -> Result<Self, ConfigError> {
        let default = Self::default();
        Ok(Self {
            turn_retry: match section.turn_retry {
                Some(schedule) => validate_backoff_schedule("turn-retry", schedule)?,
                None => default.turn_retry,
            },
            timeout_retry: match section.timeout_retry {
                Some(schedule) => validate_backoff_schedule("timeout-retry", schedule)?,
                None => default.timeout_retry,
            },
        })
    }
}

impl Config {
    /// Load from `user_config_root(None) / "settings.yaml"`.
    /// Returns `Config::default()` if the file doesn't exist.
    pub fn load() -> Result<Self, ConfigError> {
        let path = resolve_user_config_root(None).join("settings.yaml");
        Self::from_file(Self::load_user_file(&path)?).map_err(|error| error.at_path(&path))
    }

    fn load_user_file(path: &Path) -> Result<ConfigFile, ConfigError> {
        match parse_yaml_config(path) {
            Ok(mut file) => {
                file.project
                    .normalize_task_models()
                    .map_err(|error| error.at_path(path))?;
                Ok(file)
            }
            Err(ConfigError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                Ok(ConfigFile::default())
            }
            Err(error) => Err(error.at_path(path)),
        }
    }

    /// Load user settings and then the selected overlay's `settings.yaml`.
    /// Project settings cannot redirect paths. Missing project settings are optional.
    pub fn load_for_overlay(overlay: &Path) -> Result<Self, ConfigError> {
        let user_path = resolve_user_config_root(None).join("settings.yaml");
        let mut file = Self::load_user_file(&user_path)?;
        let user = Self::from_file(file.clone()).map_err(|error| error.at_path(&user_path))?;
        let project_path = overlay.join("settings.yaml");
        let content = match std::fs::read_to_string(&project_path) {
            Ok(content) => content,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(user);
            }
            Err(error) => return Err(ConfigError::Io(error).at_path(&project_path)),
        };
        let value: serde_yaml::Value = serde_yaml::from_str(&content)
            .map_err(|error| ConfigError::Yaml(error).at_path(&project_path))?;
        if value
            .as_mapping()
            .is_some_and(|map| map.contains_key("paths"))
        {
            return Err(ConfigError::ProjectDaemonKey {
                path: project_path,
                user_path,
            });
        }
        let mut project: ProjectConfigFile = serde_yaml::from_value(value)
            .map_err(|error| ConfigError::Yaml(error).at_path(&project_path))?;
        project
            .normalize_task_models()
            .map_err(|error| error.at_path(&project_path))?;
        file.project.merge_project(project);
        Self::from_file(file).map_err(|error| error.at_path(&project_path))
    }

    fn from_file(file: ConfigFile) -> Result<Self, ConfigError> {
        let cfg_file = file.project;
        let default_model = cfg_file
            .model
            .map(|s| s.0)
            .filter(|s| !s.is_empty())
            .or_else(env_default_model);

        let tui_model = cfg_file.tui_model.map(|s| s.0).filter(|s| !s.is_empty());

        let stage_models_raw: Option<IndexMap<String, String>> = cfg_file
            .model_by_stage
            .map(|m| m.into_iter().map(|(k, v)| (k, v.0)).collect());

        let task_models: Option<IndexMap<String, String>> = cfg_file
            .task_models
            .map(|m| m.into_iter().map(|(k, v)| (k, v.0)).collect());

        // Profiles are flat: a model-by-stage value
        // that names another profile is a load-time error.
        if let Some(profiles) = cfg_file.model_profiles.as_ref() {
            for (name, profile) in profiles {
                if let Some(stage_models) = profile.model_by_stage.as_ref() {
                    for value in stage_models.values() {
                        if value.0.strip_prefix("profile/").is_some() {
                            return Err(ConfigError::Profile(format!(
                                "model-by-stage in model profile {name:?} may not use \
                                 profile/ references"
                            )));
                        }
                    }
                }
            }
        }

        let model_profiles: IndexMap<String, ModelProfile> = cfg_file
            .model_profiles
            .unwrap_or_default()
            .into_iter()
            .map(|(name, profile)| {
                let task_models = profile
                    .task_models
                    .map(|m| m.into_iter().map(|(k, v)| (k, v.0)).collect());
                let model_by_stage = profile
                    .model_by_stage
                    .map(|m| m.into_iter().map(|(k, v)| (k, v.0)).collect());
                (
                    name,
                    ModelProfile {
                        model: profile.model.map(|s| s.0).unwrap_or_default(),
                        task_models,
                        model_by_stage,
                    },
                )
            })
            .collect();

        // Resolve profile references in stage model specifiers.
        let stage_models: Option<IndexMap<String, String>> = match stage_models_raw {
            Some(map) => {
                let resolved: Result<IndexMap<String, String>, String> = map
                    .into_iter()
                    .map(|(k, v)| {
                        let resolved = if let Some(name) = profile_name(&v) {
                            let profile = model_profiles.get(name).ok_or_else(|| {
                                format!("unknown model profile {name:?} in model-by-stage")
                            })?;
                            if profile.model.trim().is_empty() {
                                return Err(format!("model profile {name:?} has no model"));
                            }
                            profile.model.clone()
                        } else {
                            v
                        };
                        Ok((k, resolved))
                    })
                    .collect();
                Some(resolved.map_err(ConfigError::Profile)?)
            }
            None => None,
        };
        let (exact_stage_models, prefix_stage_models) = parse_stage_models(stage_models.as_ref());

        // The effective settings model may select a profile. When it
        // does, that profile's model-by-stage map becomes a separate
        // profile-scoped stage-model layer. Values are concrete specs and are
        // deliberately not resolved through the profile table.
        let (profile_exact_stage_models, profile_prefix_stage_models) = {
            let selected_profile = default_model
                .as_deref()
                .and_then(profile_name)
                .and_then(|name| model_profiles.get(name));
            match selected_profile.and_then(|profile| profile.model_by_stage.as_ref()) {
                Some(map) => parse_stage_models(Some(map)),
                None => (HashMap::new(), HashMap::new()),
            }
        };

        let path_overrides = file
            .daemon
            .paths
            .map(PathOverrides::from)
            .unwrap_or_default();

        let backoff = match cfg_file.backoff {
            Some(section) => BackoffConfig::from_section(section)?,
            None => BackoffConfig::default(),
        };

        let max_tool_output_bytes = cfg_file
            .max_tool_output_bytes
            .or_else(|| {
                std::env::var("GREMLINS_MAX_TOOL_OUTPUT_BYTES")
                    .ok()
                    .and_then(|v| v.parse().ok())
            })
            .unwrap_or(DEFAULT_MAX_TOOL_OUTPUT_BYTES);

        let done_nudge = cfg_file.done_nudge.as_ref();
        let pipeline_done_nudge = done_nudge
            .and_then(|section| section.pipeline)
            .unwrap_or(true);
        let chat_done_nudge = done_nudge.and_then(|section| section.chat).unwrap_or(false);

        let chat_compaction_threshold_tokens = NonZeroU64::new(
            cfg_file
                .compaction
                .as_ref()
                .and_then(|section| section.chat_threshold_tokens)
                .unwrap_or(DEFAULT_COMPACTION_THRESHOLD_TOKENS),
        );

        let configured_compaction_threshold = NonZeroU64::new(
            cfg_file
                .compaction
                .as_ref()
                .and_then(|section| section.threshold_tokens)
                .unwrap_or(DEFAULT_COMPACTION_THRESHOLD_TOKENS),
        );
        // Pipeline compaction is the exception: the environment overrides settings.yaml.
        let compaction_threshold_tokens = std::env::var("GREMLINS_COMPACTION_THRESHOLD_TOKENS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map_or(configured_compaction_threshold, NonZeroU64::new);

        let max_prompt_bytes = cfg_file
            .max_prompt_bytes
            .or_else(|| {
                std::env::var("GREMLINS_MAX_PROMPT_BYTES")
                    .ok()
                    .and_then(|v| v.parse().ok())
            })
            .unwrap_or(DEFAULT_MAX_PROMPT_BYTES);

        // max-landscape-tool-tokens: settings.yaml > env var, with no default.
        let max_landscape_tool_tokens = cfg_file
            .landscape
            .as_ref()
            .and_then(|l| l.max_tool_tokens)
            .or_else(|| {
                std::env::var("GREMLINS_MAX_LANDSCAPE_TOOL_TOKENS")
                    .ok()
                    .and_then(|v| v.parse().ok())
            });

        let section = cfg_file.scratchpad.unwrap_or_default();
        let defaults = ScratchpadConfig::default();
        let scratchpad = ScratchpadConfig {
            clear_after_chat_turn: section
                .clear_after_chat_turn
                .unwrap_or(defaults.clear_after_chat_turn),
            clear_after_pipeline_stage: section
                .clear_after_pipeline_stage
                .unwrap_or(defaults.clear_after_pipeline_stage),
        };

        Ok(Config {
            scratchpad,
            chat_compaction_threshold_tokens,
            chat_done_nudge,
            default_model,
            tui_model,
            exact_stage_models,
            prefix_stage_models,
            profile_exact_stage_models,
            profile_prefix_stage_models,
            default_task_models: task_models,
            model_profiles,
            skill_overrides: cfg_file.skill_overrides.unwrap_or_default(),
            hooks: cfg_file.hooks,
            path_overrides,
            limits: RunLimits {
                done_nudge: pipeline_done_nudge,
                max_tool_output_bytes,
                compaction_threshold_tokens,
                max_prompt_bytes,
                max_landscape_tool_tokens,
                max_read_tokens: cfg_file
                    .read
                    .and_then(|section| section.max_tokens)
                    .unwrap_or(DEFAULT_MAX_READ_TOKENS),
                turn_retry_backoff: backoff.turn_retry,
                timeout_retry_backoff: backoff.timeout_retry,
            },
        })
    }

    /// Effective hooks, ordered user first and project second within each event.
    pub(crate) fn hooks(&self) -> &Hooks {
        &self.hooks
    }

    /// Returns the `model-by-stage` map for a named profile, if it exists.
    pub fn model_by_stage_for_profile(&self, name: &str) -> Option<&IndexMap<String, String>> {
        self.model_profiles.get(name)?.model_by_stage.as_ref()
    }

    pub fn default_model(&self) -> Option<&str> {
        self.default_model.as_deref()
    }

    /// The raw `tui-model` value from settings.yaml, without env fallback.
    pub fn tui_model(&self) -> Option<&str> {
        self.tui_model.as_deref()
    }

    /// The raw settings `task-models` map, in declaration order.
    ///
    /// Used by stage-level `task-models` merging at pipeline-load time: a
    /// stage map starts from this and adds its own entries.
    pub fn default_task_models(&self) -> Option<&IndexMap<String, String>> {
        self.default_task_models.as_ref()
    }

    /// The flat model-profile lookup table.
    pub fn model_profiles(&self) -> &IndexMap<String, ModelProfile> {
        &self.model_profiles
    }

    /// Per-skill overrides, in declaration order.
    pub fn skill_overrides(&self) -> &IndexMap<String, SkillOverride> {
        &self.skill_overrides
    }

    pub(crate) fn clear_scratchpad_after_chat_turn(&self) -> bool {
        self.scratchpad.clear_after_chat_turn
    }

    pub(crate) fn clear_scratchpad_after_pipeline_stage(&self) -> bool {
        self.scratchpad.clear_after_pipeline_stage
    }

    pub fn path_overrides(&self) -> &PathOverrides {
        &self.path_overrides
    }

    pub(crate) fn chat_done_nudge(&self) -> bool {
        self.chat_done_nudge
    }

    pub(crate) fn chat_compaction_threshold_tokens(&self) -> Option<NonZeroU64> {
        self.chat_compaction_threshold_tokens
    }

    pub(crate) fn limits(&self) -> &RunLimits {
        &self.limits
    }
}

// ---------------------------------------------------------------------------
// Stage model parsing
// ---------------------------------------------------------------------------

/// Stage-name → model rules from settings, in precedence order: the selected
/// profile's `model-by-stage`, then settings `model-by-stage`.
pub struct StageModels {
    layers: Vec<(HashMap<String, String>, HashMap<String, String>)>,
}

impl StageModels {
    /// The first layer's exact match for `stage`, else its longest prefix match.
    pub fn lookup(&self, stage: &str) -> Option<&str> {
        self.layers.iter().find_map(|(exact, prefix)| {
            exact
                .get(stage)
                .or_else(|| {
                    prefix
                        .iter()
                        .filter(|(key, _)| stage.starts_with(key.as_str()))
                        .max_by_key(|(key, _)| key.len())
                        .map(|(_, value)| value)
                })
                .map(String::as_str)
        })
    }
}

impl Config {
    /// The stage rules for a launch; a `profile/<name>` launch model adds that
    /// profile's `model-by-stage` over the default profile's.
    pub fn stage_models(&self, launch_model: Option<&str>) -> StageModels {
        let (mut profile_exact, mut profile_prefix) = (
            self.profile_exact_stage_models.clone(),
            self.profile_prefix_stage_models.clone(),
        );
        if let Some(map) = launch_model
            .and_then(profile_name)
            .and_then(|name| self.model_by_stage_for_profile(name))
        {
            let (exact, prefix) = parse_stage_models(Some(map));
            profile_exact.extend(exact);
            profile_prefix.extend(prefix);
        }
        StageModels {
            layers: vec![
                (profile_exact, profile_prefix),
                (
                    self.exact_stage_models.clone(),
                    self.prefix_stage_models.clone(),
                ),
            ],
        }
    }
}

pub(crate) fn parse_stage_models(
    map: Option<&IndexMap<String, String>>,
) -> (HashMap<String, String>, HashMap<String, String>) {
    let Some(obj) = map else {
        return (HashMap::new(), HashMap::new());
    };

    let mut exact = HashMap::new();
    let mut prefix = HashMap::new();

    for (key, val_str) in obj {
        if let Some(p) = key.strip_suffix('*') {
            if p.is_empty() {
                warn!(
                    "config key {:?} in model-by-stage produces an empty prefix, \
                     which would match every stage — skipping",
                    key
                );
                continue;
            }
            prefix.insert(p.to_string(), val_str.clone());
        } else {
            exact.insert(key.clone(), val_str.clone());
        }
    }

    (exact, prefix)
}

/// Parse an already-resolved stage-level `task-models` map into the keyed
/// lookup form used by task runners. Keys are built-in kinds or exact names,
/// matching load-time validation.
pub(crate) fn parse_task_models_map(
    map: Option<&IndexMap<String, String>>,
) -> Result<HashMap<TaskModelKey, String>, ConfigError> {
    let Some(obj) = map else {
        return Ok(HashMap::new());
    };

    let mut by_kind = HashMap::new();
    for (key, val_str) in obj {
        let kind = TaskKind::parse_configurable(key).map_err(ConfigError::TaskModels)?;
        by_kind.insert(kind, val_str.clone());
    }
    Ok(by_kind)
}

fn normalize_task_models_keys(
    map: &mut Option<IndexMap<String, StrictString>>,
) -> Result<(), ConfigError> {
    if let Some(map) = map {
        for (key, value) in std::mem::take(map) {
            let kind = TaskKind::parse_configurable(&key).map_err(ConfigError::TaskModels)?;
            map.insert(kind.to_string(), value);
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// YAML parsing
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Yaml(#[from] serde_yaml::Error),
    #[error("profile error: {0}")]
    Profile(String),
    #[error("task-models error: {0}")]
    TaskModels(String),
    #[error("backoff error: {0}")]
    Backoff(String),
    #[error("{}: `paths` configures the daemon and can't be set per project. Set it in {}.", path.display(), user_path.display())]
    ProjectDaemonKey { path: PathBuf, user_path: PathBuf },
    #[error("{}: {source}", path.display())]
    Path {
        path: PathBuf,
        #[source]
        source: Box<ConfigError>,
    },
}

impl ConfigError {
    fn at_path(self, path: &Path) -> Self {
        Self::Path {
            path: path.to_path_buf(),
            source: Box::new(self),
        }
    }
}

fn parse_yaml_config(path: &Path) -> Result<ConfigFile, ConfigError> {
    let content = std::fs::read_to_string(path)?;
    let cfg: ConfigFile = serde_yaml::from_str(&content)?;
    Ok(cfg)
}

// ---------------------------------------------------------------------------
// Process-global singleton
// ---------------------------------------------------------------------------

static GLOBAL_CONFIG: Mutex<Option<Arc<Config>>> = Mutex::new(None);

pub fn init_global() -> Result<Arc<Config>, ConfigError> {
    let cfg = Arc::new(Config::load()?);
    *GLOBAL_CONFIG.lock().unwrap() = Some(cfg.clone());
    Ok(cfg)
}

pub(crate) fn get_global() -> Option<Arc<Config>> {
    GLOBAL_CONFIG.lock().unwrap().clone()
}

/// Get the global config, loading lazily on first access.
pub fn global_config() -> Result<Arc<Config>, ConfigError> {
    let mut guard = GLOBAL_CONFIG.lock().unwrap();
    if let Some(ref cfg) = *guard {
        return Ok(cfg.clone());
    }
    let cfg = Arc::new(Config::load()?);
    *guard = Some(cfg.clone());
    Ok(cfg)
}

#[cfg(any(test, feature = "config-test-support"))]
pub fn clear_global() {
    *GLOBAL_CONFIG.lock().unwrap() = None;
}

// ---------------------------------------------------------------------------
// Env-var helpers
// ---------------------------------------------------------------------------

fn env_default_model() -> Option<String> {
    std::env::var("GREMLINS_DEFAULT_MODEL")
        .ok()
        .filter(|s| !s.is_empty())
}

// ---------------------------------------------------------------------------
// TUI model override (gremlins-managed tui.json)
// ---------------------------------------------------------------------------

fn tui_model_override_path() -> PathBuf {
    resolve_user_config_root(None).join("tui.json")
}

/// Per-project choices in `tui.json`, written by the supervisor's `/model` op.
/// Each model may be a concrete spec or a `profile/<name>` reference.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TuiModelOverrideFile {
    projects: HashMap<String, String>,
}

fn tui_model_project_key(project_root: &Path) -> String {
    project_root
        .canonicalize()
        .unwrap_or_else(|_| project_root.to_path_buf())
        .to_string_lossy()
        .into_owned()
}

static TUI_MODEL_OVERRIDE_LOCK: Mutex<()> = Mutex::new(());

/// Read the project's gremlins-managed TUI model choice, if one exists.
///
/// A missing, unparsable, or non-UTF-8 `tui.json` is treated as "no
/// override" (logged, never fatal to chat). A present-but-unreadable file is
/// surfaced as an error so callers do not silently fall through to a
/// different model.
pub(crate) fn load_tui_model_override(project_root: &Path) -> Result<Option<String>, String> {
    let mut file = read_tui_model_overrides()?;
    match file.projects.remove(&tui_model_project_key(project_root)) {
        Some(model) if model.trim().is_empty() => {
            log::warn!(
                "tui model override in {} is empty; ignoring",
                tui_model_override_path().display()
            );
            Ok(None)
        }
        model => Ok(model),
    }
}

fn read_tui_model_overrides() -> Result<TuiModelOverrideFile, String> {
    match read_tui_model_override_file() {
        Ok(file) => Ok(file),
        Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
            log::warn!(
                "ignoring unparsable tui model override at {}: {error}",
                tui_model_override_path().display()
            );
            Ok(TuiModelOverrideFile::default())
        }
        Err(error) => Err(tui_model_read_error(error)),
    }
}

fn tui_model_read_error(error: std::io::Error) -> String {
    format!(
        "failed to read tui model override {}: {error}",
        tui_model_override_path().display()
    )
}

fn read_tui_model_override_file() -> std::io::Result<TuiModelOverrideFile> {
    let path = tui_model_override_path();
    let content = match std::fs::read_to_string(&path) {
        Ok(content) => content,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(TuiModelOverrideFile::default())
        }
        Err(e) => return Err(e),
    };
    serde_json::from_str(&content)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))
}

/// Atomically persist a model spec or profile reference to `tui.json`.
///
/// The daemon resolves and validates a spec before calling this, but preserves
/// profile references so their task-model defaults remain available.
pub(crate) fn write_tui_model_override(project_root: &Path, spec: &str) -> Result<(), String> {
    let _guard = TUI_MODEL_OVERRIDE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut file = read_tui_model_override_file().map_err(tui_model_read_error)?;
    file.projects
        .insert(tui_model_project_key(project_root), spec.to_string());
    install_tui_model_overrides(&file)
}

fn install_tui_model_overrides(file: &TuiModelOverrideFile) -> Result<(), String> {
    let path = tui_model_override_path();
    let dir = path
        .parent()
        .ok_or_else(|| format!("invalid tui model override path {}", path.display()))?;
    std::fs::create_dir_all(dir)
        .map_err(|e| format!("failed to create config dir {}: {e}", dir.display()))?;

    let data = serde_json::to_vec_pretty(file)
        .map_err(|e| format!("failed to encode tui model override: {e}"))?;
    let tmp = dir.join("tui.json.tmp");
    std::fs::write(&tmp, data).map_err(|e| {
        format!(
            "failed to write temporary tui model override {}: {e}",
            tmp.display()
        )
    })?;
    if let Err(e) = std::fs::rename(&tmp, &path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!(
            "failed to install tui model override {}: {e}",
            path.display()
        ));
    }
    Ok(())
}

/// Atomically remove only this project's choice, if present.
/// A project without an entry leaves the file untouched.
pub(crate) fn clear_tui_model_override(project_root: &Path) -> Result<(), String> {
    let _guard = TUI_MODEL_OVERRIDE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut file = read_tui_model_override_file().map_err(tui_model_read_error)?;
    if file
        .projects
        .remove(&tui_model_project_key(project_root))
        .is_none()
    {
        return Ok(());
    }
    install_tui_model_overrides(&file)
}

/// Which settings layer produced the effective TUI chat model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TuiModelLayer {
    Override,
    TuiModel,
    Model,
}

impl TuiModelLayer {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Override => "tui.json",
            Self::TuiModel => "tui-model",
            Self::Model => "model",
        }
    }
}

pub(crate) type TuiChatModel = (
    TuiModelLayer,
    String,
    Option<IndexMap<String, String>>,
    Option<String>,
);

/// Resolve the model used by the TUI chat and by `/model`.
///
/// Precedence is `tui.json` → `tui-model` (settings.yaml) → `model`
/// (settings.yaml), with each chosen value run through profile resolution.
/// Empty strings are filtered on load for both settings keys and here for the
/// override. This function deliberately does **not** mutate
/// [`Config::default_model`]. Returns the layer, concrete model, effective
/// task-model map, and profile name from the same selected spec. Profile task
/// entries override global defaults at every layer.
pub(crate) fn resolve_tui_chat_model(
    config: &Config,
    project_root: &Path,
) -> Result<Option<TuiChatModel>, String> {
    let override_spec = load_tui_model_override(project_root)?;
    let layers = [
        (TuiModelLayer::Override, override_spec),
        (
            TuiModelLayer::TuiModel,
            config.tui_model().map(String::from),
        ),
        (
            TuiModelLayer::Model,
            config.default_model().map(String::from),
        ),
    ];
    for (source, spec) in layers {
        let Some(spec) = spec else {
            continue;
        };
        if spec.trim().is_empty() {
            continue;
        }
        return resolve_tui_model_spec(source, &spec, config).map(Some);
    }
    Ok(None)
}

/// Resolve a candidate TUI selection without reading or changing the persisted override.
pub(crate) fn resolve_tui_model_spec(
    source: TuiModelLayer,
    spec: &str,
    config: &Config,
) -> Result<TuiChatModel, String> {
    let resolved = resolve_model_reference(spec, config)?;
    let profile = profile_name(spec);
    let profile_tasks = profile
        .and_then(|name| config.model_profiles().get(name))
        .and_then(|profile| profile.task_models.as_ref());
    let task_models = merge_task_models(profile_tasks, config.default_task_models(), config)?;
    Ok((source, resolved, task_models, profile.map(String::from)))
}

/// Return the suffix of a `profile/` model reference, or `None`.
pub fn profile_name(spec: &str) -> Option<&str> {
    spec.strip_prefix("profile/")
}

/// Resolve a model reference through the flat `model-profiles` table.
///
/// Strings starting with `profile/` are profile lookups; everything else is
/// already a `provider/model[?k=v,...]` spec and passes through unchanged. An
/// unknown profile is an error.
pub fn resolve_model_reference(spec: &str, config: &Config) -> Result<String, String> {
    let name = match profile_name(spec) {
        Some(name) => name,
        None => return Ok(spec.to_string()),
    };
    let profile = config
        .model_profiles
        .get(name)
        .ok_or_else(|| format!("unknown model profile {name:?}"))?;
    if profile.model.trim().is_empty() {
        return Err(format!("model profile {name:?} has no model"));
    }
    Ok(profile.model.clone())
}

/// Merge a stage-level `task-models` map over the global
/// settings `task-models`, and resolve every value through profiles.
///
/// Stage entries win on key conflict; keys not present at the stage level
/// fall back to the global map.
pub fn merge_task_models(
    stage: Option<&IndexMap<String, String>>,
    global: Option<&IndexMap<String, String>>,
    config: &Config,
) -> Result<Option<IndexMap<String, String>>, String> {
    let mut merged: IndexMap<String, String> = global.cloned().unwrap_or_default();
    if let Some(stage) = stage {
        for (key, value) in stage {
            merged.insert(key.clone(), value.clone());
        }
    }
    if merged.is_empty() {
        return Ok(None);
    }
    let mut resolved = IndexMap::new();
    for (key, value) in &merged {
        resolved.insert(key.clone(), resolve_model_reference(value, config)?);
    }
    Ok(Some(resolved))
}

/// Merge three layers of already-resolved task-model maps at runtime.
///
/// Layer order (later wins on key conflict):
/// 1. Global settings `task-models`
/// 2. Current stage's own `task-models`
/// 3. Enclosing composite stage's effective task-models
///
/// Enclosing (call-site) overrides always take precedence over
/// stage-level task-models.
///
/// Returns `None` when all layers are empty.
pub fn merge_task_models_runtime(
    global: Option<&IndexMap<String, String>>,
    enclosing: Option<&IndexMap<String, String>>,
    stage: Option<&IndexMap<String, String>>,
) -> Option<IndexMap<String, String>> {
    let mut merged: IndexMap<String, String> = IndexMap::new();
    if let Some(g) = global {
        for (k, v) in g {
            merged.insert(k.clone(), v.clone());
        }
    }
    if let Some(s) = stage {
        for (k, v) in s {
            merged.insert(k.clone(), v.clone());
        }
    }
    // Enclosing (call-site / wrapper) overrides always take precedence
    // over stage-level task-models.
    if let Some(e) = enclosing {
        for (k, v) in e {
            merged.insert(k.clone(), v.clone());
        }
    }
    if merged.is_empty() {
        None
    } else {
        Some(merged)
    }
}

fn sandbox_override(subdir: &str) -> Option<PathBuf> {
    std::env::var("GREMLINS_SANDBOX_ROOT")
        .ok()
        .map(|root| PathBuf::from(root).join(subdir))
}

fn project_root_env_override() -> Option<PathBuf> {
    std::env::var("GREMLINS_PROJECT_ROOT")
        .ok()
        .map(PathBuf::from)
}

// ---------------------------------------------------------------------------
// Runtime / behavior env-var accessors
// ---------------------------------------------------------------------------

/// GREMLINS_STREAM_IDLE_TIMEOUT in seconds. Default 600.0.
pub(crate) fn stream_idle_timeout() -> f64 {
    std::env::var("GREMLINS_STREAM_IDLE_TIMEOUT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(600.0)
}

/// GREMLINS_AGENT_MAX_TURNS. Default 1000.
pub(crate) fn max_agent_turns() -> usize {
    std::env::var("GREMLINS_AGENT_MAX_TURNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000)
}

/// GREMLINS_TELEMETRY — "1" or "true" enables per-turn telemetry logging.
pub(crate) fn telemetry_enabled() -> bool {
    std::env::var("GREMLINS_TELEMETRY")
        .map(|v| v == "1" || v.to_lowercase() == "true")
        .unwrap_or(false)
}

/// GREMLINS_ARTIFACT_REMINDER_BUDGET — how many times to nudge when expected
/// artifacts are missing. Default 3.
pub(crate) fn artifact_reminder_budget() -> usize {
    std::env::var("GREMLINS_ARTIFACT_REMINDER_BUDGET")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3)
}

/// GREMLINS_COMPLETION_NUDGE_BUDGET — how many empty-turn nudges to inject
/// before giving up. Default 11.
pub(crate) fn completion_nudge_budget() -> usize {
    std::env::var("GREMLINS_COMPLETION_NUDGE_BUDGET")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(11)
}

/// Default token cap for a Read result: 25 000 tokens.
const DEFAULT_MAX_READ_TOKENS: NonZeroU64 = NonZeroU64::new(25_000).unwrap();

/// Default cap for tool output: 300 000 bytes.
pub(crate) const DEFAULT_MAX_TOOL_OUTPUT_BYTES: u64 = 300_000;

/// Default pipeline and chat compaction threshold: 150 000 tokens.
pub(crate) const DEFAULT_COMPACTION_THRESHOLD_TOKENS: u64 = 150_000;

/// Default ceiling for a serialized prompt: 1.5 MiB.
pub(crate) const DEFAULT_MAX_PROMPT_BYTES: u64 = 1_572_864;

/// HOME directory with platform fallback.
pub(crate) fn home_dir() -> PathBuf {
    std::env::var("HOME")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(dirs::home_dir)
        .unwrap_or_else(|| PathBuf::from("."))
}

// ---------------------------------------------------------------------------
// Internal path resolvers — pure, no global dependency
// ---------------------------------------------------------------------------

pub fn resolve_user_config_root(overrides: Option<&PathOverrides>) -> PathBuf {
    if let Some(sandbox) = sandbox_override("config") {
        return sandbox;
    }
    if let Some(o) = overrides {
        if let Some(ref p) = o.config_root {
            return p.clone();
        }
    }
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".config")
        .join("gremlins")
}

/// Choose the state root without creating it.
fn resolve_state_root_path(overrides: Option<&PathOverrides>) -> PathBuf {
    if let Some(sandbox) = sandbox_override("state") {
        return sandbox;
    }
    if let Some(o) = overrides {
        if let Some(ref p) = o.state_root {
            return p.clone();
        }
    }
    #[cfg(test)]
    panic!("a test resolved the real state root without a Sandbox");
    #[cfg(not(test))]
    dirs::state_dir()
        .or_else(dirs::data_local_dir)
        .or_else(dirs::data_dir)
        .unwrap_or_else(|| PathBuf::from("."))
        .join("gremlins")
}

pub fn resolve_state_root(overrides: Option<&PathOverrides>) -> PathBuf {
    let p = resolve_state_root_path(overrides);
    std::fs::create_dir_all(&p).ok();
    p
}

/// Choose the work root without creating it.
fn resolve_work_root_path(overrides: Option<&PathOverrides>) -> PathBuf {
    if let Some(sandbox) = sandbox_override("work") {
        return sandbox;
    }
    if let Some(o) = overrides {
        if let Some(ref p) = o.work_root {
            return p.clone();
        }
    }
    std::env::temp_dir().join("gremlins")
}

pub fn resolve_work_root(overrides: Option<&PathOverrides>) -> PathBuf {
    let p = resolve_work_root_path(overrides);
    std::fs::create_dir_all(&p).ok();
    p
}

pub fn resolve_project_root(overrides: Option<&PathOverrides>) -> PathBuf {
    if let Some(p) = project_root_env_override() {
        return p;
    }
    if let Some(o) = overrides {
        if let Some(ref p) = o.project_root {
            return p.clone();
        }
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

/// Resolve the project's overlay from `paths.overlay-dir`, defaulting to `.gremlins/`.
fn resolve_project_overlay_dir(overrides: Option<&PathOverrides>, project_root: &Path) -> PathBuf {
    if let Some(o) = overrides {
        if let Some(ref p) = o.overlay_dir {
            return p.clone();
        }
    }
    project_root.join(OVERLAY_DIRNAME)
}

// ---------------------------------------------------------------------------
// Public entry points — use the process-global config's overrides
// ---------------------------------------------------------------------------

pub fn state_root() -> PathBuf {
    let overrides = get_global().map(|c| c.path_overrides().clone());
    resolve_state_root(overrides.as_ref())
}

pub fn work_root() -> PathBuf {
    let overrides = get_global().map(|c| c.path_overrides().clone());
    resolve_work_root(overrides.as_ref())
}

pub fn user_config_root() -> PathBuf {
    // Bootstrap: never consult settings.yaml for config-root during load.
    // Post-bootstrap, honour the override.
    let overrides = get_global().map(|c| c.path_overrides().clone());
    resolve_user_config_root(overrides.as_ref())
}

pub fn project_root() -> PathBuf {
    let overrides = get_global().map(|c| c.path_overrides().clone());
    resolve_project_root(overrides.as_ref())
}

/// Return the default overlay name, not a configured overlay path.
pub(crate) fn overlay_dirname() -> &'static str {
    OVERLAY_DIRNAME
}

/// Read the project's configured identifier, or derive its default without writing settings.
pub fn read_project_identifier(project_root: &Path) -> Result<String, ConfigError> {
    let path = project_overlay_dir(project_root).join("settings.yaml");
    let read = || -> Result<String, ConfigError> {
        let content = match std::fs::read_to_string(&path) {
            Ok(content) => content,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(error) => return Err(error.into()),
        };
        let settings: ProjectConfigFile = serde_yaml::from_str(&content)?;
        Ok(settings
            .project
            .unwrap_or_else(|| default_project_identifier(project_root)))
    };
    read().map_err(|error| error.at_path(&path))
}

/// Resolve the identifier in the owning settings directory, recording its default only when absent.
/// Call this at launch; ordinary settings reads never modify the project.
pub(crate) fn resolve_project_identifier(
    project_root: &Path,
    settings_dir: &Path,
) -> Result<String, ConfigError> {
    let path = settings_dir.join("settings.yaml");
    resolve_project_identifier_at(project_root, &path).map_err(|error| error.at_path(&path))
}

fn resolve_project_identifier_at(project_root: &Path, path: &Path) -> Result<String, ConfigError> {
    use std::io::Write;

    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "settings has no parent")
    })?;
    std::fs::create_dir_all(parent)?;
    let directory = std::fs::File::open(parent)?;
    directory.lock()?;

    let content = match std::fs::read_to_string(path) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error.into()),
    };
    let settings: ProjectConfigFile = serde_yaml::from_str(&content)?;
    if let Some(project) = settings.project {
        return Ok(project);
    }
    let project = default_project_identifier(project_root);
    let updated = insert_project_identifier(&content, &project)?;
    let target = match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => std::fs::canonicalize(path)?,
        Ok(_) => path.to_path_buf(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => path.to_path_buf(),
        Err(error) => return Err(error.into()),
    };
    let target_parent = target.parent().unwrap_or(parent);
    let mut file = tempfile::NamedTempFile::new_in(target_parent)?;
    match std::fs::metadata(&target) {
        Ok(metadata) => file.as_file().set_permissions(metadata.permissions())?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    file.write_all(updated.as_bytes())?;
    file.as_file().sync_all()?;
    file.persist(&target).map_err(|error| error.error)?;
    std::fs::File::open(target_parent)?.sync_all()?;
    directory.sync_all()?;
    Ok(project)
}

fn insert_project_identifier(content: &str, project: &str) -> Result<String, ConfigError> {
    let mut expected: serde_yaml::Value = serde_yaml::from_str(content)?;
    if expected.is_null() {
        expected = serde_yaml::Value::Mapping(Default::default());
    }
    let invalid = || {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "cannot safely insert project identifier into settings",
        )
    };
    expected
        .as_mapping_mut()
        .ok_or_else(invalid)?
        .insert("project".into(), project.into());
    let valid = |candidate: &str| {
        serde_yaml::from_str::<serde_yaml::Value>(candidate).is_ok_and(|value| value == expected)
            && serde_yaml::from_str::<ProjectConfigFile>(candidate)
                .is_ok_and(|settings| settings.project.as_deref() == Some(project))
    };
    let entry = serde_yaml::to_string(&HashMap::from([("project", project)]))?;
    let candidate = insert_block_project(content, &entry);
    if valid(&candidate) {
        return Ok(candidate);
    }
    for (position, _) in content.rmatch_indices('}') {
        for separator in [",", ""] {
            let insertion = format!("{separator} project: '{project}'");
            let mut candidate = content.to_owned();
            candidate.insert_str(position, &insertion);
            if valid(&candidate) {
                return Ok(candidate);
            }
        }
    }
    Err(invalid().into())
}

fn insert_block_project(content: &str, entry: &str) -> String {
    let indentation = content
        .lines()
        .find(|line| {
            let trimmed = line.trim();
            !trimmed.is_empty()
                && !trimmed.starts_with('#')
                && !trimmed.starts_with('%')
                && !trimmed.starts_with("---")
                && !trimmed.starts_with("...")
        })
        .map_or(0, |line| line.len() - line.trim_start_matches(' ').len());
    let mut position = content.len();
    let mut offset = 0;
    for line in content.split_inclusive('\n') {
        if line.strip_prefix("...").is_some_and(|suffix| {
            suffix.is_empty()
                || suffix
                    .starts_with(|character: char| character.is_whitespace() || character == '#')
        }) {
            position = offset;
            break;
        }
        offset += line.len();
    }
    let separator = if position == 0 || content[..position].ends_with('\n') {
        ""
    } else {
        "\n"
    };
    let mut candidate = content.to_owned();
    candidate.insert_str(
        position,
        &format!("{separator}{}{entry}", " ".repeat(indentation)),
    );
    candidate
}

fn default_project_identifier(project_root: &Path) -> String {
    project_root
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .to_lowercase()
        .chars()
        .map(|character| {
            if character.is_ascii_lowercase()
                || character.is_ascii_digit()
                || matches!(character, '-' | '_')
            {
                character
            } else {
                '-'
            }
        })
        .collect()
}

pub fn project_overlay_dir(project_root: &Path) -> PathBuf {
    let overrides = get_global().map(|c| c.path_overrides().clone());
    resolve_project_overlay_dir(overrides.as_ref(), project_root)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    use crate::test_support::{EnvGuard, Sandbox};

    #[test]
    fn project_identifiers_are_resolved_and_recorded_at_launch() {
        let sandbox = Sandbox::new();
        let long_basename = "Ab".repeat(30);
        let long_project = "ab".repeat(30);
        let long_setting = format!("project: {long_project}\n");
        for (basename, initial, expected) in [
            ("Missing", None, Some("missing")),
            (
                "My.Project!",
                Some("# retain this comment\nmodel: test:model"),
                Some("my-project-"),
            ),
            (
                "Configured",
                Some("project: chosen_name-2\n"),
                Some("chosen_name-2"),
            ),
            ("Invalid", Some("project: Foo\n"), None),
            (
                "LongConfigured",
                Some(long_setting.as_str()),
                Some(long_project.as_str()),
            ),
            (
                "Flow",
                Some("{model: 'test:model',} # retain\n"),
                Some("flow"),
            ),
            (
                "Terminated",
                Some("---\n  model: test:model\n...\n# retain trailing text\n"),
                Some("terminated"),
            ),
            (long_basename.as_str(), None, Some(long_project.as_str())),
        ] {
            let root = sandbox.path().join(basename);
            let path = project_overlay_dir(&root).join("settings.yaml");
            if let Some(initial) = initial {
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(&path, initial).unwrap();
            }
            let before = fs::read_to_string(&path).ok();
            let read_only = read_project_identifier(&root);
            assert_eq!(fs::read_to_string(&path).ok(), before);
            if let Some(expected) = expected {
                assert_eq!(read_only.unwrap(), expected);
            } else {
                assert!(read_only.is_err());
            }
            let result = resolve_project_identifier(&root, path.parent().unwrap());
            let Some(expected) = expected else {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains(&path.display().to_string()));
                assert_eq!(fs::read_to_string(&path).unwrap(), initial.unwrap());
                continue;
            };
            assert_eq!(result.unwrap(), expected);
            let content = fs::read_to_string(&path).unwrap();
            if let Some(initial) = initial {
                let prefix = initial
                    .bytes()
                    .zip(content.bytes())
                    .take_while(|(left, right)| left == right)
                    .count();
                let inserted = content.len() - initial.len();
                let mut recovered = content.clone();
                recovered.replace_range(prefix..prefix + inserted, "");
                assert_eq!(recovered, initial);
            }
            let settings: ProjectConfigFile = serde_yaml::from_str(&content).unwrap();
            assert_eq!(settings.project.as_deref(), Some(expected));
            assert!(Config::load_for_overlay(path.parent().unwrap()).is_ok());
            assert_eq!(
                resolve_project_identifier(&root, path.parent().unwrap()).unwrap(),
                expected
            );
            assert_eq!(fs::read_to_string(&path).unwrap(), content);
        }
    }

    #[test]
    fn hook_filters_accept_every_hookable_catalog_name() {
        for spec in crate::tool_catalog::TOOL_SPECS {
            let yaml = format!("command: echo\ntool: {}\n", spec.name);
            let hook = serde_yaml::from_str::<Hook>(&yaml);
            assert_eq!(hook.is_ok(), spec.name != "Done", "{}", spec.name);
        }
    }

    // -----------------------------------------------------------------------
    // Config parsing tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_load_for_overlay_merges_settings() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model: profile/shared
tui-model: user:tui
done-nudge:
  pipeline: false
  chat: true
scratchpad:
  clear-after-chat-turn: true
  clear-after-pipeline-stage: false
paths:
  overlay-dir: custom-overlay
compaction:
  threshold-tokens: 150000
  chat-threshold-tokens: 100000
landscape:
  max-tool-tokens: 222
read:
  max-tokens: 5000
model-profiles:
  shared:
    model: user:model
    task-models:
      Scout: user:scout
  retained:
    model: user:retained
model-by-stage:
  retained: user:stage
  selected: profile/shared
task-models:
  Scout: user:scout
  Implement: user:implement
max-prompt-bytes: 1234
backoff:
  turn-retry: [1, 2]
  timeout-retry: [3]
hooks:
  pre-tool-use:
    - command: user-pre
      tool: Bash
  post-tool-use:
    - command: user-post
  stop:
    - command: user-stop
"#,
        ));
        let overlay = tempfile::tempdir().unwrap();
        assert_eq!(
            Config::load_for_overlay(overlay.path())
                .unwrap()
                .limits
                .max_prompt_bytes,
            1234
        );
        let inherited = Config::load_for_overlay(overlay.path()).unwrap();
        assert!(!inherited.limits().done_nudge);
        assert!(inherited.chat_done_nudge());
        assert_eq!(
            inherited.limits.compaction_threshold_tokens,
            NonZeroU64::new(150000)
        );
        assert_eq!(
            inherited.chat_compaction_threshold_tokens(),
            NonZeroU64::new(100000)
        );
        fs::write(
            overlay.path().join("settings.yaml"),
            r#"model: ""
tui-model: ""
scratchpad:
  clear-after-chat-turn: false
compaction:
  threshold-tokens: 90000
landscape:
  max-tool-tokens: 444
read:
  max-tokens: 2000
model-profiles:
  shared:
    model: project:model
model-by-stage:
  new: profile/retained
  retained: project:stage
task-models:
  Implement: project:implement
max-tool-output-bytes: 5678
backoff:
  timeout-retry: [4, 5]
hooks:
  pre-tool-use:
    - command: project-pre
  post-tool-use:
    - command: project-post
      tool: Read
  stop:
    - command: project-stop
"#,
        )
        .unwrap();
        let config = Config::load_for_overlay(overlay.path()).unwrap();
        assert_eq!(config.default_model(), Some("profile/shared"));
        assert_eq!(config.tui_model(), Some("user:tui"));
        assert_eq!(config.limits().max_read_tokens.get(), 2000);
        assert!(!config.clear_scratchpad_after_chat_turn());
        assert!(!config.clear_scratchpad_after_pipeline_stage());
        assert_eq!(config.model_profiles["shared"].model, "project:model");
        assert!(config.model_profiles["shared"].task_models.is_none());
        assert!(config.model_profiles.contains_key("retained"));
        assert_eq!(config.exact_stage_models["selected"], "project:model");
        assert_eq!(config.exact_stage_models["retained"], "project:stage");
        assert_eq!(config.exact_stage_models["new"], "user:retained");
        assert_eq!(
            config.path_overrides().overlay_dir.as_deref(),
            Some(Path::new("custom-overlay"))
        );
        assert_eq!(config.limits.max_landscape_tool_tokens, Some(444));
        assert_eq!(config.hooks().pre_tool_use.len(), 2);
        assert_eq!(config.hooks().pre_tool_use[0].command, "user-pre");
        assert_eq!(config.hooks().pre_tool_use[0].tool.as_deref(), Some("Bash"));
        assert_eq!(config.hooks().pre_tool_use[1].command, "project-pre");
        assert!(config.hooks().pre_tool_use[1].tool.is_none());
        assert_eq!(config.hooks().post_tool_use.len(), 2);
        assert_eq!(config.hooks().post_tool_use[0].command, "user-post");
        assert_eq!(config.hooks().post_tool_use[1].command, "project-post");
        assert_eq!(config.hooks().stop.len(), 2);
        assert_eq!(config.hooks().stop[0].command, "user-stop");
        assert_eq!(config.hooks().stop[1].command, "project-stop");
        for (project, pipeline, chat) in [
            (
                "compaction: {chat-threshold-tokens: 200000}",
                150000,
                200000,
            ),
            ("compaction: {threshold-tokens: 90000}", 90000, 100000),
            ("compaction: {threshold-tokens: 0}", 0, 100000),
            ("compaction: {chat-threshold-tokens: 0}", 150000, 0),
        ] {
            fs::write(overlay.path().join("settings.yaml"), project).unwrap();
            let merged = Config::load_for_overlay(overlay.path()).unwrap();
            assert_eq!(
                merged.limits.compaction_threshold_tokens,
                NonZeroU64::new(pipeline)
            );
            assert_eq!(
                merged.chat_compaction_threshold_tokens(),
                NonZeroU64::new(chat)
            );
            let inspected = Config::inspect_for_overlay(overlay.path(), overlay.path()).unwrap();
            assert!(inspected.contains(&format!("  threshold-tokens: {pipeline}\n")));
            assert!(inspected.contains(&format!("  chat-threshold-tokens: {chat}\n")));
        }
        for (project, pipeline, chat) in [
            ("done-nudge: {pipeline: true}", true, true),
            ("done-nudge: {chat: false}", false, false),
        ] {
            fs::write(overlay.path().join("settings.yaml"), project).unwrap();
            let merged = Config::load_for_overlay(overlay.path()).unwrap();
            assert_eq!(merged.limits().done_nudge, pipeline);
            assert_eq!(merged.chat_done_nudge(), chat);
            let inspected = Config::inspect_for_overlay(overlay.path(), overlay.path()).unwrap();
            let settings: serde_yaml::Value = serde_yaml::from_str(&inspected).unwrap();
            assert_eq!(settings["done-nudge"]["pipeline"].as_bool(), Some(pipeline));
            assert_eq!(settings["done-nudge"]["chat"].as_bool(), Some(chat));
        }
        let tasks = config.default_task_models.unwrap();
        assert_eq!(tasks["Scout"], "user:scout");
        assert_eq!(tasks["Implement"], "project:implement");
        assert_eq!(config.limits.max_prompt_bytes, 1234);
        assert_eq!(config.limits.max_tool_output_bytes, 5678);
        assert_eq!(config.limits.turn_retry_backoff, [1.0, 2.0]);
        assert_eq!(config.limits.timeout_retry_backoff, [4.0, 5.0]);

        fs::write(
            overlay.path().join("settings.yaml"),
            "model: project:model\ntui-model: project:tui\nmax-prompt-bytes: 4321\n",
        )
        .unwrap();
        let config = Config::load_for_overlay(overlay.path()).unwrap();
        assert_eq!(config.default_model(), Some("project:model"));
        assert_eq!(config.tui_model(), Some("project:tui"));
        assert!(config.clear_scratchpad_after_chat_turn());
        assert!(!config.clear_scratchpad_after_pipeline_stage());
        assert_eq!(config.hooks().pre_tool_use.len(), 1);
        assert_eq!(config.hooks().post_tool_use.len(), 1);
        fs::write(
            overlay.path().join("settings.yaml"),
            "hooks: {pre-tool-use: [], post-tool-use: [], stop: []}",
        )
        .unwrap();
        let config = Config::load_for_overlay(overlay.path()).unwrap();
        assert_eq!(config.hooks().pre_tool_use[0].command, "user-pre");
        assert_eq!(config.hooks().post_tool_use[0].command, "user-post");
        assert_eq!(config.hooks().stop[0].command, "user-stop");
    }

    #[test]
    fn inspection_does_not_create_roots() {
        let sandbox = Sandbox::new();
        let state = sandbox.path().join("state");
        let work = sandbox.path().join("work");
        let overlay = sandbox.path().join("overlay");
        assert!(!state.exists());
        assert!(!work.exists());
        Config::inspect_for_overlay(&overlay, sandbox.path()).unwrap();
        assert!(!state.exists());
        assert!(!work.exists());
    }

    #[test]
    fn invalid_tui_model_override_is_not_overwritten() {
        let sandbox = Sandbox::new();
        let path = tui_model_override_path();
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let content = b"{saved project choices, invalid json}";
        fs::write(&path, content).unwrap();
        let error = write_tui_model_override(sandbox.path(), "openai/model").unwrap_err();
        assert!(error.contains(&path.display().to_string()), "{error}");
        assert_eq!(fs::read(&path).unwrap(), content);
    }

    fn assert_user_settings_error(error: ConfigError) {
        let path = resolve_user_config_root(None).join("settings.yaml");
        assert!(
            error
                .to_string()
                .starts_with(&format!("{}: ", path.display())),
            "{error}"
        );
    }

    #[test]
    fn test_load_for_overlay_rejects_invalid_settings_with_path() {
        let _sandbox = Sandbox::with_config(Some("model: user:model"));
        let overlay = tempfile::tempdir().unwrap();
        let path = overlay.path().join("settings.yaml");
        for content in [
            "paths: null",
            "paths: {}",
            "paths: invalid",
            "unknown-key: true",
            "model: [",
            "backoff: {turn-retry: []}",
            "read: {max-tokens: 0}",
            "hooks: {pre-tool-use: [{command: echo, tool: null}]}",
        ] {
            fs::write(&path, content).unwrap();
            let error = Config::load_for_overlay(overlay.path())
                .unwrap_err()
                .to_string();
            assert!(
                error.starts_with(&format!("{}: ", path.display())),
                "{error}"
            );
            if content.starts_with("paths:") {
                assert_eq!(
                    error,
                    format!(
                    "{}: `paths` configures the daemon and can't be set per project. Set it in {}.",
                    path.display(), resolve_user_config_root(None).join("settings.yaml").display()
                )
                );
            }
        }
    }

    #[test]
    fn test_config_denies_unknown_top_level_key() {
        for content in ["model: a:b\nnot-a-key: 1", "project: project-only"] {
            let _sandbox = Sandbox::with_config(Some(content));
            assert_user_settings_error(Config::load().unwrap_err());
        }
    }

    #[test]
    fn test_resolve_model_reference_resolves_profiles_and_passes_through() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model: "profile/fast"
model-profiles:
  fast:
    model: openai/echo
  smart:
    model: model://xai/grok-4?reasoning=high
"#,
        ));
        let cfg = Config::load().unwrap();

        assert_eq!(
            resolve_model_reference("profile/fast", &cfg).unwrap(),
            "openai/echo"
        );
        assert_eq!(
            resolve_model_reference("profile/smart", &cfg).unwrap(),
            "model://xai/grok-4?reasoning=high"
        );
        assert_eq!(
            resolve_model_reference("openai/gpt-4o", &cfg).unwrap(),
            "openai/gpt-4o"
        );
        assert!(resolve_model_reference("profile/nope", &cfg).is_err());
    }

    #[test]
    fn test_config_accepts_closed_paths_section() {
        let _sandbox = Sandbox::with_config(Some(
            r#"paths:
  state-root: /tmp/gremlins-state
  work-root: /tmp/gremlins-work
  config-root: /tmp/gremlins-config
  project-root: /tmp/gremlins-project
  overlay-dir: /tmp/gremlins-overlay"#,
        ));
        let overrides = Config::load().unwrap().path_overrides;
        assert_eq!(
            overrides.state_root,
            Some(PathBuf::from("/tmp/gremlins-state"))
        );
        assert_eq!(
            overrides.work_root,
            Some(PathBuf::from("/tmp/gremlins-work"))
        );
        assert_eq!(
            overrides.config_root,
            Some(PathBuf::from("/tmp/gremlins-config"))
        );
        assert_eq!(
            overrides.project_root,
            Some(PathBuf::from("/tmp/gremlins-project"))
        );
        assert_eq!(
            overrides.overlay_dir,
            Some(PathBuf::from("/tmp/gremlins-overlay"))
        );
    }

    #[test]
    fn test_config_accepts_backoff_section() {
        let _sandbox = Sandbox::with_config(Some(
            r#"backoff:
  turn-retry: [1.0, 2.5, 5.0]
  timeout-retry: [7.0, 14.0]"#,
        ));
        let cfg = Config::load().unwrap();
        assert_eq!(cfg.limits().turn_retry_backoff, vec![1.0, 2.5, 5.0]);
        assert_eq!(cfg.limits().timeout_retry_backoff, vec![7.0, 14.0]);
    }

    #[test]
    fn test_config_backoff_partial_section_falls_back_per_key() {
        let _sandbox = Sandbox::with_config(Some(
            r#"backoff:
  turn-retry: [1.0, 2.0]"#,
        ));
        let cfg = Config::load().unwrap();
        assert_eq!(cfg.limits().turn_retry_backoff, vec![1.0, 2.0]);
        assert_eq!(
            cfg.limits().timeout_retry_backoff,
            DEFAULT_TIMEOUT_RETRY_BACKOFF.to_vec()
        );
    }

    #[test]
    fn test_config_backoff_rejects_empty_schedule() {
        let _sandbox = Sandbox::with_config(Some(
            r#"backoff:
  turn-retry: []"#,
        ));
        assert_user_settings_error(Config::load().unwrap_err());
    }

    #[test]
    fn test_config_backoff_rejects_unrepresentable_duration() {
        let _sandbox = Sandbox::with_config(Some(
            r#"backoff:
  turn-retry: [1.0e20]"#,
        ));
        assert_user_settings_error(Config::load().unwrap_err());
    }

    #[test]
    fn test_config_backoff_rejects_nan_delay() {
        let _sandbox = Sandbox::with_config(Some(
            r#"backoff:
  turn-retry: [1.0, .nan]"#,
        ));
        assert_user_settings_error(Config::load().unwrap_err());
    }

    #[test]
    fn test_config_backoff_rejects_zero_delay() {
        let _sandbox = Sandbox::with_config(Some(
            r#"backoff:
  timeout-retry: [5.0, 0.0]"#,
        ));
        assert_user_settings_error(Config::load().unwrap_err());
    }

    #[test]
    fn test_config_model_empty_string() {
        // Config::load filters empty model strings.
        let _sandbox = Sandbox::with_config(Some(r#"model: """#));
        let cfg = Config::load().unwrap();
        assert!(
            cfg.default_model().is_none(),
            "empty model must be filtered out"
        );
    }

    #[test]
    fn test_config_tui_model_empty_string_filtered() {
        let _sandbox = Sandbox::with_config(Some(r#"tui-model: """#));
        let cfg = Config::load().unwrap();
        assert!(cfg.tui_model().is_none(), "empty tui-model must be unset");
    }

    #[test]
    fn test_load_tui_model_override_non_utf8_is_ignored() {
        let _sandbox = Sandbox::with_config(Some(r#"model: "openai/default""#));
        let path = resolve_user_config_root(None).join("tui.json");
        fs::write(&path, [0xff, 0xfe, 0xfd]).unwrap();

        assert_eq!(load_tui_model_override(_sandbox.path()).unwrap(), None);
    }

    #[test]
    fn test_resolve_tui_chat_model_precedence() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model: "openai/default"
tui-model: "openai/tui"
model-profiles:
  fast:
    model: openai/echo
"#,
        ));
        let cfg = Config::load().unwrap();

        // No override: tui-model beats model.
        let (source, spec, tasks, profile) = resolve_tui_chat_model(&cfg, _sandbox.path())
            .unwrap()
            .unwrap();
        assert_eq!(profile, None);
        assert_eq!(tasks, None);
        assert_eq!(source, TuiModelLayer::TuiModel);
        assert_eq!(spec, "openai/tui");

        // A written override wins over both settings layers.
        write_tui_model_override(_sandbox.path(), "openai/override").unwrap();
        let (source, spec, tasks, profile) = resolve_tui_chat_model(&cfg, _sandbox.path())
            .unwrap()
            .unwrap();
        assert_eq!(profile, None);
        assert_eq!(tasks, None);
        assert_eq!(source, TuiModelLayer::Override);
        assert_eq!(spec, "openai/override");

        // Clearing the override restores the settings precedence.
        clear_tui_model_override(_sandbox.path()).unwrap();
        let (source, spec, tasks, profile) = resolve_tui_chat_model(&cfg, _sandbox.path())
            .unwrap()
            .unwrap();
        assert_eq!(profile, None);
        assert_eq!(tasks, None);
        assert_eq!(source, TuiModelLayer::TuiModel);
        assert_eq!(spec, "openai/tui");
    }

    #[test]
    fn test_resolve_tui_chat_model_default_falls_back() {
        let _sandbox = Sandbox::with_config(Some(r#"model: "openai/default""#));
        let cfg = Config::load().unwrap();

        let (source, spec, tasks, profile) = resolve_tui_chat_model(&cfg, _sandbox.path())
            .unwrap()
            .unwrap();
        assert_eq!(profile, None);
        assert_eq!(tasks, None);
        assert_eq!(source, TuiModelLayer::Model);
        assert_eq!(spec, "openai/default");
    }

    #[test]
    fn test_resolve_tui_chat_model_profile_tasks_at_every_layer() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model: profile/chat
model-profiles:
  chat:
    model: openai/chat
    task-models:
      Implement: profile/worker
  worker:
    model: openai/worker
task-models:
  Implement: openai/global
  Scout: profile/worker
"#,
        ));
        let mut cfg = Config::load().unwrap();
        let expected = IndexMap::from([
            ("Implement".to_string(), "openai/worker".to_string()),
            ("Scout".to_string(), "openai/worker".to_string()),
        ]);

        for layer in [
            TuiModelLayer::Model,
            TuiModelLayer::TuiModel,
            TuiModelLayer::Override,
        ] {
            match layer {
                TuiModelLayer::Model => {}
                TuiModelLayer::TuiModel => cfg.tui_model = Some("profile/chat".to_string()),
                TuiModelLayer::Override => {
                    write_tui_model_override(_sandbox.path(), "profile/chat").unwrap();
                    assert_eq!(
                        load_tui_model_override(_sandbox.path()).unwrap().as_deref(),
                        Some("profile/chat")
                    );
                }
            }
            let (source, model, tasks, profile) = resolve_tui_chat_model(&cfg, _sandbox.path())
                .unwrap()
                .unwrap();
            assert_eq!(profile.as_deref(), Some("chat"));
            assert_eq!(source, layer);
            assert_eq!(model, "openai/chat");
            assert_eq!(tasks.as_ref(), Some(&expected));
            assert_eq!(cfg.default_model(), Some("profile/chat"));
        }
    }

    #[test]
    fn test_resolve_tui_chat_model_concrete_uses_global_tasks_at_every_layer() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model: openai/default
model-profiles:
  worker:
    model: openai/worker
task-models:
  Implement: profile/worker
"#,
        ));
        let mut cfg = Config::load().unwrap();
        for layer in [
            TuiModelLayer::Model,
            TuiModelLayer::TuiModel,
            TuiModelLayer::Override,
        ] {
            match layer {
                TuiModelLayer::Model => {}
                TuiModelLayer::TuiModel => cfg.tui_model = Some("openai/default".to_string()),
                TuiModelLayer::Override => {
                    write_tui_model_override(_sandbox.path(), "openai/default").unwrap()
                }
            }
            let (source, model, tasks, profile) = resolve_tui_chat_model(&cfg, _sandbox.path())
                .unwrap()
                .unwrap();
            assert_eq!(profile, None);
            assert_eq!(source, layer);
            assert_eq!(model, "openai/default");
            assert_eq!(
                tasks.unwrap(),
                IndexMap::from([("Implement".to_string(), "openai/worker".to_string())])
            );
        }
    }

    #[test]
    fn test_resolve_tui_chat_model_fast_profile_overrides_global_scout() {
        let _sandbox = Sandbox::with_config(Some(
            "tui-model: profile/fast\nmodel-profiles:\n  fast:\n    model: openai/a\n    task-models:\n      Scout: openai/s\ntask-models:\n  Scout: openai/g\n  Implement: openai/i\n",
        ));
        let cfg = Config::load().unwrap();
        let profile_tasks = IndexMap::from([
            ("Scout".to_string(), "openai/s".to_string()),
            ("Implement".to_string(), "openai/i".to_string()),
        ]);
        write_tui_model_override(_sandbox.path(), "profile/fast").unwrap();
        let (layer, model, tasks, profile) = resolve_tui_chat_model(&cfg, _sandbox.path())
            .unwrap()
            .unwrap();
        assert_eq!(profile.as_deref(), Some("fast"));
        assert_eq!(layer, TuiModelLayer::Override);
        assert_eq!(model, "openai/a");
        assert_eq!(tasks, Some(profile_tasks.clone()));

        clear_tui_model_override(_sandbox.path()).unwrap();
        let (layer, model, tasks, profile) = resolve_tui_chat_model(&cfg, _sandbox.path())
            .unwrap()
            .unwrap();
        assert_eq!(profile.as_deref(), Some("fast"));
        assert_eq!(layer, TuiModelLayer::TuiModel);
        assert_eq!(model, "openai/a");
        assert_eq!(tasks, Some(profile_tasks));

        write_tui_model_override(_sandbox.path(), "openai/concrete").unwrap();
        let (_, model, tasks, profile) = resolve_tui_chat_model(&cfg, _sandbox.path())
            .unwrap()
            .unwrap();
        assert_eq!(profile, None);
        assert_eq!(model, "openai/concrete");
        assert_eq!(
            tasks,
            Some(IndexMap::from([
                ("Scout".to_string(), "openai/g".to_string()),
                ("Implement".to_string(), "openai/i".to_string()),
            ]))
        );
    }

    #[test]
    fn test_resolve_tui_chat_model_missing_profile_does_not_fall_back() {
        let _sandbox = Sandbox::with_config(Some("model: openai/default\ntui-model: openai/tui\n"));
        let mut cfg = Config::load().unwrap();
        write_tui_model_override(_sandbox.path(), "profile/missing").unwrap();
        assert_eq!(
            resolve_tui_chat_model(&cfg, _sandbox.path()).unwrap_err(),
            "unknown model profile \"missing\""
        );
        clear_tui_model_override(_sandbox.path()).unwrap();
        cfg.tui_model = Some("profile/missing".to_string());
        assert!(resolve_tui_chat_model(&cfg, _sandbox.path()).is_err());
        cfg.tui_model = None;
        cfg.default_model = Some("profile/missing".to_string());
        assert!(resolve_tui_chat_model(&cfg, _sandbox.path()).is_err());
    }

    #[test]
    fn test_resolve_tui_chat_model_missing_task_profile_is_an_error() {
        let _sandbox = Sandbox::with_config(Some("model: openai/default\n"));
        let mut cfg = Config::load().unwrap();
        cfg.default_task_models = Some(IndexMap::from([(
            "Implement".to_string(),
            "profile/missing".to_string(),
        )]));
        assert_eq!(
            resolve_tui_chat_model(&cfg, _sandbox.path()).unwrap_err(),
            "unknown model profile \"missing\""
        );
    }

    #[test]
    fn test_config_model_by_stage_resolves_profiles() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model-profiles:
  fast:
    model: openai/echo
model-by-stage:
  chat: profile/fast
  plan-*: profile/fast
"#,
        ));
        let cfg = Config::load().unwrap();
        let rules = cfg.stage_models(None);
        assert_eq!(rules.lookup("chat"), Some("openai/echo"));
        assert_eq!(rules.lookup("plan-a"), Some("openai/echo"));
    }

    #[test]
    fn test_config_model_by_stage_profile_errors_keep_context() {
        {
            let _sandbox = Sandbox::with_config(Some(
                r#"model-by-stage:
  chat: profile/nope
"#,
            ));
            let err = Config::load().unwrap_err();
            assert!(
                err.to_string()
                    .contains("unknown model profile \"nope\" in model-by-stage"),
                "got: {err}"
            );
        }

        {
            let _sandbox = Sandbox::with_config(Some(
                r#"model-profiles:
  empty:
    model: ""
model-by-stage:
  chat: profile/empty
"#,
            ));
            let err = Config::load().unwrap_err();
            assert!(
                err.to_string()
                    .contains("model profile \"empty\" has no model"),
                "got: {err}"
            );
        }
    }

    #[test]
    fn test_config_profile_model_by_stage_parses_selected_profile() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model: "profile/fast"
model-profiles:
  fast:
    model: openai/fast
    model-by-stage:
      plan: openai/profile-plan
      review-*: openai/profile-review
  other:
    model: openai/other
    model-by-stage:
      plan: openai/other-plan
"#,
        ));
        let cfg = Config::load().unwrap();

        let rules = cfg.stage_models(None);
        assert_eq!(rules.lookup("plan"), Some("openai/profile-plan"));
        assert_eq!(rules.lookup("review-a"), Some("openai/profile-review"));

        let profile = cfg.model_profiles().get("fast").unwrap();
        assert_eq!(
            profile
                .model_by_stage
                .as_ref()
                .unwrap()
                .get("plan")
                .unwrap(),
            "openai/profile-plan"
        );
    }

    #[test]
    fn test_config_profile_model_by_stage_ignored_for_concrete_model() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model: "openai/concrete"
model-profiles:
  fast:
    model: openai/fast
    model-by-stage:
      plan: openai/profile-plan
"#,
        ));
        let cfg = Config::load().unwrap();
        assert_eq!(cfg.stage_models(None).lookup("plan"), None);
    }

    #[test]
    fn stage_models_layer_launch_profile_over_default_profile() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model: "profile/deep"
model-profiles:
  deep:
    model: openai/deep
    model-by-stage:
      plan: openai/deep-plan
      review: openai/deep-review
  drag:
    model: openai/drag
    model-by-stage:
      plan: openai/drag-plan
      compile: openai/drag-compile
"#,
        ));
        let settings = Config::load().unwrap();

        for (selection, expected) in [
            (
                Some("profile/drag"),
                vec![
                    ("plan", "openai/drag-plan"),
                    ("compile", "openai/drag-compile"),
                    ("review", "openai/deep-review"),
                ],
            ),
            (
                Some("opernouter/anthropic/claude-sonnet-4"),
                vec![
                    ("plan", "openai/deep-plan"),
                    ("review", "openai/deep-review"),
                ],
            ),
            (
                None,
                vec![
                    ("plan", "openai/deep-plan"),
                    ("review", "openai/deep-review"),
                ],
            ),
        ] {
            let rules = settings.stage_models(selection);
            for (stage, model) in expected {
                assert_eq!(
                    rules.lookup(stage),
                    Some(model),
                    "selection {selection:?}, stage {stage}"
                );
            }
            if selection != Some("profile/drag") {
                assert_eq!(rules.lookup("compile"), None);
            }
        }
    }

    #[test]
    fn test_config_model_by_stage_for_profile() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model-profiles:
  fast:
    model: openai/fast
    model-by-stage:
      plan: openai/fast-plan
      review-*: openai/fast-review
  slow:
    model: openai/slow
    model-by-stage:
      plan: openai/slow-plan
  cold:
    model: openai/cold
"#,
        ));
        let cfg = Config::load().unwrap();

        // Known profile with model-by-stage.
        let map = cfg.model_by_stage_for_profile("fast").unwrap();
        assert_eq!(map.get("plan").unwrap(), "openai/fast-plan");
        assert_eq!(map.get("review-*").unwrap(), "openai/fast-review");

        // Known profile with different model-by-stage.
        let map2 = cfg.model_by_stage_for_profile("slow").unwrap();
        assert_eq!(map2.get("plan").unwrap(), "openai/slow-plan");
        assert!(map2.get("review-*").is_none());

        // Unknown profile returns None.
        assert!(cfg.model_by_stage_for_profile("nonesuch").is_none());

        // Profile without model-by-stage returns None.
        assert!(cfg.model_by_stage_for_profile("cold").is_none());
    }

    #[test]
    fn test_config_profile_model_by_stage_rejects_nested_profile() {
        let _sandbox = Sandbox::with_config(Some(
            r#"model: "profile/fast"
model-profiles:
  fast:
    model: openai/fast
    model-by-stage:
      plan: "profile/other"
  other:
    model: openai/other
"#,
        ));
        let err = Config::load().unwrap_err();
        assert!(err.to_string().contains("model-by-stage"), "got: {err}");
        assert_user_settings_error(err);
    }

    #[test]
    fn test_config_non_string_value_coerced() {
        // StrictString rejects non-string scalars — 42 must not be coerced
        // into "42".
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.yaml");
        fs::write(
            &path,
            r#"model-by-stage:
  prefix-*: 42
  valid-*: openrouter/model
"#,
        )
        .unwrap();
        let result = parse_yaml_config(&path);
        assert!(
            result.is_err(),
            "numeric value must be rejected, not coerced to string"
        );
    }

    #[test]
    fn test_config_empty_prefix_star_skipped() {
        let map: IndexMap<String, String> = [
            ("*".to_string(), "openrouter/model".to_string()),
            ("plan-*".to_string(), "openai/gpt-5".to_string()),
        ]
        .into();
        let (exact, prefix) = parse_stage_models(Some(&map));
        assert!(exact.is_empty());
        assert_eq!(prefix.len(), 1);
        assert_eq!(prefix.get("plan-").unwrap(), "openai/gpt-5");
    }

    #[test]
    fn test_parse_task_models() {
        // Canonical kind keys are kept as-is.
        let map: IndexMap<String, String> = [
            ("Scout".to_string(), "openai/gpt-4o-mini".to_string()),
            ("Implement".to_string(), "openai/gpt-4o".to_string()),
            ("fast".to_string(), "openai/fast".to_string()),
            ("Fast".to_string(), "openai/distinct".to_string()),
        ]
        .into();
        let by_kind = parse_task_models_map(Some(&map)).unwrap();
        assert_eq!(by_kind.len(), 4);
        assert_eq!(by_kind[&TaskModelKey::Name("fast".into())], "openai/fast");
        assert_eq!(
            by_kind[&TaskModelKey::Name("Fast".into())],
            "openai/distinct"
        );
        assert_eq!(
            by_kind.get(&TaskModelKey::Kind(TaskKind::Scout)).unwrap(),
            "openai/gpt-4o-mini"
        );
        assert_eq!(
            by_kind
                .get(&TaskModelKey::Kind(TaskKind::Implement))
                .unwrap(),
            "openai/gpt-4o"
        );

        // Non-configurable kinds are rejected, even in a merged runtime map.
        let map: IndexMap<String, String> = [
            ("Scout".to_string(), "openai/gpt-4o-mini".to_string()),
            ("Fork".to_string(), "openai/gpt-5".to_string()),
        ]
        .into();
        assert!(parse_task_models_map(Some(&map)).is_err());

        // Absent key yields an empty map.
        assert!(parse_task_models_map(None).unwrap().is_empty());
    }

    #[test]
    fn test_config_yaml_decode_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.yaml");
        fs::write(&path, "{bad").unwrap();
        let result = parse_yaml_config(&path);
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // Path resolution tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_state_root_env_override() {
        let sandbox = Sandbox::new();
        assert!(!sandbox.path().join("state").exists());
        let result = state_root();
        assert_eq!(result, sandbox.path().join("state"));
        assert!(result.exists());
    }

    #[test]
    fn test_state_root_config_override() {
        let _env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let overrides = PathOverrides {
            state_root: Some(dir.path().join("my-state")),
            ..Default::default()
        };
        let result = resolve_state_root(Some(&overrides));
        assert_eq!(result, dir.path().join("my-state"));
        assert!(result.exists());
    }

    #[test]
    fn test_project_root_env_override() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        env.set("GREMLINS_PROJECT_ROOT", dir.path());
        let result = resolve_project_root(None);
        assert_eq!(result, dir.path());
    }

    #[test]
    fn test_project_root_config_override() {
        let _env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let overrides = PathOverrides {
            project_root: Some(dir.path().to_path_buf()),
            ..Default::default()
        };
        let result = resolve_project_root(Some(&overrides));
        assert_eq!(result, dir.path());
    }

    #[test]
    fn test_work_root_sandbox() {
        let sandbox = Sandbox::new();
        let result = resolve_work_root(None);
        assert_eq!(result, sandbox.path().join("work"));
        assert!(result.exists());
    }

    #[test]
    fn test_user_config_root_sandbox() {
        let sandbox = Sandbox::new();
        let result = resolve_user_config_root(None);
        assert_eq!(result, sandbox.path().join("config"));
    }

    #[test]
    fn test_project_overlay_dir_config() {
        let _env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let overrides = PathOverrides {
            overlay_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        };
        let result = resolve_project_overlay_dir(Some(&overrides), Path::new("/fake/project"));
        assert_eq!(result, dir.path());
    }

    #[test]
    fn test_precedence_env_over_config() {
        let mut env = EnvGuard::lock();
        let env_dir = tempfile::tempdir().unwrap();
        let cfg_dir = tempfile::tempdir().unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", env_dir.path());

        let overrides = PathOverrides {
            state_root: Some(cfg_dir.path().join("cfg-state")),
            ..Default::default()
        };
        let result = resolve_state_root(Some(&overrides));
        // Env var wins
        assert_eq!(result, env_dir.path().join("state"));
    }

    #[test]
    fn test_global_singleton() {
        let _sandbox = Sandbox::new();
        assert!(get_global().is_none());
        init_global().unwrap();
        assert!(get_global().is_some());
        clear_global();
        assert!(get_global().is_none());

        // Lazy load only happens once — values are identical
        let cfg1 = global_config().unwrap();
        let cfg2 = global_config().unwrap();
        assert_eq!(cfg1.default_model(), cfg2.default_model());

        // After clear, a new Arc is created
        clear_global();
        let cfg3 = global_config().unwrap();
        assert!(!Arc::ptr_eq(&cfg1, &cfg3));
    }

    // -----------------------------------------------------------------------
    // Env-var accessor tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_artifact_reminder_budget_from_env() {
        let mut env = EnvGuard::lock();
        env.set("GREMLINS_ARTIFACT_REMINDER_BUDGET", "5");
        assert_eq!(artifact_reminder_budget(), 5);
    }

    #[test]
    fn test_completion_nudge_budget_from_env() {
        let mut env = EnvGuard::lock();
        env.set("GREMLINS_COMPLETION_NUDGE_BUDGET", "7");
        assert_eq!(completion_nudge_budget(), 7);
    }

    #[test]
    fn test_max_prompt_bytes_settings_overrides_env() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(
            config_dir.join("settings.yaml"),
            r#"{"max-prompt-bytes": 77777}"#,
        )
        .unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", dir.path());
        env.set("GREMLINS_MAX_PROMPT_BYTES", "999");
        let cfg = Config::load().unwrap();
        assert_eq!(cfg.limits().max_prompt_bytes, 77777);
    }

    #[test]
    fn test_max_prompt_bytes_env_fallback_no_settings_file() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", dir.path());
        env.set("GREMLINS_MAX_PROMPT_BYTES", "4242");
        let cfg = Config::load().unwrap();
        assert_eq!(cfg.limits().max_prompt_bytes, 4242);
    }

    // --- max-landscape-tool-tokens -----------------------------------------

    #[test]
    fn test_max_landscape_tool_tokens_env_fallback() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(config_dir.join("settings.yaml"), r#"{"landscape": {}}"#).unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", dir.path());
        env.set("GREMLINS_MAX_LANDSCAPE_TOOL_TOKENS", "77777");
        let cfg = Config::load().unwrap();
        assert_eq!(cfg.limits().max_landscape_tool_tokens, Some(77777));
    }

    #[test]
    fn test_max_landscape_tool_tokens_settings_overrides_env() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(
            config_dir.join("settings.yaml"),
            r#"{"landscape": {"max-tool-tokens": 55555}}"#,
        )
        .unwrap();
        env.set("GREMLINS_SANDBOX_ROOT", dir.path());
        env.set("GREMLINS_MAX_LANDSCAPE_TOOL_TOKENS", "999");
        let cfg = Config::load().unwrap();
        assert_eq!(cfg.limits().max_landscape_tool_tokens, Some(55555));
    }

    #[test]
    fn test_max_tool_output_bytes_settings_overrides_env() {
        let _sandbox = Sandbox::with_config(Some(r#"{"max-tool-output-bytes": 77777}"#));
        // Env var is set after sandbox creation (sandbox clears it on init).
        // settings.yaml value (77777) must win over the env var (999).
        std::env::set_var("GREMLINS_MAX_TOOL_OUTPUT_BYTES", "999");
        let cfg = Config::load().unwrap();
        assert_eq!(cfg.limits().max_tool_output_bytes, 77777);
    }

    #[test]
    fn test_max_tool_output_bytes_env_fallback_no_settings_file() {
        let mut env = EnvGuard::lock();
        let dir = tempfile::tempdir().unwrap();
        // No config/settings.yaml — simulates absent settings file.
        env.set("GREMLINS_SANDBOX_ROOT", dir.path());
        env.set("GREMLINS_MAX_TOOL_OUTPUT_BYTES", "4242");
        let cfg = Config::load().unwrap();
        assert_eq!(cfg.limits().max_tool_output_bytes, 4242);
    }

    // --- compaction thresholds -----------------------------------------------

    #[test]
    fn test_compaction_threshold_tokens_resolution() {
        assert!(RunLimits::default().done_nudge);
        assert!(Config::default().limits().done_nudge);
        assert!(!Config::default().chat_done_nudge());
        let mut env = EnvGuard::lock();
        for (settings, environment, pipeline, chat) in [
            (None, None, 150000, 150000),
            (
                Some("compaction: {threshold-tokens: 0, chat-threshold-tokens: 0}"),
                None,
                0,
                0,
            ),
            (
                Some("compaction: {threshold-tokens: 77777}"),
                Some("999"),
                999,
                150000,
            ),
            (
                Some("compaction: {threshold-tokens: 77777}"),
                Some("0"),
                0,
                150000,
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let overlay = tempfile::tempdir().unwrap();
            let config_dir = dir.path().join("config");
            std::fs::create_dir_all(&config_dir).unwrap();
            if let Some(settings) = settings {
                std::fs::write(config_dir.join("settings.yaml"), settings).unwrap();
            }
            env.set("GREMLINS_SANDBOX_ROOT", dir.path());
            if let Some(value) = environment {
                env.set("GREMLINS_COMPACTION_THRESHOLD_TOKENS", value);
            } else {
                std::env::remove_var("GREMLINS_COMPACTION_THRESHOLD_TOKENS");
            }
            let cfg = Config::load_for_overlay(overlay.path()).unwrap();
            assert_eq!(
                cfg.limits().compaction_threshold_tokens,
                NonZeroU64::new(pipeline),
            );
            assert_eq!(
                cfg.chat_compaction_threshold_tokens(),
                NonZeroU64::new(chat),
            );
            let inspected = Config::inspect_for_overlay(overlay.path(), overlay.path()).unwrap();
            assert!(inspected.contains(&format!("  threshold-tokens: {pipeline}\n")));
            assert!(inspected.contains(&format!("  chat-threshold-tokens: {chat}\n")));
        }
    }
}
