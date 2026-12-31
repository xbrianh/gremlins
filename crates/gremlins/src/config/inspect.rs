use std::path::{Path, PathBuf};

use indexmap::IndexMap;
use serde::Serialize;

use super::{
    merge_task_models, profile_name, resolve_model_reference, resolve_tui_chat_model,
    BackoffSection, CompactionSection, Config, ConfigError, DoneNudgeSection, Hooks,
    LandscapeSection, ReadSection, ScratchpadConfig, SkillOverride,
};

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct EffectivePaths {
    state_root: PathBuf,
    work_root: PathBuf,
    config_root: PathBuf,
    project_root: PathBuf,
    overlay_dir: PathBuf,
}

/// The inspection document is separate from the input schema: model selections
/// are resolved, while the remaining sections retain their settings format.
#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct InspectedSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    chat: Option<InspectedChat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    runs: Option<InspectedRuns>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    unselected_profiles: Vec<String>,
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    skill_overrides: IndexMap<String, SkillOverride>,
    #[serde(skip_serializing_if = "Hooks::is_empty")]
    hooks: Hooks,
    paths: EffectivePaths,
    max_tool_output_bytes: u64,
    compaction: CompactionSection,
    done_nudge: DoneNudgeSection,
    scratchpad: ScratchpadConfig,
    max_prompt_bytes: u64,
    backoff: BackoffSection,
    #[serde(skip_serializing_if = "Option::is_none")]
    landscape: Option<LandscapeSection>,
    read: ReadSection,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct InspectedChat {
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    profile: Option<String>,
    source: &'static str,
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    task_models: IndexMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct InspectedRuns {
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    profile: Option<String>,
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    task_models: IndexMap<String, String>,
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    model_by_stage: IndexMap<String, String>,
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    profile_model_by_stage: IndexMap<String, String>,
}

impl InspectedRuns {
    fn is_empty(&self) -> bool {
        self.model.is_none()
            && self.profile.is_none()
            && self.task_models.is_empty()
            && self.model_by_stage.is_empty()
            && self.profile_model_by_stage.is_empty()
    }
}

fn inspected_stage_models(
    exact: &std::collections::HashMap<String, String>,
    prefix: &std::collections::HashMap<String, String>,
) -> IndexMap<String, String> {
    let mut models: IndexMap<String, String> = exact
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .chain(
            prefix
                .iter()
                .map(|(key, value)| (format!("{key}*"), value.clone())),
        )
        .collect();
    models.sort_keys();
    models
}

impl Config {
    /// Inspect resolved models and effective settings from one merged snapshot.
    pub(crate) fn inspect_for_overlay(
        overlay: &Path,
        project_root: &Path,
    ) -> Result<String, ConfigError> {
        let config = Self::load_for_overlay(overlay)?;
        let overrides = Some(config.path_overrides());
        let paths = EffectivePaths {
            state_root: super::resolve_state_root_path(overrides),
            work_root: super::resolve_work_root_path(overrides),
            config_root: super::resolve_user_config_root(overrides),
            project_root: project_root.into(),
            overlay_dir: overlay.into(),
        };
        let chat = resolve_tui_chat_model(&config, project_root)
            .map_err(ConfigError::Profile)?
            .map(|(source, model, task_models, profile)| InspectedChat {
                model,
                profile,
                source: source.as_str(),
                task_models: task_models.unwrap_or_default(),
            });
        let profile = config.default_model().and_then(profile_name);
        let selected = profile.and_then(|name| config.model_profiles.get(name));
        let runs = InspectedRuns {
            model: config
                .default_model()
                .filter(|model| !model.trim().is_empty())
                .map(|model| resolve_model_reference(model, &config))
                .transpose()
                .map_err(ConfigError::Profile)?,
            profile: profile.map(String::from),
            task_models: merge_task_models(
                selected.and_then(|profile| profile.task_models.as_ref()),
                config.default_task_models(),
                &config,
            )
            .map_err(ConfigError::Profile)?
            .unwrap_or_default(),
            model_by_stage: inspected_stage_models(
                &config.exact_stage_models,
                &config.prefix_stage_models,
            ),
            profile_model_by_stage: inspected_stage_models(
                &config.profile_exact_stage_models,
                &config.profile_prefix_stage_models,
            ),
        };
        let unselected_profiles = config
            .model_profiles
            .keys()
            .filter(|name| {
                Some(name.as_str()) != runs.profile.as_deref()
                    && Some(name.as_str()) != chat.as_ref().and_then(|chat| chat.profile.as_deref())
            })
            .cloned()
            .collect();
        let limits = &config.limits;
        let settings = InspectedSettings {
            chat,
            runs: (!runs.is_empty()).then_some(runs),
            unselected_profiles,
            skill_overrides: config.skill_overrides,
            hooks: config.hooks,
            paths,
            max_tool_output_bytes: limits.max_tool_output_bytes,
            compaction: CompactionSection {
                threshold_tokens: Some(
                    limits
                        .compaction_threshold_tokens
                        .map_or(0, |value| value.get()),
                ),
                chat_threshold_tokens: Some(
                    config
                        .chat_compaction_threshold_tokens
                        .map_or(0, |value| value.get()),
                ),
            },
            done_nudge: DoneNudgeSection {
                pipeline: Some(limits.done_nudge),
                chat: Some(config.chat_done_nudge),
            },
            scratchpad: config.scratchpad,
            max_prompt_bytes: limits.max_prompt_bytes,
            backoff: BackoffSection {
                turn_retry: Some(limits.turn_retry_backoff.clone()),
                timeout_retry: Some(limits.timeout_retry_backoff.clone()),
            },
            read: ReadSection {
                max_tokens: Some(limits.max_read_tokens),
            },
            landscape: limits
                .max_landscape_tool_tokens
                .map(|max_tool_tokens| LandscapeSection {
                    max_tool_tokens: Some(max_tool_tokens),
                }),
        };
        serde_yaml::to_string(&settings).map_err(ConfigError::Yaml)
    }
}
