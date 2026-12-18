//! Read-only presentation state shared by the screen and its widgets.

use std::collections::HashMap;

use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

/// Identifies a conversation target in the TUI.
///
/// The session chat is an aggregate run; `/clear` replaces its run identity.
/// An invocation is pinned by run id, stage, and stage-run id.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Target(gremlins::events::CorrId);

impl std::ops::Deref for Target {
    type Target = gremlins::events::CorrId;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Target {
    pub fn from_run(run: impl Into<String>) -> Self {
        Self(crate::daemon_client::stream::watch_selector(
            run, None, None,
        ))
    }

    pub fn invocation(
        run: impl Into<String>,
        stage: impl Into<String>,
        stage_run_id: impl Into<String>,
    ) -> Self {
        let stage = stage.into();
        let stage_run_id = stage_run_id.into();
        Self(crate::daemon_client::stream::watch_selector(
            run,
            (!stage.is_empty()).then_some(stage.as_str()),
            Some(&stage_run_id),
        ))
    }

    /// Retain only the run, stage and invocation selector segments.
    pub fn project(corr: &gremlins::events::CorrId) -> Option<Self> {
        Some(Self(crate::daemon_client::stream::watch_selector(
            corr.run()?,
            corr.stage(),
            corr.stage_run_id(),
        )))
    }

    pub fn invocation_parts(&self) -> Option<(Option<&str>, &str)> {
        Some((self.stage(), self.stage_run_id()?))
    }

    pub fn selects(&self, event: &Self) -> bool {
        if self.invocation_parts().is_some() {
            self.run() == event.run()
                && self.stage() == event.stage()
                && self.stage_run_id() == event.stage_run_id()
        } else {
            event.matches_prefix(self)
        }
    }

    /// Short label for display in the info bar.
    #[allow(dead_code)] // Retained as part of the app-facing Target interface.
    pub fn label(&self) -> String {
        let run = self.run().unwrap_or_default();
        match self.invocation_parts() {
            Some((stage, id)) => format!("{run}:{}:{id}", stage.unwrap_or_default()),
            None => run.to_owned(),
        }
    }
}

#[cfg(test)]
mod target_tests {
    use super::Target;

    #[test]
    fn invocation_parts_and_labels_preserve_optional_stage() {
        let aggregate = Target::from_run("run");
        assert_eq!(aggregate.invocation_parts(), None);
        assert_eq!(aggregate.label(), "run");

        let stage_only = Target::project(&"r:run:s:review".parse().unwrap()).unwrap();
        assert_eq!(stage_only.invocation_parts(), None);
        assert_eq!(stage_only.label(), "run");

        let invocation = Target::invocation("run", "review", "attempt");
        assert_eq!(
            invocation.invocation_parts(),
            Some((Some("review"), "attempt"))
        );
        assert_eq!(invocation.label(), "run:review:attempt");

        let unnamed = Target::invocation("run", "", "attempt");
        assert_eq!(unnamed.stage(), None);
        assert_eq!(unnamed.invocation_parts(), Some((None, "attempt")));
        assert_eq!(unnamed.label(), "run::attempt");
    }
}

/// One lifecycle-confirmed stage invocation. Keys are opaque watch selections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveExecution {
    pub run_id: String,
    pub stage: String,
    pub stage_type: String,
    pub stage_run_id: String,
}

impl LiveExecution {
    pub fn target(&self) -> Target {
        Target::invocation(&self.run_id, &self.stage, &self.stage_run_id)
    }

    pub fn key(&self) -> String {
        format!(
            "invocation:{}",
            serde_json::json!([self.run_id, self.stage, self.stage_run_id])
        )
    }
}

/// Daemon-derived run presentation data shared by the app and runs view.
#[derive(Debug, Clone, Default)]
pub struct ActiveRun {
    pub status: String,
    pub stage: String,
    pub sub_stage: String,
    pub definition: String,
    pub project: String,
    pub usage_revision: Option<u64>,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub cache_creation_input_tokens: Option<u64>,
    pub turns: Option<usize>,
    pub cost_usd: Option<f64>,
    pub last_prompt_tokens: Option<u64>,
    pub last_cached_input_tokens: Option<u64>,
}

const HOME_USAGE_SEPARATOR: &str = " · ↑";

impl ActiveRun {
    /// Project run totals onto a turn title. Stats titles separate their prefix
    /// from input usage with ` · ↑`; plain titles are preserved as the prefix.
    pub fn home_usage_title(&self, title: Option<&str>) -> String {
        use crate::presentation::{compact_tokens, format_cache_pct, REASONING_PLACEHOLDER_TITLE};
        // A lifecycle placeholder is not an accounting row. Without run totals,
        // retain the real per-turn statistics already supplied by TurnComplete.
        if let Some(title) = title {
            if title == REASONING_PLACEHOLDER_TITLE
                || (title.contains(HOME_USAGE_SEPARATOR)
                    && self.prompt_tokens.is_none()
                    && self.completion_tokens.is_none()
                    && self.reasoning_tokens.is_none()
                    && self.cached_input_tokens.is_none())
            {
                return title.to_owned();
            }
        }
        let title = title
            .filter(|title| !title.trim().is_empty())
            .unwrap_or(REASONING_PLACEHOLDER_TITLE);
        let (prefix, stats) = title
            .split_once(HOME_USAGE_SEPARATOR)
            .unwrap_or((title, ""));
        let mut fields = stats.split(" · ");
        let prompt = fields
            .next()
            .filter(|value| !value.is_empty())
            .unwrap_or("-");
        let remaining: Vec<_> = fields.collect();
        let retained = |marker: &str| {
            remaining
                .iter()
                .find_map(|field| field.strip_prefix(marker))
                .unwrap_or("-")
        };
        let project = |value: Option<u64>, fallback: &str| {
            value.map_or_else(|| fallback.to_owned(), |value| compact_tokens(Some(value)))
        };
        // A cache percentage needs both run counters. A partial run snapshot
        // must not erase the percentage already supplied by the turn.
        let cache = match (self.prompt_tokens, self.cached_input_tokens) {
            (Some(prompt), Some(cached)) => format_cache_pct(Some(prompt), Some(cached)),
            _ => remaining
                .iter()
                .find_map(|field| {
                    field
                        .strip_prefix("Cached input % ")
                        .or_else(|| field.strip_prefix("cache "))
                })
                .unwrap_or("-")
                .to_owned(),
        };
        format!(
            "{prefix}{HOME_USAGE_SEPARATOR}{} · ↓{} · ∴{} · Cached input % {cache}",
            project(self.prompt_tokens, prompt),
            project(self.completion_tokens, retained("↓")),
            project(self.reasoning_tokens, retained("∴")),
        )
    }

    pub fn merge_usage(&mut self, usage: &gremlins::executor::gremlin::RunUsage) {
        if !self.accepts_revision(usage.revision, false) {
            return;
        }
        self.apply_totals(usage, false);
    }

    fn apply_totals(&mut self, usage: &gremlins::executor::gremlin::RunUsage, replace: bool) {
        if replace {
            self.prompt_tokens = None;
            self.completion_tokens = None;
            self.reasoning_tokens = None;
            self.cached_input_tokens = None;
            self.cache_creation_input_tokens = None;
            self.turns = Some(0);
        }
        self.usage_revision = Some(usage.revision);
        self.prompt_tokens = usage.prompt_tokens.or(self.prompt_tokens);
        self.completion_tokens = usage.completion_tokens.or(self.completion_tokens);
        self.reasoning_tokens = usage.reasoning_tokens.or(self.reasoning_tokens);
        self.cached_input_tokens = usage.cached_input_tokens.or(self.cached_input_tokens);
        self.cache_creation_input_tokens = usage
            .cache_creation_input_tokens
            .or(self.cache_creation_input_tokens);
        self.turns = usage
            .turns
            .and_then(|turns| usize::try_from(turns).ok())
            .or(self.turns);
        self.cost_usd = usage.cost_usd.or(self.cost_usd);
    }

    /// Replace cumulative totals without changing live last-turn context.
    /// Preserve known cost when the listing omits it, as `merge_usage` does.
    pub fn replace_usage(&mut self, usage: &gremlins::executor::gremlin::RunUsage) {
        if !self.accepts_revision(usage.revision, false) {
            return;
        }
        self.apply_totals(usage, true);
    }

    fn accepts_revision(&self, revision: u64, strict: bool) -> bool {
        match self.usage_revision {
            Some(current) => revision > current || (!strict && revision == current),
            None => true,
        }
    }

    pub fn apply_pushed_usage(
        &mut self,
        revision: u64,
        mut usage: gremlins::executor::gremlin::RunUsage,
    ) {
        if !self.accepts_revision(revision, true) {
            return;
        }
        usage.revision = revision;
        self.apply_totals(&usage, true);
    }

    pub fn new(status: impl Into<String>) -> Self {
        Self {
            status: status.into(),
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConversationStatus {
    Idle,
    ReadOnly,
    Running,
    Paused,
    Ended,
}

impl ConversationStatus {
    pub fn label(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::ReadOnly => "read-only",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Ended => "ended",
        }
    }
}

/// Stable identifiers and optional human-readable conversation descriptions.
#[derive(Default)]
pub struct ConversationIdentity {
    pub run_id: String,
    pub definition: Option<String>,
    pub stage: Option<String>,
    pub stage_run_id: Option<String>,
}

impl ConversationIdentity {
    fn label_with(&self, fitted_definition: &str, fitted_stage: &str) -> String {
        let mut label = String::from("Gremlin: ");
        if !fitted_definition.is_empty() {
            label.push_str(fitted_definition);
            label.push_str(" · ");
        }
        label.push_str(&self.run_id);
        if !fitted_stage.is_empty() || self.stage_run_id.is_some() {
            label.push_str(" / ");
            label.push_str(fitted_stage);
            if let Some(id) = &self.stage_run_id {
                if !fitted_stage.is_empty() {
                    label.push_str(" · ");
                }
                label.push_str(id);
            }
        }
        label
    }

    /// Sacrifice descriptions before allowing the terminal to clip stable IDs.
    pub(super) fn fitted_label(&self, width: usize) -> String {
        fn prefixes(text: &str) -> Vec<(usize, usize)> {
            let mut columns = 0;
            text.grapheme_indices(true)
                .map(|(start, grapheme)| {
                    columns += grapheme.width();
                    (start + grapheme.len(), columns)
                })
                .collect()
        }

        fn columns(prefixes: &[(usize, usize)]) -> usize {
            prefixes.last().map_or(0, |&(_, width)| width + 3)
        }

        let definition = self.definition.as_deref().unwrap_or("").trim();
        let stage = self.stage.as_deref().unwrap_or("").trim();
        let mut definition_prefixes = prefixes(definition);
        let mut stage_prefixes = prefixes(stage);
        let fixed_width = self.label_with("", "").width();

        while fixed_width + columns(&definition_prefixes) + columns(&stage_prefixes) > width {
            if definition_prefixes.is_empty() && stage_prefixes.is_empty() {
                break;
            }
            if stage_prefixes.is_empty()
                || (!definition_prefixes.is_empty()
                    && columns(&definition_prefixes) >= columns(&stage_prefixes))
            {
                definition_prefixes.pop();
            } else {
                stage_prefixes.pop();
            }
        }

        let definition_end = definition_prefixes.last().map_or(0, |&(end, _)| end);
        let stage_end = stage_prefixes.last().map_or(0, |&(end, _)| end);
        self.label_with(
            definition[..definition_end].trim_end(),
            stage[..stage_end].trim_end(),
        )
    }
}

/// Shared read-only state handed to widget measurement and rendering.
pub struct RenderContext<'a> {
    pub input: &'a str,
    pub cursor: usize,
    pub following_log: Option<&'a str>,
    pub gremlin_count: &'a str,
    pub background_count: usize,
    /// Whether the daemon run table contains a running gremlin.
    /// Computed by the screen without allocating a display collection.
    pub has_running_runs: bool,
    pub project_name: &'a str,
    pub chat_model: Option<&'a str>,
    pub identity: ConversationIdentity,
    pub watch_screen: bool,
    pub target_is_session_chat: bool,
    pub chat_run_id: Option<&'a str>,
    pub retained_chat_usage: Option<&'a gremlins::executor::gremlin::RunUsage>,
    pub conversation_status: ConversationStatus,
    pub active_runs: &'a HashMap<String, ActiveRun>,
    pub watch_ids: Vec<String>,
    pub live_executions: &'a HashMap<String, LiveExecution>,
    pub watch_selection: Option<&'a str>,
    pub watch_following: Option<&'a str>,
    pub watch_tree: Option<&'a super::stage_tree::StageTree>,
    pub watch_follow_error: Option<&'a str>,
    pub completion_preview: Option<&'a str>,
    pub history_search: Option<HistorySearchRender<'a>>,
}

/// Precomputed reverse history search state, independent of its state machine.
pub struct HistorySearchRender<'a> {
    pub failed: bool,
    pub match_text: Option<&'a str>,
}
