use std::collections::HashMap;

use gremlins::definition::StaticDefinition;
use gremlins::events::CorrId;
use gremlins::executor::gremlin::RunListing;

mod conversations;
pub(super) mod lifecycle;

const PENDING_SESSION_ID: &str = "tui-session-pending";
#[cfg(test)]
pub use super::render_context::LiveExecution;
pub use super::render_context::{ActiveRun, ConversationStatus, Target};
#[cfg(test)]
use crate::daemon_client::Execution;
pub(crate) use conversations::{ComposerAction, Conversations, Receipt};

use crate::tui::completion::CompletionState;
use crate::tui::input_buffer::InputBuffer;

/// Find the nearest listed run using the bus's dot-only hierarchy rule.
fn nearest_listed_run(id: &str, listed: impl Fn(&str) -> bool, include_self: bool) -> Option<&str> {
    let exact = include_self.then_some(id);
    exact
        .into_iter()
        .chain(id.rmatch_indices('.').map(|(boundary, _)| &id[..boundary]))
        .find(|ancestor| listed(ancestor) && CorrId::is_self_or_descendant(id, ancestor))
}

fn watch_run_preorder(ids: &[String]) -> Vec<&String> {
    let listed: HashMap<&str, usize> = ids
        .iter()
        .enumerate()
        .map(|(index, id)| (id.as_str(), index))
        .collect();
    let mut children = vec![Vec::new(); ids.len()];
    let mut roots = Vec::new();
    for (index, id) in ids.iter().enumerate() {
        let parent = nearest_listed_run(id, |ancestor| listed.contains_key(ancestor), false)
            .map(|parent| listed[parent]);
        if let Some(parent) = parent {
            children[parent].push(index);
        } else {
            roots.push(index);
        }
    }
    let mut pending: Vec<_> = roots.into_iter().rev().collect();
    let mut ordered = Vec::with_capacity(ids.len());
    while let Some(index) = pending.pop() {
        ordered.push(&ids[index]);
        pending.extend(children[index].iter().rev().copied());
    }
    ordered
}

/// Stable navigation identity shared by Watch state and its viewport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum WatchRow {
    List(String),
    Tree {
        run_id: String,
        key: super::stage_tree::RowKey,
    },
}

/// Application state for the TUI.
///
/// Pure display state, no I/O and no widget ownership. Owned by the event
/// loop and passed immutably to [`screen_app::compose`](crate::tui::screen_app::compose)
/// on each frame. The rendering widgets (transcript, reasoning, tools, input
/// bar, info bar) live in `LiveArea`; `App` only carries the read-only state
/// those widgets consume via their render context.
pub struct App {
    /// Current text in the input bar.
    pub input: InputBuffer,
    /// Cursor byte index into `input` (always on a `char` boundary).
    pub input_cursor: usize,
    /// Inactive composers are moved here, never copied into render state.
    parked_inputs: HashMap<Target, (InputBuffer, usize)>,
    /// Live gremlin state: id → run details.
    pub active_runs: HashMap<String, ActiveRun>,
    pub(super) background: super::background::BackgroundState,
    pub live_executions: lifecycle::LiveExecutions,
    /// Cached project name for the info bar.
    pub project_name: String,
    /// Display-only cache of the active chat gremlin's model, populated by
    /// the daemon's `chat_model` op. The daemon owns the ground truth.
    pub chat_model: Option<String>,
    /// Whether a chat request is currently in-flight (guards against concurrent submissions).
    pub active_request: bool,
    /// Whether `/clear` is currently recreating the session. Guards against
    /// submitting a prompt (or starting a second reset) before the
    /// replacement session socket is installed.
    pub session_recreating: bool,
    pub chat_run_id: Option<String>,
    pub retained_chat_usage: Option<gremlins::executor::gremlin::RunUsage>,
    /// Active screen. Chat is the default; the other variants are full-screen
    /// views entered from slash commands and dismissed with `Esc`.
    pub screen: Screen,
    /// The conversation target currently selected in the UI. The session chat is
    /// the default; watch selects runs or exact invocations.
    pub selected_target: Target,
    conversation_statuses: HashMap<Target, ConversationStatus>,
    /// Routing metadata is independent of which target currently owns the input widget.
    pub conversations: Conversations,
    /// Highlighted gremlin id on the `/watch` screen.
    pub watch_selection: Option<String>,
    /// Gremlin whose inline watch stream pane is open, if any.
    pub watch_following: Option<String>,
    pub watch_tree: Option<super::stage_tree::StageTree>,
    /// Error from the current watch follow, if the dedicated socket died
    /// while the run is still reported as running.
    pub watch_follow_error: Option<String>,
    /// Submitted inputs in chronological order (in-memory only).
    pub input_history: Vec<String>,
    /// Cursor into `input_history`; `None` means editing a fresh line.
    pub history_cursor: Option<usize>,
    /// Terminal width cached for buffer trimming. Updated before each frame.
    pub width: u16,
    /// Active filepath-completion state for the main input bar. The state is
    /// inert (no filesystem access); the completion module owns all I/O.
    pub completion: Option<CompletionState>,
    /// Active skill names for the current session. Populated by `/skill`;
    /// cleared by `/clear`. Sent to the daemon on each chat request.
    pub active_skills: Vec<String>,
    /// Active reverse history search state (Ctrl+R). When `Some`, the
    /// input bar renders the search prompt instead of the normal chevron.
    pub history_search: Option<HistorySearch>,
}

/// Interactive reverse history search state (Ctrl+R).
///
/// During search, `App::input` holds the incremental query string and
/// `App::input_cursor` tracks position within it. The pre-search input is
/// saved so it can be restored on cancel.
pub struct HistorySearch {
    /// Indices into `input_history` that match the query, newest first.
    matches: Vec<usize>,
    /// Current position within `matches` (0 = first / newest match).
    position: usize,
    /// Saved input buffer (text + substitutions) before search started,
    /// restored on cancel.
    saved_input: InputBuffer,
    /// Cursor position snapshotted before search started.
    saved_cursor: usize,
}

impl HistorySearch {
    /// Forget the underlying draft without disturbing the incremental search.
    pub(super) fn clear_saved_draft(&mut self) {
        self.saved_input.clear();
        self.saved_cursor = 0;
    }

    /// Whether no history entries match the current query.
    pub fn is_failed(&self) -> bool {
        self.matches.is_empty()
    }
}

/// Which full screen is currently active.
///
/// Chat is the default. The other variants are entered from slash commands
/// and dismissed by `Esc` (or the first `Ctrl+C` press), which always
/// returns to [`Screen::Chat`]. Screen-local widget state (watch log lines)
/// lives in `LiveArea`'s screen view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Screen {
    /// The normal chat transcript with the main input bar.
    Chat,
    /// Full-screen gremlins watch table.
    Runs,
}

impl Screen {
    /// Each non-chat screen is a full-screen view.
    pub fn is_chat(&self) -> bool {
        matches!(self, Screen::Chat)
    }
}

impl App {
    pub fn new() -> Self {
        let project_name = gremlins::config::project_root()
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "?".to_string());

        Self {
            input: InputBuffer::new(),
            input_cursor: 0,
            parked_inputs: HashMap::new(),
            active_runs: HashMap::new(),
            background: super::background::BackgroundState::default(),
            live_executions: HashMap::new(),
            project_name,
            chat_model: None,
            active_request: false,
            session_recreating: false,
            chat_run_id: Some(PENDING_SESSION_ID.to_owned()),
            retained_chat_usage: None,
            screen: Screen::Chat,
            selected_target: Target::from_run(PENDING_SESSION_ID),
            conversation_statuses: HashMap::new(),
            conversations: Conversations::default(),
            watch_selection: None,
            watch_following: None,
            watch_tree: None,
            watch_follow_error: None,
            input_history: Vec::new(),
            history_cursor: None,
            width: 80,
            completion: None,
            active_skills: Vec::new(),
            history_search: None,
        }
    }

    /// The session reservation, with a local placeholder before startup installs it.
    pub fn session_chat_target(&self) -> Target {
        self.conversations.session_chat_target().clone()
    }

    pub fn is_session_chat(&self, target: &Target) -> bool {
        target == self.conversations.session_chat_target()
    }

    /// Install a new session identity, retiring the previous session's ownership.
    pub fn set_chat_run_id(&mut self, run_id: String) {
        let changed = self.chat_run_id.as_deref() != Some(&run_id);
        if changed {
            self.background.reset();
            self.retained_chat_usage = None;
        }
        self.conversations
            .set_session_chat_target(Target::from_run(run_id.clone()));
        self.chat_run_id = Some(run_id);
        if changed {
            self.reconcile_watch_live();
        }
    }

    /// Install an authoritative enqueue identity without retiring the acknowledged turn.
    pub fn migrate_chat_run_id(&mut self, run_id: String) {
        let old = self.session_chat_target();
        let new = Target::from_run(run_id.clone());
        if old == new {
            return;
        }
        self.retained_chat_usage = None;
        self.background.reset();
        let status = self.conversation_status(&old);
        self.conversation_statuses.remove(&old);
        self.conversation_statuses.insert(new.clone(), status);
        if self.selected_target == old {
            if let Some((input, cursor)) = self.parked_inputs.remove(&new) {
                self.input = input;
                self.input_cursor = cursor;
            }
            self.selected_target = new.clone();
        } else if let Some(draft) = self.parked_inputs.remove(&old) {
            if self.selected_target != new {
                self.parked_inputs.entry(new.clone()).or_insert(draft);
            }
        }
        if self.watch_selection.as_deref() == self.chat_run_id.as_deref() {
            self.watch_selection = Some(run_id.clone());
        }
        self.chat_run_id = Some(run_id);
        self.conversations.migrate_session_chat_target(new);
        self.reconcile_watch_live();
    }

    pub fn set_conversation_status(&mut self, target: Target, status: ConversationStatus) {
        self.conversation_statuses.insert(target, status);
    }

    pub fn conversation_status(&self, target: &Target) -> ConversationStatus {
        self.conversation_statuses
            .get(target)
            .copied()
            .unwrap_or_else(|| {
                if self.is_session_chat(target) {
                    if self.is_session_chat(&self.selected_target) && self.active_request {
                        ConversationStatus::Running
                    } else {
                        ConversationStatus::Idle
                    }
                } else {
                    ConversationStatus::ReadOnly
                }
            })
    }

    pub fn replace_input(&mut self, text: &str) {
        self.input.replace_all(text);
    }

    pub fn add_input_substitution(&mut self, span: std::ops::Range<usize>, value: String) {
        self.input.add_substitution(span, value);
    }

    pub fn clear_input(&mut self) {
        self.input.clear();
        self.input_cursor = 0;
    }

    pub fn take_input(&mut self) -> InputBuffer {
        let input = std::mem::take(&mut self.input);
        self.input_cursor = 0;
        input
    }

    pub fn select_composer(&mut self, target: Target) {
        let next = self.parked_inputs.remove(&target).unwrap_or_default();
        let previous = std::mem::replace(&mut self.selected_target, target);
        let input = std::mem::replace(&mut self.input, next.0);
        let cursor = std::mem::replace(&mut self.input_cursor, next.1);
        if !input.is_empty() {
            self.parked_inputs.insert(previous, (input, cursor));
        }
    }

    pub fn clear_composer(&mut self, target: &Target) {
        if &self.selected_target == target {
            if let Some(search) = &mut self.history_search {
                search.clear_saved_draft();
            } else {
                self.clear_input();
                self.clear_completion();
            }
        } else {
            self.parked_inputs.remove(target);
        }
    }

    pub fn finish_delivery(&mut self, id: u64, result: Result<(), String>) -> Option<Receipt> {
        self.conversations.finish(id, result)
    }

    /// Number of active (running) gremlins.
    pub fn gremlin_count_str(&self) -> String {
        let count = self
            .active_runs
            .values()
            .filter(|r| r.status == "running")
            .count();
        count.to_string()
    }

    /// Cached project name.
    pub fn project_name_str(&self) -> &str {
        &self.project_name
    }

    pub(crate) fn run_with_retained_usage(&mut self, id: &str) -> &mut ActiveRun {
        let retained = (self.chat_run_id.as_deref() == Some(id))
            .then_some(self.retained_chat_usage.as_ref())
            .flatten();
        let count = self.active_runs.len();
        self.active_runs.entry(id.to_owned()).or_insert_with(|| {
            let mut run = ActiveRun::default();
            if let Some(usage) = retained {
                run.merge_usage(usage);
            }
            run
        });
        if self.active_runs.len() != count {
            self.reconcile_watch_live();
        }
        self.active_runs.get_mut(id).expect("run was inserted")
    }

    /// Insert or merge a typed persisted run listing.
    pub fn upsert_run_from_listing(&mut self, listing: &RunListing) -> &mut ActiveRun {
        let view = &listing.view;
        let project_name = self.project_name.clone();
        let run = self.run_with_retained_usage(&view.id);
        for (target, value) in [
            (&mut run.status, &view.status),
            (&mut run.stage, &view.stage),
            (&mut run.definition, &view.definition),
        ] {
            if !value.is_empty() {
                target.clone_from(value);
            }
        }
        if !view.project_root.as_os_str().is_empty() {
            run.project = view.project_root.to_string_lossy().into_owned();
        } else if run.project.is_empty() {
            run.project.clone_from(&project_name);
        }
        run.replace_timing(view);
        run.merge_usage(&view.usage);
        run
    }

    pub fn refresh_run_from_listing(&mut self, listing: &RunListing) {
        let run = if let Some(run) = self.active_runs.get_mut(&listing.view.id) {
            run.status.clone_from(&listing.view.status);
            run.replace_timing(&listing.view);
            run
        } else {
            self.upsert_run_from_listing(listing)
        };
        run.replace_usage(&listing.view.usage);
    }

    /// Update state when a run starts. If a placeholder was already inserted
    /// by an early `TokenUsage` event, merge into it instead of overwriting.
    pub fn on_run_started(&mut self, id: String, definition: String, stage: String) {
        if self.chat_run_id.as_deref() == Some(&id) && self.retained_chat_usage.is_some() {
            self.run_with_retained_usage(&id);
        }
        use std::collections::hash_map::Entry;
        match self.active_runs.entry(id) {
            Entry::Occupied(mut e) => {
                let run = e.get_mut();
                run.status = "running".to_string();
                run.ended_at.clear();
                run.stage = stage;
                run.definition = definition;
                if run.project.is_empty() {
                    run.project = self.project_name.clone();
                }
            }
            Entry::Vacant(e) => {
                e.insert(ActiveRun {
                    status: "running".to_string(),
                    stage,
                    sub_stage: String::new(),
                    definition,
                    project: self.project_name.clone(),
                    started_at: String::new(),
                    ended_at: String::new(),
                    usage_revision: None,
                    prompt_tokens: None,
                    completion_tokens: None,
                    reasoning_tokens: None,
                    cached_input_tokens: None,
                    cache_creation_input_tokens: None,
                    turns: None,
                    cost_usd: None,
                    last_prompt_tokens: None,
                    last_cached_input_tokens: None,
                });
                self.reconcile_watch_live();
            }
        }
        self.ensure_watch_selection();
    }

    /// Update state when a run completes.
    pub fn on_run_completed(&mut self, id: String) {
        self.update_run_status(&id, "done");
    }

    /// Update state when a run is stopped by the operator.
    pub fn on_run_stopped(&mut self, id: String) {
        self.update_run_status(&id, "stopped");
    }

    /// Update state when a run fails.
    pub fn on_run_failed(&mut self, id: String) {
        self.update_run_status(&id, "failed");
    }

    /// Remove a run from the watch table entirely (the gremlin was rm'd).
    pub fn on_run_removed(&mut self, id: &str) {
        let listed_count = self.active_runs.len();
        let live_count = self.live_executions.len();
        if let Some(run) = self.active_runs.remove(id) {
            if self.chat_run_id.as_deref() == Some(id) {
                self.retained_chat_usage = Some(gremlins::executor::gremlin::RunUsage {
                    revision: run.usage_revision.unwrap_or(0),
                    prompt_tokens: run.prompt_tokens,
                    completion_tokens: run.completion_tokens,
                    reasoning_tokens: run.reasoning_tokens,
                    cached_input_tokens: run.cached_input_tokens,
                    cache_creation_input_tokens: run.cache_creation_input_tokens,
                    turns: run.turns.map(|turns| turns as u64),
                    cost_usd: run.cost_usd,
                });
            }
        }
        self.live_executions
            .retain(|_, execution| execution.run_id != id);
        if self.watch_selection.as_deref() == Some(id) {
            self.watch_selection = None;
        }
        if self.watch_following.as_deref() == Some(id) {
            self.watch_following = None;
            self.watch_follow_error = None;
        }
        if self.active_runs.len() != listed_count || self.live_executions.len() != live_count {
            self.reconcile_watch_live();
        }
        self.ensure_watch_selection();
    }

    /// Update the stage of an existing run in-place.
    pub fn on_stage_transition(&mut self, id: String, stage: String, sub_stage: Option<String>) {
        if let Some(run) = self.active_runs.get_mut(&id) {
            run.stage = stage;
            run.sub_stage = sub_stage.unwrap_or_default();
        }
    }

    /// Update only last-turn context from a live `TokenUsage` event.
    /// Cumulative totals come from persisted listings. Early events create a placeholder.
    pub fn on_token_usage(
        &mut self,
        id: String,
        last_prompt_tokens: Option<u64>,
        last_cached_input_tokens: Option<u64>,
    ) {
        if self.chat_run_id.as_deref() == Some(&id) && self.retained_chat_usage.is_some() {
            self.run_with_retained_usage(&id);
        }
        use std::collections::hash_map::Entry;
        match self.active_runs.entry(id) {
            Entry::Occupied(mut e) => {
                let run = e.get_mut();
                // Completed-turn updates replace both fields atomically
                // so a turn with (prompt, None) doesn't combine with a
                // stale cached value from the previous turn.
                // Terminal-finalize / resync snapshots send None for
                // both fields and fall through to the .or() path below.
                if last_prompt_tokens.is_some() {
                    run.last_prompt_tokens = last_prompt_tokens;
                    run.last_cached_input_tokens = last_cached_input_tokens;
                } else {
                    run.last_prompt_tokens = last_prompt_tokens.or(run.last_prompt_tokens);
                    run.last_cached_input_tokens =
                        last_cached_input_tokens.or(run.last_cached_input_tokens);
                }
            }
            Entry::Vacant(e) => {
                e.insert(ActiveRun {
                    status: "running".to_string(),
                    stage: String::new(),
                    sub_stage: String::new(),
                    definition: String::new(),
                    project: self.project_name.clone(),
                    last_prompt_tokens,
                    last_cached_input_tokens,
                    ..Default::default()
                });
                self.reconcile_watch_live();
                self.ensure_watch_selection();
            }
        }
    }

    pub(crate) fn update_run_status(&mut self, id: &str, status: &str) {
        let run = self.run_with_retained_usage(id);
        if run.status != status {
            run.ended_at.clear();
            run.status = status.to_owned();
        }
        self.ensure_watch_selection();
    }

    // ── Screen helpers ──────────────────────────────────────────────

    /// Enter the full-screen runs table.
    pub fn show_runs(&mut self) {
        self.screen = Screen::Runs;
        self.watch_following = None;
        self.watch_follow_error = None;
        self.ensure_watch_selection();
    }

    /// Apply valid live lifecycle boundaries immediately.
    pub fn observe_lifecycle_frame(&mut self, frame: &serde_json::Value) {
        let count = self.live_executions.len();
        if lifecycle::apply_boundary(&mut self.live_executions, frame) {
            if self.live_executions.len() != count {
                self.reconcile_watch_live();
            }
            self.ensure_watch_selection();
        }
    }

    /// Preorder of tracked runs beneath their nearest listed bus ancestor.
    /// Roots and siblings retain running-first, then name order; invocations
    /// stay immediately beneath their own run.
    ///
    /// Done/failed/stopped runs stay in the table so a run that just failed
    /// doesn't vanish at the moment it's most interesting to inspect. The
    /// selection falls back to the first non-running id when nothing is
    /// running, so the table never points at nothing.
    pub fn watch_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.active_runs.keys().cloned().collect();
        if let Some(id) = &self.chat_run_id {
            if !self.active_runs.contains_key(id) {
                ids.push(id.clone());
            }
        }
        // Sort by status before building the tree, so roots and siblings
        // retain running-first, then name order regardless of HashMap order.
        ids.sort_by(|a, b| {
            let ra = self
                .active_runs
                .get(a)
                .map(|r| r.status.as_str())
                .unwrap_or_default();
            let rb = self
                .active_runs
                .get(b)
                .map(|r| r.status.as_str())
                .unwrap_or_default();
            let running = |s: &str| s != "running";
            running(ra).cmp(&running(rb)).then_with(|| a.cmp(b))
        });
        let mut grouped: HashMap<&str, Vec<String>> = HashMap::new();
        let mut orphans = Vec::new();
        for (key, execution) in &self.live_executions {
            if let Some(owner) = self.live_owner(&execution.run_id) {
                grouped.entry(owner).or_default().push(key.clone());
            } else {
                orphans.push(key.clone());
            }
        }
        let mut rows = Vec::new();
        for id in watch_run_preorder(&ids) {
            let mut children = grouped.remove(id.as_str()).unwrap_or_default();
            rows.push(id.clone());
            children.sort();
            rows.extend(children);
        }
        orphans.sort();
        rows.extend(orphans);
        rows
    }

    fn live_owner<'a>(&self, source: &'a str) -> Option<&'a str> {
        nearest_listed_run(
            source,
            |id| self.active_runs.contains_key(id) || self.chat_run_id.as_deref() == Some(id),
            true,
        )
    }

    fn live_tree_targets(&self, run_id: &str) -> Vec<Target> {
        self.live_executions
            .values()
            .filter(|execution| match self.live_owner(&execution.run_id) {
                Some(owner) => owner == run_id,
                None => execution.run_id == run_id,
            })
            .map(|execution| execution.target())
            .collect()
    }

    pub(super) fn open_watch_follow(&mut self, id: String) {
        self.watch_tree = Some(super::stage_tree::StageTree::new(id.clone()));
        self.watch_following = Some(id);
        self.watch_follow_error = None;
        self.reconcile_watch_live();
    }

    pub(super) fn reconcile_watch_live(&mut self) {
        let Some(run_id) = self.watch_following.as_deref() else {
            return;
        };
        let targets = self.live_tree_targets(run_id);
        if let Some(tree) = &mut self.watch_tree {
            if tree.run_id == run_id {
                tree.reconcile_live(targets);
            }
        }
    }

    pub fn watch_target(&self) -> Option<Target> {
        if let Some(run_id) = &self.watch_following {
            let tree = self.watch_tree.as_ref()?;
            if tree.run_id != *run_id {
                return None;
            }
            let target = tree.cursor_target()?;
            if matches!(tree.cursor, super::stage_tree::RowKey::Live { .. })
                && !self.live_tree_targets(run_id).contains(&target)
            {
                return None;
            }
            return Some(target);
        }
        let key = self.watch_selection.as_deref()?;
        if let Some(execution) = self.live_executions.get(key) {
            return Some(execution.target());
        }
        self.watch_run_id(key)?;
        Some(Target::from_run(key))
    }

    pub fn watch_run_id<'a>(&'a self, key: &'a str) -> Option<&'a str> {
        self.live_executions
            .get(key)
            .map(|execution| execution.run_id.as_str())
            .or_else(|| {
                (self.active_runs.contains_key(key) || self.chat_run_id.as_deref() == Some(key))
                    .then_some(key)
            })
    }

    /// Ensure the watch selection points at a listed gremlin, choosing the
    /// first sorted id (running first) when the selection is absent or stale.
    pub fn watch_clock_running(&self) -> bool {
        if self.screen.is_chat() {
            return false;
        }
        match self.watch_following.as_deref() {
            None => self.active_runs.values().any(|run| run.status == "running"),
            Some(id) => self
                .active_runs
                .get(id)
                .is_some_and(|run| run.status == "running"),
        }
    }

    pub fn ensure_watch_selection(&mut self) {
        let ids = self.watch_ids();
        if ids.is_empty() {
            self.watch_selection = None;
            return;
        }
        let stale = self
            .watch_selection
            .as_ref()
            .map(|selected| !ids.contains(selected))
            .unwrap_or(true);
        if stale {
            self.watch_selection = Some(ids[0].clone());
        }
    }

    pub fn apply_watch_definition(
        &mut self,
        subscription_ok: bool,
        id: &str,
        result: Result<Box<StaticDefinition>, String>,
        history: super::store_queries::WatchHistory,
    ) {
        if !subscription_ok || self.watch_following.as_deref() != Some(id) {
            return;
        }
        if let Some(tree) = &mut self.watch_tree {
            match result {
                Ok(definition) => {
                    tree.load(&definition);
                    tree.set_tries(history.tries.as_ref());
                    // Live updates observed meanwhile take precedence.
                    tree.seed(history.statuses);
                }
                Err(error) => {
                    tree.fail_load();
                    self.watch_follow_error = Some(error);
                }
            }
        }
    }

    pub(super) fn apply_watch_boundaries(
        &mut self,
        subscription_ok: bool,
        id: &str,
        generation: u64,
        result: Result<super::stage_tree::TreeStatuses, String>,
    ) {
        if !subscription_ok || self.watch_following.as_deref() != Some(id) {
            return;
        }
        if let (Some(tree), Ok(history)) = (&mut self.watch_tree, result) {
            tree.refresh(generation, history);
        }
    }

    pub(super) fn apply_watch_usage(
        &mut self,
        subscription_ok: bool,
        id: &str,
        result: Result<super::store_queries::WatchUsage, String>,
    ) {
        if !subscription_ok || self.watch_following.as_deref() != Some(id) {
            return;
        }
        if let Some(tree) = &mut self.watch_tree {
            tree.finish_usage();
            match result {
                Ok(usage) => {
                    tree.apply_usage(usage.revision, usage.totals);
                }
                Err(error) => log::warn!("watch usage for {id}: {error}"),
            }
        }
    }

    pub fn apply_watch_tries(
        &mut self,
        subscription_ok: bool,
        id: &str,
        tries: Option<serde_json::Value>,
    ) {
        if !subscription_ok || self.watch_following.as_deref() != Some(id) {
            return;
        }
        if let Some(tree) = &mut self.watch_tree {
            tree.set_tries(tries.as_ref());
        }
    }

    pub(super) fn watch_cursor_jump(&mut self, row: WatchRow) {
        match row {
            WatchRow::List(id) if self.watch_following.is_none() => {
                if self.watch_ids().contains(&id) {
                    self.watch_selection = Some(id);
                }
            }
            WatchRow::Tree { run_id, key } if self.watch_following.as_ref() == Some(&run_id) => {
                if let Some(tree) = &mut self.watch_tree {
                    if tree.run_id == run_id && tree.rows.iter().any(|row| row.key == key) {
                        tree.cursor = key;
                    }
                }
            }
            _ => {}
        }
    }

    pub fn watch_cursor_move(&mut self, delta: i32) {
        if self.watch_following.is_some() {
            if let Some(tree) = &mut self.watch_tree {
                tree.move_cursor(delta);
            }
        } else {
            self.watch_move(delta);
        }
    }

    /// Move the watch selection through the stable-sorted id list.
    pub fn watch_move(&mut self, delta: i32) {
        let ids = self.watch_ids();
        if ids.is_empty() {
            self.watch_selection = None;
            return;
        }
        let current = self
            .watch_selection
            .as_ref()
            .and_then(|selected| ids.iter().position(|id| id == selected))
            .unwrap_or(0);
        let next = (current as i64 + delta as i64).clamp(0, (ids.len() - 1) as i64);
        self.watch_selection = Some(ids[next as usize].clone());
    }

    /// Exit any non-chat screen and return to chat. Returns `true` when a
    /// full-screen view was actually dismissed.
    pub fn exit_screen(&mut self) -> bool {
        if self.screen.is_chat() {
            false
        } else {
            self.screen = Screen::Chat;
            true
        }
    }

    // ── Completion helpers ──────────────────────────────────────

    /// Store a fresh completion state.
    pub fn set_completion(&mut self, state: CompletionState) {
        self.completion = Some(state);
    }

    /// Advance to the next completion candidate.
    pub fn completion_advance(&mut self) {
        if let Some(state) = &mut self.completion {
            state.advance();
        }
    }

    /// Rewind to the previous completion candidate.
    pub fn completion_rewind(&mut self) {
        if let Some(state) = &mut self.completion {
            state.rewind();
        }
    }

    /// Drop the active completion preview while preserving path
    /// substitutions.
    ///
    /// Used by ordinary edit/cursor keys. The editing operations in
    /// [`InputBuffer`] already invalidate any substitution they cross, so
    /// dismissing the preview must not wipe unrelated resolved paths.
    pub fn dismiss_completion(&mut self) {
        self.completion = None;
    }

    /// Drop any active completion state and all path substitutions.
    ///
    /// Used on input-bar resets (hard cancel, Esc, `/clear`, search entry,
    /// submission) where the buffer is being replaced wholesale.
    pub fn clear_completion(&mut self) {
        self.completion = None;
        self.input.clear_substitutions();
    }

    /// Update the active completion's replaced span to the given range.
    /// Used after each candidate/prefix insert so the next Tab/BackTab
    /// replaces exactly the text that was inserted.
    pub fn update_completion_span(&mut self, span: std::ops::Range<usize>) {
        if let Some(state) = &mut self.completion {
            state.span = span;
        }
    }

    /// Derive the paint-only suffix for the currently selected completion
    /// candidate: the untyped remainder that appears dimmed after the real
    /// input. Returns `None` when completion is inactive or the current
    /// candidate no longer extends the replaced path word.
    pub fn completion_preview_suffix(&self) -> Option<&str> {
        let state = self.completion.as_ref()?;
        let candidate = state.current();
        // The candidate replaces the path word at `state.span`, which may be
        // preceded by command/argument text. Compare against that slice (the
        // currently inserted text) rather than the whole input buffer.
        let inserted = self.input.get(state.span.start..state.span.end)?;
        let suffix = candidate.strip_prefix(inserted)?;
        (!suffix.is_empty()).then_some(suffix)
    }

    // ── Cursor editing helpers ────────────────────────────────────

    /// Move the cursor one grapheme/char left, clamped to a `char` boundary.
    pub fn cursor_left(&mut self) {
        if self.input_cursor == 0 {
            return;
        }
        let mut idx = self.input_cursor;
        idx -= 1;
        while idx > 0 && !self.input.is_char_boundary(idx) {
            idx -= 1;
        }
        self.input_cursor = idx;
    }

    /// Move the cursor one grapheme/char right, clamped to a `char` boundary.
    pub fn cursor_right(&mut self) {
        if self.input_cursor >= self.input.len() {
            return;
        }
        let mut idx = self.input_cursor;
        idx += 1;
        while idx < self.input.len() && !self.input.is_char_boundary(idx) {
            idx += 1;
        }
        self.input_cursor = idx;
    }

    /// Jump the cursor to the start of the line.
    pub fn cursor_home(&mut self) {
        self.input_cursor = 0;
    }

    /// Jump the cursor to the end of the line.
    pub fn cursor_end(&mut self) {
        self.input_cursor = self.input.len();
    }

    /// Insert `ch` at the cursor, keeping the cursor on a `char` boundary.
    pub fn insert_char(&mut self, ch: char) {
        let idx = self.input_cursor.min(self.input.len());
        self.input.insert_char(idx, ch);
        self.input_cursor = idx + ch.len_utf8();
    }

    /// Delete the character *before* the cursor (backspace).
    pub fn delete_before_cursor(&mut self) {
        if self.input_cursor == 0 {
            return;
        }
        let mut start = self.input_cursor;
        start -= 1;
        while start > 0 && !self.input.is_char_boundary(start) {
            start -= 1;
        }
        self.input.delete_range(start..self.input_cursor);
        self.input_cursor = start;
    }

    /// Delete the character *at* the cursor (delete key).
    pub fn delete_at_cursor(&mut self) {
        if self.input_cursor >= self.input.len() {
            return;
        }
        let mut end = self.input_cursor;
        end += 1;
        while end < self.input.len() && !self.input.is_char_boundary(end) {
            end += 1;
        }
        self.input.delete_range(self.input_cursor..end);
    }

    /// Replace the completion span with `replacement` and move the cursor to
    /// the end of the replacement. The span must lie on `char` boundaries.
    ///
    /// [`InputBuffer::replace_range`] drops any substitution overlapping the
    /// span and shifts later substitutions, so the caller only has to record
    /// the fresh substitution for `replacement` afterwards.
    pub fn replace_input_span(&mut self, span: std::ops::Range<usize>, replacement: String) {
        debug_assert!(self.input.is_char_boundary(span.start));
        debug_assert!(self.input.is_char_boundary(span.end));
        self.input.replace_range(span.clone(), &replacement);
        self.input_cursor = span.start + replacement.len();
    }

    /// Reset the cursor to the end of the current input (e.g. after history
    /// recall or editor write-back).
    pub fn reset_cursor_to_end(&mut self) {
        self.input_cursor = self.input.len();
    }

    // ── Input history helpers ───────────────────────────────────────

    /// Maximum number of entries retained in `input_history` (and thus on
    /// disk); older entries are dropped when the cap is exceeded.
    pub const HISTORY_CAP: usize = 500;

    /// Append a submitted input to history and reset the cursor.
    ///
    /// Consecutive duplicates are suppressed (re-submitting the same prompt
    /// does not spam history), and the buffer is capped at
    /// [`Self::HISTORY_CAP`] entries, dropping the oldest when exceeded.
    ///
    /// Returns `true` when the history actually changed (an entry was
    /// appended or dropped), so callers can skip redundant persistence.
    pub fn push_history(&mut self, line: String) -> bool {
        if self.input_history.last() == Some(&line) {
            self.history_cursor = None;
            return false;
        }
        self.input_history.push(line);
        if self.input_history.len() > Self::HISTORY_CAP {
            let excess = self.input_history.len() - Self::HISTORY_CAP;
            self.input_history.drain(..excess);
        }
        self.history_cursor = None;
        true
    }

    /// Move backward through history (older entries). Returns the selected
    /// entry, or `None` when there is no history.
    pub fn history_up(&mut self) -> Option<&str> {
        if self.input_history.is_empty() {
            return None;
        }
        let next = match self.history_cursor {
            None => self.input_history.len() - 1,
            Some(0) => 0,
            Some(n) => n - 1,
        };
        self.history_cursor = Some(next);
        self.input_history.get(next).map(|s| s.as_str())
    }

    // ── Reverse history search (Ctrl+R) ─────────────────────────

    /// Enter reverse history search mode. Snapshots the current input and
    /// builds the initial match list (every history entry, newest first).
    /// The input bar becomes the incremental query editor; `input` holds
    /// the query string and `input_cursor` sits at its end.
    pub fn enter_search(&mut self) {
        self.clear_completion();
        let saved_input = std::mem::take(&mut self.input);
        self.input.clear();
        let saved_cursor = self.input_cursor;
        self.input_cursor = 0;
        let matches: Vec<usize> = (0..self.input_history.len()).rev().collect();
        self.history_search = Some(HistorySearch {
            matches,
            position: 0,
            saved_input,
            saved_cursor,
        });
    }

    /// Append `ch` to the search query and rebuild the match list.
    pub fn search_push_char(&mut self, ch: char) {
        let Some(_search) = &self.history_search else {
            return;
        };
        self.input.insert_char(self.input.len(), ch);
        self.input_cursor = self.input.len();
        self.rebuild_search_matches();
    }

    /// Remove the last character from the search query and rebuild matches.
    pub fn search_backspace(&mut self) {
        let Some(_search) = &self.history_search else {
            return;
        };
        if !self.input.is_empty() {
            let end = self.input.len();
            let mut start = end - 1;
            while start > 0 && !self.input.is_char_boundary(start) {
                start -= 1;
            }
            self.input.delete_range(start..end);
        }
        self.input_cursor = self.input.len();
        self.rebuild_search_matches();
    }

    /// Cycle to the next (older) match, wrapping around to the newest.
    pub fn search_next(&mut self) {
        let Some(search) = &mut self.history_search else {
            return;
        };
        if !search.matches.is_empty() {
            search.position = (search.position + 1) % search.matches.len();
        }
    }

    /// Cancel search: restore the saved input and clear search state.
    pub fn cancel_search(&mut self) {
        let Some(search) = self.history_search.take() else {
            return;
        };
        self.input = search.saved_input;
        self.input_cursor = search.saved_cursor;
    }

    /// Accept the current match: fill the input bar with the matched entry
    /// but do **not** submit it. Returns to normal editing mode.
    pub fn accept_search(&mut self) {
        let Some(search) = self.history_search.take() else {
            return;
        };
        if let Some(&idx) = search.matches.get(search.position) {
            if let Some(entry) = self.input_history.get(idx) {
                self.input.replace_all(entry);
                self.input_cursor = self.input.len();
                return;
            }
        }
        // No match selected — restore saved input.
        self.input = search.saved_input;
        self.input_cursor = search.saved_cursor;
    }

    /// Return the current search match text, if any.
    pub fn search_match_text(&self) -> Option<&str> {
        let search = self.history_search.as_ref()?;
        let idx = search.matches.get(search.position)?;
        self.input_history.get(*idx).map(|s| s.as_str())
    }

    /// Rebuild the match list from the current query (which is `self.input`).
    fn rebuild_search_matches(&mut self) {
        let Some(search) = &mut self.history_search else {
            return;
        };
        let query_lower = self.input.text().to_lowercase();
        search.matches = self
            .input_history
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, entry)| entry.to_lowercase().contains(&query_lower))
            .map(|(i, _)| i)
            .collect();
        search.position = 0;
    }

    /// Move forward through history (toward a fresh line). Returns the
    /// selected entry, or `None` when past the newest entry (fresh line).
    pub fn history_down(&mut self) -> Option<&str> {
        match self.history_cursor {
            None => None,
            Some(n) if n + 1 < self.input_history.len() => {
                self.history_cursor = Some(n + 1);
                self.input_history.get(n + 1).map(|s| s.as_str())
            }
            Some(_) => {
                self.history_cursor = None;
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn removal_retains_unrevisioned_measured_usage_and_unrelated_updates_preserve_it() {
        let mut app = super::App::new();
        app.set_chat_run_id("chat".into());
        app.active_runs.insert(
            "chat".into(),
            super::ActiveRun {
                prompt_tokens: Some(0),
                completion_tokens: Some(20),
                reasoning_tokens: Some(5),
                cached_input_tokens: Some(0),
                cache_creation_input_tokens: Some(2),
                turns: Some(3),
                cost_usd: Some(0.25),
                ..Default::default()
            },
        );
        app.on_run_removed("chat");
        app.on_run_removed("chat");
        let retained = app.retained_chat_usage.unwrap();
        assert_eq!(retained.revision, 0);
        assert_eq!(retained.prompt_tokens, Some(0));
        assert_eq!(retained.completion_tokens, Some(20));
        assert_eq!(retained.reasoning_tokens, Some(5));
        assert_eq!(retained.cached_input_tokens, Some(0));
        assert_eq!(retained.cache_creation_input_tokens, Some(2));
        assert_eq!(retained.turns, Some(3));
        assert_eq!(retained.cost_usd, Some(0.25));
        let mut unrelated = listing();
        unrelated.view.definition = "renamed".into();
        app.upsert_run_from_listing(&unrelated);
        app.on_run_removed(&unrelated.view.id);
        assert_eq!(
            app.retained_chat_usage.as_ref().unwrap().completion_tokens,
            Some(20)
        );
        app.on_run_started("chat".into(), "chat".into(), "work".into());
        assert_eq!(app.active_runs["chat"].completion_tokens, Some(20));
        assert_eq!(app.active_runs["chat"].usage_revision, Some(0));
        app.set_chat_run_id("replacement".into());
        assert!(app.retained_chat_usage.is_none());
    }

    fn listing() -> super::RunListing {
        use gremlins::definition::StaticDefinition;
        use gremlins::executor::gremlin::{Gremlin, GremlinConfig};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("demo.json");
        std::fs::write(&path, r#"{"default_model": "cmd/true", "stages": []}"#).unwrap();
        let definition =
            StaticDefinition::from_expanded_bytes(&std::fs::read(&path).unwrap(), None, None)
                .unwrap();
        let gremlin = Gremlin::init(
            "listing-test",
            &path,
            &definition,
            &std::collections::HashMap::new(),
            None,
            &GremlinConfig {
                ephemeral: true,
                ..Default::default()
            },
        )
        .unwrap();
        let mut view = gremlin.status_view();
        view.id = "listed".into();
        view.status.clear();
        view.stage.clear();
        view.definition.clear();
        view.project_root.clear();
        view.usage = Default::default();
        super::RunListing {
            root_stage: String::new(),
            view,
            launch_cmd: String::new(),
        }
    }

    #[test]
    fn typed_listing_merges_usage_and_preserves_missing_fields() {
        use gremlins::executor::gremlin::RunUsage;
        let mut app = super::App::new();
        app.project_name = "fallback".into();
        let mut listing = listing();
        listing.view.status = "running".into();
        listing.view.stage = "work".into();
        listing.view.definition = "demo".into();
        listing.view.project_root = "/listed/project".into();
        listing.view.usage = RunUsage {
            prompt_tokens: Some(100),
            completion_tokens: Some(50),
            reasoning_tokens: Some(20),
            cached_input_tokens: Some(30),
            cache_creation_input_tokens: Some(10),
            turns: Some(2),
            cost_usd: Some(0.5),
            revision: 0,
        };
        app.upsert_run_from_listing(&listing);
        let run = app.active_runs.get_mut("listed").unwrap();
        run.sub_stage = "live-substage".into();
        run.last_prompt_tokens = Some(40);
        run.last_cached_input_tokens = Some(15);
        listing.view.status.clear();
        listing.view.stage.clear();
        listing.view.definition.clear();
        listing.view.project_root.clear();
        listing.view.usage = RunUsage {
            completion_tokens: Some(0),
            cost_usd: Some(0.0),
            ..Default::default()
        };
        app.upsert_run_from_listing(&listing);
        let run = &app.active_runs["listed"];
        assert_eq!(run.status, "running");
        assert_eq!(run.stage, "work");
        assert_eq!(run.definition, "demo");
        assert_eq!(run.project, "/listed/project");
        assert_eq!(run.sub_stage, "live-substage");
        assert_eq!(run.prompt_tokens, Some(100));
        assert_eq!(run.completion_tokens, Some(0));
        assert_eq!(run.reasoning_tokens, Some(20));
        assert_eq!(run.cached_input_tokens, Some(30));
        assert_eq!(run.cache_creation_input_tokens, Some(10));
        assert_eq!(run.turns, Some(2));
        assert_eq!(run.cost_usd, Some(0.0));
        assert_eq!(run.last_prompt_tokens, Some(40));
        assert_eq!(run.last_cached_input_tokens, Some(15));
    }

    #[test]
    fn live_usage_preserves_aggregate_totals_and_listing_preserves_context() {
        use gremlins::executor::gremlin::RunUsage;
        let mut app = App::new();
        let mut listing = listing();
        listing.view.usage = RunUsage {
            prompt_tokens: Some(12_800),
            completion_tokens: Some(640),
            reasoning_tokens: Some(160),
            cached_input_tokens: Some(3_200),
            cache_creation_input_tokens: Some(400),
            turns: Some(8),
            cost_usd: Some(0.8),
            revision: 0,
        };
        app.upsert_run_from_listing(&listing);
        app.on_token_usage("listed".into(), Some(500), Some(200));
        let run = &app.active_runs["listed"];
        assert_eq!(run.prompt_tokens, Some(12_800));
        assert_eq!(run.completion_tokens, Some(640));
        assert_eq!(run.reasoning_tokens, Some(160));
        assert_eq!(run.cached_input_tokens, Some(3_200));
        assert_eq!(run.cache_creation_input_tokens, Some(400));
        assert_eq!(run.turns, Some(8));
        assert_eq!(run.cost_usd, Some(0.8));
        assert_eq!(run.last_prompt_tokens, Some(500));
        assert_eq!(run.last_cached_input_tokens, Some(200));
    }

    #[test]
    fn listing_revision_guard_only_rejects_usage() {
        use gremlins::executor::gremlin::RunUsage;
        let mut app = App::new();
        let mut listing = listing();
        app.upsert_run_from_listing(&listing);
        app.active_runs
            .get_mut("listed")
            .unwrap()
            .apply_pushed_usage(
                2,
                RunUsage {
                    prompt_tokens: Some(12800),
                    turns: Some(2),
                    ..Default::default()
                },
            );
        for (revision, tokens, expected) in [(1, 100, 12800), (2, 900, 900)] {
            listing.view.status = "done".into();
            listing.view.stage = "B".into();
            listing.view.definition = "updated".into();
            listing.view.project_root = "/new/project".into();
            listing.view.usage = RunUsage {
                revision,
                prompt_tokens: Some(tokens),
                ..Default::default()
            };
            app.upsert_run_from_listing(&listing);
            let run = &app.active_runs["listed"];
            assert_eq!(run.usage_revision, Some(2));
            assert_eq!(run.prompt_tokens, Some(expected));
            assert_eq!(run.turns, Some(2));
            assert_eq!(run.status, "done");
            assert_eq!(run.stage, "B");
            assert_eq!(run.definition, "updated");
            assert_eq!(run.project, "/new/project");
        }
        listing.view.status = "stopped".into();
        listing.view.usage.revision = 1;
        let removed = crate::tui::store_queries::reconcile_store_snapshot(
            &mut app,
            1,
            1,
            std::slice::from_ref(&listing),
        );
        assert!(removed.is_empty());
        assert_eq!(app.active_runs["listed"].status, "stopped");
        assert_eq!(app.active_runs["listed"].prompt_tokens, Some(900));
        assert_eq!(app.active_runs["listed"].usage_revision, Some(2));
        listing.view.usage.revision = 3;
        app.upsert_run_from_listing(&listing);
        assert_eq!(app.active_runs["listed"].prompt_tokens, Some(900));
        assert_eq!(app.active_runs["listed"].usage_revision, Some(3));
    }

    #[test]
    fn typed_listing_defaults_unknown_usage_and_falls_back_to_app_project() {
        let mut app = super::App::new();
        app.project_name = "fallback".into();
        let mut listing = listing();
        app.upsert_run_from_listing(&listing);
        let run = &app.active_runs["listed"];
        assert_eq!(run.project, "fallback");
        assert_eq!(run.prompt_tokens, None);
        assert_eq!(run.completion_tokens, None);
        assert_eq!(run.reasoning_tokens, None);
        assert_eq!(run.cached_input_tokens, None);
        assert_eq!(run.cache_creation_input_tokens, None);
        assert_eq!(run.turns, None);
        assert_eq!(run.cost_usd, None);
        listing.view.status = "done".into();
        listing.view.stage = "finish".into();
        listing.view.definition = "updated".into();
        listing.view.project_root = "/new/project".into();
        app.upsert_run_from_listing(&listing);
        let run = &app.active_runs["listed"];
        assert_eq!(run.status, "done");
        assert_eq!(run.stage, "finish");
        assert_eq!(run.definition, "updated");
        assert_eq!(run.project, "/new/project");
    }

    fn boundary(id: &str, active: bool) -> serde_json::Value {
        serde_json::json!({"ts":0,"seq":1,"corr_id":"r:run","event":{"type":"stage_boundary","stage":"work",
            "stage_type":"exec","stage_run_id":id,"active":active}})
    }

    #[test]
    fn lifecycle_boundaries_allow_restart_after_end() {
        let mut app = App::new();
        for active in [true, false, true, false] {
            app.observe_lifecycle_frame(&boundary("turn", active));
            assert_eq!(app.live_executions.len(), usize::from(active));
        }
    }

    #[test]
    fn pipeline_metadata_never_mutates_liveness() {
        let mut app = App::new();
        app.observe_lifecycle_frame(&boundary("turn", true));
        let rows = app.watch_ids();
        let execution = app.live_executions.values().next().unwrap().clone();
        for kind in ["lagged", "reconnecting", "reconnected"] {
            // Even boundary-shaped metadata cannot add or remove an invocation.
            for active in [false, true] {
                let frame = serde_json::json!({"type":kind,"id":"run","run_id":"run","stage":"work",
                    "stage_type":"exec","stage_run_id":"turn","active":active});
                app.observe_lifecycle_frame(&frame);
                assert_eq!(app.watch_ids(), rows);
                assert_eq!(app.live_executions.len(), 1);
                assert_eq!(
                    app.live_executions[&execution.key()].target(),
                    execution.target()
                );
            }
        }
    }

    #[test]
    fn reserved_session_chat_run_is_listed_without_active_run_and_groups_children() {
        let mut app = App::new();
        app.set_chat_run_id("run".into());
        app.active_runs.insert("z".into(), ActiveRun::new("done"));
        app.observe_lifecycle_frame(&boundary("turn", true));
        let child = app.live_executions.values().next().unwrap().key();
        assert!(!app.active_runs.contains_key("run"));
        assert_eq!(
            app.watch_ids(),
            vec!["run".to_owned(), child.clone(), "z".to_owned()]
        );
        assert_eq!(app.watch_run_id("run"), Some("run"));
        assert_eq!(app.watch_run_id(&child), Some("run"));
        app.ensure_watch_selection();
        assert_eq!(app.watch_target(), Some(app.session_chat_target()));
        assert!(app.is_session_chat(&app.watch_target().unwrap()));
        app.watch_selection = Some(child);
        let target = app.live_executions.values().next().unwrap().target();
        assert_eq!(app.watch_target(), Some(target.clone()));
        assert!(!app.is_session_chat(&target));
        let mut run = ActiveRun::new("running");
        run.stage = "work".into();
        app.active_runs.insert("run".into(), run);
        app.watch_selection = Some("run".into());
        assert_eq!(app.watch_target(), Some(app.session_chat_target()));
        assert_eq!(app.watch_ids().iter().filter(|id| *id == "run").count(), 1);
    }

    #[test]
    fn chat_run_setter_updates_routing_without_stealing_selection_or_draft() {
        let mut app = App::new();
        let initial = Target::from_run(super::PENDING_SESSION_ID);
        assert_eq!(app.session_chat_target(), initial);
        assert!(app.is_session_chat(&initial));
        app.insert_char('x');
        app.set_chat_run_id("chat".into());
        assert_eq!(app.selected_target, initial);
        assert_eq!(app.input.text(), "x");
        let chat = app.session_chat_target();
        assert_eq!(chat.label(), "chat");
        assert!(!app.is_session_chat(&initial));
        assert!(matches!(
            app.conversations.submit(&chat, &app.input),
            ComposerAction::SessionChatPrompt
        ));
        let invocation = Target::invocation("chat", "agent", "turn");
        assert!(!app.is_session_chat(&invocation));
        assert_eq!(
            app.conversation_status(&invocation),
            ConversationStatus::ReadOnly
        );
        app.select_composer(invocation.clone());
        app.insert_char('y');
        app.set_chat_run_id("replacement".into());
        assert_eq!(app.selected_target, invocation);
        assert_eq!(app.input.text(), "y");
        assert!(matches!(
            app.conversations
                .submit(&app.session_chat_target(), &app.input),
            ComposerAction::SessionChatPrompt
        ));
    }

    #[test]
    fn invocation_siblings_repeats_exact_removal_and_pinned_identity() {
        for stage_type in ["agent", "exec"] {
            let mut app = super::App::new();
            app.active_runs
                .insert("run".into(), super::ActiveRun::new("running"));
            for (stage, id) in [("review", "review-1"), ("build", "build-1")] {
                let mut start = boundary(id, true);
                start["event"]["stage"] = serde_json::json!(stage);
                start["event"]["stage_type"] = serde_json::json!(stage_type);
                app.observe_lifecycle_frame(&start);
            }
            let mut repeat = boundary("repeat", true);
            repeat["event"]["stage"] = serde_json::json!("build");
            repeat["event"]["stage_type"] = serde_json::json!(stage_type);
            app.observe_lifecycle_frame(&repeat);
            assert_eq!(app.live_executions.len(), 3);
            let rows = app.watch_ids();
            assert_eq!(rows.len(), 5);
            let mut selections = Vec::new();
            for (stage, id) in [("review", "review-1"), ("build", "build-1")] {
                let execution = app
                    .live_executions
                    .values()
                    .find(|execution| execution.stage_run_id == id)
                    .unwrap();
                assert_eq!(execution.stage_type, stage_type);
                let key = execution.key();
                assert!(rows.contains(&key));
                assert_eq!(app.watch_run_id(&key), Some("run"));
                app.watch_selection = Some(key.clone());
                let target = super::Target::invocation("run", stage, id);
                assert_eq!(app.watch_target(), Some(target.clone()));
                assert_eq!(app.live_executions.len(), 3);
                selections.push((key, target));
            }
            assert_ne!(selections[0].0, selections[1].0);
            assert_ne!(selections[0].1, selections[1].1);
            let (key, pinned) = &selections[1];
            app.select_composer(pinned.clone());
            let mut end = boundary("review-1", false);
            end["event"]["stage"] = serde_json::json!("review");
            app.observe_lifecycle_frame(&end);
            assert_eq!(app.watch_selection.as_ref(), Some(key));
            end["event"]["stage"] = serde_json::json!("build");
            end["event"]["stage_run_id"] = serde_json::json!("build-1");
            app.observe_lifecycle_frame(&end);
            let mut replacement = end.clone();
            replacement["event"]["active"] = serde_json::json!(true);
            replacement["event"]["stage_run_id"] = serde_json::json!("replacement");
            replacement["event"]["stage_type"] = serde_json::json!(stage_type);
            app.observe_lifecycle_frame(&replacement);
            app.observe_lifecycle_frame(&end); // delayed end cannot remove replacement
            let execution = app
                .live_executions
                .values()
                .find(|e| e.stage_run_id == "replacement")
                .unwrap()
                .clone();
            app.watch_selection = Some(execution.key());
            assert_eq!(execution.stage_type, stage_type);
            assert_eq!(app.watch_target(), Some(execution.target()));
            assert_eq!(app.selected_target, *pinned);
            assert_eq!(app.live_executions.len(), 2);
        }
    }

    #[test]
    fn bare_output_and_boundary_payloads_do_not_establish_liveness() {
        let mut app = super::App::new();
        app.observe_lifecycle_frame(&serde_json::json!({"type":"exec_output", "run_id":"run", "stage":"work", "stage_run_id":"output"}));
        let legacy = serde_json::json!({"type":"stage_boundary", "run_id":"run",
            "stage":"work", "stage_type":"exec", "active":true});
        app.observe_lifecycle_frame(&legacy);
        assert!(app.live_executions.is_empty());
    }
    #[test]
    fn conversation_status_persists_independently_per_target() {
        use super::{App, ConversationStatus as Status, Target};
        let mut app = App::new();
        let a = Target::from_run("a");
        let b = Target::invocation("b", "exec", "original");
        assert_eq!(app.conversation_status(&a), Status::ReadOnly);
        app.set_conversation_status(a.clone(), Status::Paused);
        app.set_conversation_status(b.clone(), Status::Running);
        app.select_composer(a.clone());
        assert_eq!(app.conversation_status(&a), Status::Paused);
        app.select_composer(b.clone());
        app.set_conversation_status(a.clone(), Status::Ended);
        assert_eq!(app.conversation_status(&b), Status::Running);
        app.select_composer(a.clone());
        assert_eq!(app.conversation_status(&a), Status::Ended);
        assert_eq!(
            app.conversation_status(&app.session_chat_target()),
            Status::Idle
        );
    }

    #[test]
    fn session_chat_status_defaults_to_request_state_and_accepts_explicit_updates() {
        use super::{App, ConversationStatus as Status, Target};
        let mut app = App::new();
        let target = app.session_chat_target();
        assert_eq!(app.conversation_status(&target), Status::Idle);
        app.active_request = true;
        assert_eq!(app.conversation_status(&target), Status::Running);
        app.active_request = false;
        assert_eq!(app.conversation_status(&target), Status::Idle);
        app.set_conversation_status(target.clone(), Status::Running);
        app.select_composer(Target::from_run("a"));
        assert_eq!(app.conversation_status(&target), Status::Running);
        app.set_conversation_status(target.clone(), Status::Idle);
        assert_eq!(app.conversation_status(&target), Status::Idle);
    }

    use super::*;

    #[test]
    fn newer_parked_edit_survives_a_successful_session_chat_receipt() {
        let mut app = App::new();
        app.conversations.set_execution(
            app.session_chat_target(),
            Some(Execution {
                run_id: "run".into(),
                stage_run_id: "session-chat".into(),
                nonce: 4,
            }),
        );
        app.insert_char('x');
        let ComposerAction::Correction { id, .. } = app
            .conversations
            .submit(&app.session_chat_target(), &app.input)
        else {
            panic!("expected correction")
        };
        app.delete_before_cursor();
        app.insert_char('x');
        app.select_composer(Target::invocation("other", "build", "original"));
        app.insert_char('y');
        app.finish_delivery(id, Ok(())).unwrap();
        assert_eq!(app.input.text(), "y");
        app.select_composer(app.session_chat_target());
        assert_eq!(app.input.text(), "x");
        assert_eq!(app.input_cursor, 1);
    }

    #[test]
    fn cancel_search_submits_using_current_session_chat_idle_state() {
        let mut app = App::new();
        app.conversations.set_execution(
            app.session_chat_target(),
            Some(Execution {
                run_id: "session-chat".into(),
                stage_run_id: "original".into(),
                nonce: 5,
            }),
        );
        app.replace_input("original correction");
        app.enter_search();
        app.conversations
            .set_execution(app.session_chat_target(), None);
        app.search_push_char('x');
        app.cancel_search();
        assert_eq!(app.input.text(), "original correction");
        assert!(matches!(
            app.conversations
                .submit(&app.session_chat_target(), &app.input),
            ComposerAction::SessionChatPrompt
        ));
    }

    #[test]
    fn cursor_moves_left_right_on_char_boundaries() {
        let mut app = App::new();
        app.input.replace_all("aé😀b");
        app.input_cursor = app.input.len();

        app.cursor_left(); // before 'b'
        assert_eq!(app.input_cursor, "aé😀".len());
        app.cursor_left(); // before 😀
        assert_eq!(app.input_cursor, "aé".len());
        app.cursor_left(); // before é
        assert_eq!(app.input_cursor, "a".len());
        app.cursor_left(); // before 'a'
        assert_eq!(app.input_cursor, 0);
        app.cursor_left(); // clamped
        assert_eq!(app.input_cursor, 0);

        app.cursor_right(); // after 'a'
        assert_eq!(app.input_cursor, "a".len());
        app.cursor_right(); // after é
        assert_eq!(app.input_cursor, "aé".len());
        app.cursor_right(); // after 😀
        assert_eq!(app.input_cursor, "aé😀".len());
        app.cursor_right(); // after 'b'
        assert_eq!(app.input_cursor, "aé😀b".len());
        app.cursor_right(); // clamped
        assert_eq!(app.input_cursor, "aé😀b".len());
    }

    #[test]
    fn insert_at_cursor_keeps_utf8_boundary() {
        let mut app = App::new();
        app.input.replace_all("ab");
        app.input_cursor = 1;

        app.insert_char('😀');
        assert_eq!(app.input.text(), "a😀b");
        assert_eq!(app.input_cursor, "a😀".len());
        assert!(app.input.is_char_boundary(app.input_cursor));
    }

    #[test]
    fn backspace_deletes_char_before_cursor() {
        let mut app = App::new();
        app.input.replace_all("aé😀b");
        app.input_cursor = app.input.len();

        app.delete_before_cursor(); // delete 'b'
        assert_eq!(app.input.text(), "aé😀");
        assert_eq!(app.input_cursor, "aé😀".len());

        app.delete_before_cursor(); // delete 😀
        assert_eq!(app.input.text(), "aé");
        assert_eq!(app.input_cursor, "aé".len());

        app.delete_before_cursor(); // delete é
        assert_eq!(app.input.text(), "a");
        assert_eq!(app.input_cursor, "a".len());

        app.delete_before_cursor(); // delete 'a'
        assert_eq!(app.input.text(), "");
        assert_eq!(app.input_cursor, 0);

        app.delete_before_cursor(); // no-op at start
        assert_eq!(app.input.text(), "");
        assert_eq!(app.input_cursor, 0);
    }

    #[test]
    fn delete_removes_char_at_cursor() {
        let mut app = App::new();
        app.input.replace_all("aé😀b");
        app.input_cursor = "a".len();

        app.delete_at_cursor(); // delete é
        assert_eq!(app.input.text(), "a😀b");
        assert_eq!(app.input_cursor, "a".len());

        app.delete_at_cursor(); // delete 😀
        assert_eq!(app.input.text(), "ab");
        assert_eq!(app.input_cursor, "a".len());

        app.delete_at_cursor(); // delete 'b'
        assert_eq!(app.input.text(), "a");
        assert_eq!(app.input_cursor, "a".len());

        app.delete_at_cursor(); // no-op at end
        assert_eq!(app.input.text(), "a");
        assert_eq!(app.input_cursor, "a".len());
    }

    #[test]
    fn home_end_jump_to_ends() {
        let mut app = App::new();
        app.input.replace_all("hello");
        app.input_cursor = 2;

        app.cursor_home();
        assert_eq!(app.input_cursor, 0);

        app.cursor_end();
        assert_eq!(app.input_cursor, "hello".len());
    }

    #[test]
    fn watch_run_preorder_matches_bus_ancestor_rule() {
        // Unsorted input also checks that parents need not precede children.
        // Empty segments, Unicode, colons and backslashes are raw bus IDs.
        let ids: Vec<String> = [
            "P.a.deep.leaf",
            "P:child",
            "P\\child",
            "Prefix.child",
            "P.a",
            "P..child",
            "P.é.child",
            "P",
            "P.é",
            "",
            ".child",
            "P.",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let mut children = vec![Vec::new(); ids.len()];
        let mut roots = Vec::new();
        for (index, id) in ids.iter().enumerate() {
            let parent = ids
                .iter()
                .enumerate()
                .filter(|(_, ancestor)| {
                    *ancestor != id && CorrId::is_self_or_descendant(id, ancestor)
                })
                .max_by_key(|(_, ancestor)| ancestor.len());
            if let Some((parent, _)) = parent {
                children[parent].push(index);
            } else {
                roots.push(index);
            }
        }
        let mut pending: Vec<_> = roots.into_iter().rev().collect();
        let mut expected = Vec::new();
        while let Some(index) = pending.pop() {
            expected.push(&ids[index]);
            pending.extend(children[index].iter().rev().copied());
        }
        assert_eq!(watch_run_preorder(&ids), expected);
        assert!(watch_run_preorder(&[]).is_empty());
    }

    #[test]
    fn watch_order_tracks_status_before_name() {
        for reverse in [false, true] {
            let mut app = App::new();
            app.chat_run_id = None;
            let mut runs = vec![
                ("a", "done"),
                ("b", "running"),
                ("c", "failed"),
                ("d", "running"),
                ("e", "stopped"),
                ("a.a", "done"),
                ("a.b", "running"),
                ("a.c", "failed"),
                ("a.d", "running"),
            ];
            if reverse {
                runs.reverse();
            }
            for (id, status) in runs {
                app.active_runs.insert(id.into(), ActiveRun::new(status));
            }
            assert_eq!(
                app.watch_ids(),
                ["b", "d", "a", "a.b", "a.d", "a.a", "a.c", "c", "e"]
            );
            app.update_run_status("a", "running");
            app.update_run_status("a.a", "running");
            app.update_run_status("b", "done");
            assert_eq!(
                app.watch_ids(),
                ["a", "a.a", "a.b", "a.d", "a.c", "d", "b", "c", "e"]
            );
        }
    }

    #[test]
    fn watch_nested_runs_keep_invocations_under_own_run() {
        let mut app = App::new();
        app.chat_run_id = None;
        for (id, status) in [
            ("Q", "done"),
            ("P.fanout.1.D", "running"),
            ("X.y.1.z", "done"),
            ("P", "done"),
            ("P.fanout.1.C", "running"),
        ] {
            app.active_runs.insert(id.into(), ActiveRun::new(status));
        }
        let mut invocations = HashMap::new();
        for run in ["P", "P.fanout.1.C", "P.fanout.1.D", "Q", "X.y.1.z"] {
            let mut frame = boundary("turn", true);
            frame["corr_id"] = serde_json::json!(format!("r:{run}"));
            app.observe_lifecycle_frame(&frame);
            let key = app
                .live_executions
                .values()
                .find(|e| e.run_id == run)
                .unwrap()
                .key();
            invocations.insert(run, key);
        }
        let mut expected = Vec::new();
        for run in ["P", "P.fanout.1.C", "P.fanout.1.D", "Q", "X.y.1.z"] {
            expected.push(run.to_owned());
            expected.push(invocations[run].clone());
        }
        assert_eq!(app.watch_ids(), expected);
    }

    #[test]
    fn watch_nested_runs_use_nearest_ancestor_and_stable_sibling_order() {
        let mut app = App::new();
        app.chat_run_id = None;
        for (id, status) in [
            ("P", "done"),
            ("P.a", "done"),
            ("P.a.child", "running"),
            ("P.z", "running"),
            ("P.b", "done"),
            ("Prefix", "running"),
            ("Q", "done"),
        ] {
            app.active_runs.insert(id.into(), ActiveRun::new(status));
        }
        assert_eq!(
            app.watch_ids(),
            ["Prefix", "P", "P.z", "P.a", "P.a.child", "P.b", "Q"]
        );
        app.set_chat_run_id("P.a.chat".into());
        assert_eq!(
            app.watch_ids(),
            [
                "Prefix",
                "P",
                "P.z",
                "P.a",
                "P.a.child",
                "P.a.chat",
                "P.b",
                "Q"
            ]
        );
    }

    #[test]
    fn watch_parallel_branch_executions_group_under_listed_run() {
        let mut app = App::new();
        app.set_chat_run_id("chat".into());
        app.active_runs
            .insert("P".into(), ActiveRun::new("running"));
        let mut keys = HashMap::new();
        // Insert out of order to check sorting within the group.
        for run in ["Z.x", "P.reviews.1.two", "P.reviews.1.one", "P"] {
            let mut frame = boundary("turn", true);
            frame["corr_id"] = serde_json::json!(format!("r:{run}"));
            app.observe_lifecycle_frame(&frame);
            let key = app
                .live_executions
                .values()
                .find(|execution| execution.run_id == run)
                .unwrap()
                .key();
            keys.insert(run, key);
        }
        assert_eq!(
            app.watch_ids(),
            vec![
                "P".to_owned(),
                keys["P"].clone(),
                keys["P.reviews.1.one"].clone(),
                keys["P.reviews.1.two"].clone(),
                "chat".to_owned(),
                keys["Z.x"].clone(),
            ]
        );
    }

    #[test]
    fn watch_executions_use_nearest_listed_bus_ancestor() {
        let mut app = App::new();
        app.set_chat_run_id("chat".into());
        for run in ["P", "P.reviews.1.one"] {
            app.active_runs
                .insert(run.into(), ActiveRun::new("running"));
        }
        let mut keys = HashMap::new();
        for run in [
            "Prefix.x",
            "P\\child",
            "P:child",
            "P.reviews.1.one.inner.1.x",
            "P.reviews.1.one",
            "chat.branch",
        ] {
            let execution = LiveExecution {
                run_id: run.into(),
                stage: "review".into(),
                stage_type: "agent".into(),
                stage_run_id: "turn".into(),
            };
            let key = execution.key();
            app.live_executions.insert(key.clone(), execution);
            keys.insert(run, key);
        }
        let mut expected = vec![
            "P".to_owned(),
            "P.reviews.1.one".to_owned(),
            keys["P.reviews.1.one"].clone(),
            keys["P.reviews.1.one.inner.1.x"].clone(),
            "chat".to_owned(),
            keys["chat.branch"].clone(),
        ];
        let mut orphans = vec![
            keys["Prefix.x"].clone(),
            keys["P\\child"].clone(),
            keys["P:child"].clone(),
        ];
        orphans.sort();
        expected.extend(orphans);
        assert_eq!(app.watch_ids(), expected);
    }

    #[test]
    fn watch_order_grouping_orphans_and_navigation() {
        let mut app = App::new();
        app.chat_run_id = None;
        app.on_run_started("b".into(), "def".into(), "run".into());
        app.on_run_started("a".into(), "def".into(), "run".into());
        app.on_run_started("c".into(), "def".into(), "run".into());
        app.on_run_completed("a".into());
        app.on_run_failed("c".into());
        app.on_run_started("d".into(), "def".into(), "run".into());

        assert_eq!(app.watch_selection.as_deref(), Some("b"));
        let mut children = Vec::new();
        for (run, id) in [("a", "z"), ("a", "a"), ("orphan", "z"), ("orphan", "a")] {
            let mut frame = boundary(id, true);
            frame["corr_id"] = serde_json::json!(format!("r:{run}"));
            app.observe_lifecycle_frame(&frame);
            children.push(
                app.live_executions
                    .values()
                    .find(|e| e.run_id == run && e.stage_run_id == id)
                    .unwrap()
                    .key(),
            );
        }
        let rows = vec![
            "b".to_owned(),
            "d".to_owned(),
            "a".to_owned(),
            children[1].clone(),
            children[0].clone(),
            "c".to_owned(),
            children[3].clone(),
            children[2].clone(),
        ];
        assert_eq!(app.watch_ids(), rows);
        for row in &rows[1..] {
            app.watch_move(1);
            assert_eq!(app.watch_selection.as_ref(), Some(row));
        }
        app.watch_move(i32::MAX);
        assert_eq!(app.watch_selection.as_ref(), rows.last());
        app.watch_move(i32::MIN);
        assert_eq!(app.watch_selection.as_deref(), Some("b"));
        app.watch_selection = Some("stale".into());
        app.watch_move(1); // repair to first, then move
        assert_eq!(app.watch_selection.as_deref(), Some("d"));
        app.active_runs.clear();
        app.live_executions.clear();
        app.ensure_watch_selection();
        assert_eq!(app.watch_selection, None);
        app.watch_move(1);
        assert_eq!(app.watch_selection, None);
        app.on_run_failed("f".into()); // finished-only fallback
        assert_eq!(app.watch_selection.as_deref(), Some("f"));
        app.on_run_started("r".into(), "def".into(), "run".into());
        assert_eq!(app.watch_selection.as_deref(), Some("f"));
        app.active_runs.remove("f");
        app.ensure_watch_selection();
        assert_eq!(app.watch_selection.as_deref(), Some("r"));
    }

    #[test]
    fn on_token_usage_preserves_last_turn_values_on_none() {
        let mut app = App::new();
        // Simulate first live turn event with real cache-hit data.
        app.on_token_usage(
            "g1".into(),
            Some(5_000), // last_prompt_tokens (this turn)
            Some(2_500), // last_cached_input_tokens (50% cache rate)
        );

        // Simulate terminal-finalize TokenUsage event — fields are None.
        app.on_token_usage(
            "g1".into(),
            None, // last_prompt_tokens is None from terminal
            None, // last_cached_input_tokens is None from terminal
        );

        let run = app.active_runs.get("g1").expect("run must exist");
        // Live events do not populate cumulative fields.
        assert_eq!(run.prompt_tokens, None);
        assert_eq!(run.cached_input_tokens, None);
        assert_eq!(run.cost_usd, None);
        // Last-turn fields must also preserve the earlier Some values.
        assert_eq!(
            run.last_prompt_tokens,
            Some(5_000),
            "last_prompt_tokens must not be wiped by a None event"
        );
        assert_eq!(
            run.last_cached_input_tokens,
            Some(2_500),
            "last_cached_input_tokens must not be wiped by a None event"
        );
    }

    /// After a turn with (5000 prompt, 2500 cached), a live turn reporting
    /// (1000 prompt, None cached) must show `-` (or 0%), not 250%.
    /// The two last-turn fields are replaced atomically — the stale cached
    /// value from the prior turn is overwritten with None.
    #[test]
    fn on_token_usage_live_partial_usage_replaces_both_fields() {
        let mut app = App::new();
        // Turn 1: 5000 prompt, 2500 cached → 50% cache rate.
        app.on_token_usage(
            "g1".into(),
            Some(5_000), // last_prompt_tokens
            Some(2_500), // last_cached_input_tokens
        );

        // Turn 2: 1000 prompt, no cache hits. Both fields must be set
        // atomically — prompt→Some(1000), cached→None.
        app.on_token_usage(
            "g1".into(),
            Some(1_000), // last_prompt_tokens — this turn
            None,        // last_cached_input_tokens — no cache hits
        );

        let run = app.active_runs.get("g1").expect("run must exist");
        assert_eq!(run.last_prompt_tokens, Some(1_000));
        assert_eq!(
            run.last_cached_input_tokens, None,
            "cached must be None when the live turn reported no cache hits"
        );
    }
}
