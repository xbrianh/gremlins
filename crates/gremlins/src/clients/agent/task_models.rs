use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::task_kind::{TaskKind, TaskModelKey};
use rig_core::driver::DynModel;
use rig_core::operation::Completion;

/// Build a [`TaskModelSelector`] from the raw `task-models` config map and a
/// provider-agnostic model factory.
///
/// Returns `None` when the map is empty (the common case). Resolution is
/// deliberately lazy: `factory` is only invoked for a matching kind or name, so an
/// unused configured entry does not force that provider's
/// backend or credentials to resolve.
pub(crate) fn build_task_selector(
    factory: TaskModelFactory,
    overrides: &HashMap<TaskModelKey, String>,
) -> Option<TaskModelSelector> {
    TaskModelSelector::new(overrides.clone(), factory)
}

/// A model selected for a Task invocation, paired with the request options
/// resolved by the backend that built it.
///
/// `temperature`, `max_tokens`, and `extra` are the target provider's resolved
/// values — never the parent's — so a cross-provider override does not leak an
/// Anthropic `cache_control`/128 000-token default onto an OpenAI model.
#[derive(Clone, Debug)]
pub(crate) struct TaskModel {
    pub(crate) model: DynModel<Completion>,
    /// Already-resolved selection URI, independent of the backend request ID.
    /// Factories populate this with the resolved URI, not the configured alias;
    /// inherited selections retain the launcher's URI. Unknown identities stay
    /// absent: task launch must not reparse the spec or infer a request ID.
    pub(crate) event_model: Option<String>,
    /// Backend that built the selected model; absent for standalone mock models.
    pub(crate) backend: Option<Arc<dyn crate::clients::backend::Backend>>,
    pub(crate) temperature: Option<f64>,
    pub(crate) max_tokens: Option<u64>,
    pub(crate) extra: Option<serde_json::Value>,
    /// Override for the child backend's reasoning-replay preference.
    /// `None` means "inherit the parent's value".
    pub(crate) preserve_reasoning: Option<bool>,
}

/// Builds the model named by a matching `task-models` entry, for use by one
/// Task invocation. Returns `Err` with a reason when the entry cannot be
/// resolved (for example, its backend cannot be built because a credential is
/// missing).
pub(crate) type TaskModelFactory = Arc<
    dyn Fn(&str) -> Pin<Box<dyn Future<Output = Result<TaskModel, String>> + Send>> + Send + Sync,
>;

/// Unified lookup map for task kinds and explicitly named task models.
/// Shared behind an `Arc` so a Task fan-out clones one pointer per invocation
/// rather than the whole map.
#[derive(Debug)]
struct TaskModelOverrides {
    entries: HashMap<TaskModelKey, String>,
}

impl TaskModelOverrides {
    fn spec_for(&self, key: &TaskModelKey) -> Option<&str> {
        self.entries.get(key).map(String::as_str)
    }
}

/// Everything a Task invocation needs to pick a model from `task-models`: the
/// unified lookup map and a factory that builds the model a matching entry names.
///
/// `None` at a call site means no `task-models` is configured: unnamed tasks
/// keep the parent's model, while explicit names fail. Selectors also inherit
/// the parent for unmapped kinds unless a replacement explicitly pins its
/// effective stage fallback.
/// Cloning a selector is O(1) — its configuration and factory sit behind
/// an `Arc` — which matters because a Task fan-out clones one per invocation.
#[derive(Clone)]
pub struct TaskModelSelector {
    overrides: Arc<TaskModelOverrides>,
    factory: TaskModelFactory,
    fallback_spec: Option<Arc<str>>,
}

impl std::fmt::Debug for TaskModelSelector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskModelSelector")
            .field("overrides", &self.overrides)
            .finish_non_exhaustive()
    }
}

impl TaskModelSelector {
    /// Assemble a selector from parsed config. Returns `None` when the map is
    /// empty — the common case, where nothing ever needs building.
    pub(crate) fn new(
        entries: HashMap<TaskModelKey, String>,
        factory: TaskModelFactory,
    ) -> Option<Self> {
        if entries.is_empty() {
            return None;
        }
        Some(Self::from_overrides(entries, factory))
    }

    /// Assemble a selector even when the map is empty, so a replacement can
    /// pin its effective stage model with [`Self::with_fallback_spec`].
    pub(crate) fn from_overrides(
        entries: HashMap<TaskModelKey, String>,
        factory: TaskModelFactory,
    ) -> Self {
        Self {
            overrides: Arc::new(TaskModelOverrides { entries }),
            factory,
            fallback_spec: None,
        }
    }

    /// Pin the effective stage model for unmapped non-Fork tasks, including
    /// recursive descendants. Only replacement selectors should opt in;
    /// ordinary selectors retain immediate-parent inheritance.
    ///
    /// The factory resolves this spec lazily on each unmatched invocation.
    /// Clones retain the pinned spec without rebuilding a backend.
    pub fn with_fallback_spec(mut self, spec: impl Into<String>) -> Self {
        self.fallback_spec = Some(Arc::from(spec.into()));
        self
    }

    /// Whether explicit model names are configured.
    pub(super) fn has_names(&self) -> bool {
        self.overrides
            .entries
            .keys()
            .any(|key| matches!(key, TaskModelKey::Name(_)))
    }

    /// The [`TaskModel`] for a Task of `kind`, or a clone of `default` when no
    /// entry matches and no fallback is pinned. An explicit name takes precedence
    /// over kind and fallback; unknown names fail without listing configured names.
    ///
    /// Returns `(model, spec_string)` where `spec_string` is the matched
    /// `task-models` entry or pinned fallback (for logging), or `None` when
    /// inheriting the parent. A spec that fails to build is an `Err` — it must surface as a
    /// task result, not silently fall back to `default`.
    pub(super) async fn model_for(
        selector: Option<&Self>,
        kind: TaskKind,
        name: Option<&str>,
        default: &TaskModel,
    ) -> Result<(TaskModel, Option<String>), String> {
        let selected = match name {
            Some(name) => Some(
                selector
                    .and_then(|s| {
                        s.overrides
                            .spec_for(&TaskModelKey::Name(name.to_owned()))
                            .map(|spec| (s, spec))
                    })
                    .ok_or_else(|| format!("task model '{name}' is not configured"))?,
            ),
            None => selector.and_then(|s| {
                s.overrides
                    .spec_for(&TaskModelKey::Kind(kind))
                    .or(s.fallback_spec.as_deref())
                    .map(|spec| (s, spec))
            }),
        };
        let Some((selector, spec)) = selected else {
            return Ok((default.clone(), None));
        };
        let model = (selector.factory)(spec).await?;
        Ok((model, Some(spec.to_string())))
    }
}

/// Wrap a synchronous builder as a [`TaskModelFactory`] whose future is
/// immediately ready.
#[cfg(test)]
pub(crate) fn sync_factory(
    f: impl Fn(&str) -> Result<TaskModel, String> + Send + Sync + 'static,
) -> TaskModelFactory {
    Arc::new(move |spec| {
        let result = f(spec);
        Box::pin(async move { result })
    })
}
