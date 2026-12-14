//! Bus-observed selection for the latest invocation at each stage path.
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use gremlins::{events::EventKind, log_record::LogRecord};

use super::{RowKey, RowKind, StageKind, StageRow, StageTree};

fn model_label<'a>(name: &'a str, model: Option<&str>) -> Cow<'a, str> {
    match model {
        Some(model) => format!(
            "{name} ({})",
            model.strip_prefix("model://").unwrap_or(model)
        )
        .into(),
        None => name.into(),
    }
}

impl StageTree {
    pub(super) fn display_name<'a>(&self, row: &'a StageRow) -> Cow<'a, str> {
        let model = match (&row.key, &row.kind) {
            (RowKey::Stage(path), RowKind::Stage(StageKind::Agent)) => self.models.get(path),
            (
                RowKey::Task {
                    path,
                    stage_run_id,
                    task,
                },
                RowKind::Task,
            ) => self.tasks.model(path, stage_run_id, task),
            _ => None,
        };
        model_label(&row.name, model)
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct StageModels {
    selections: HashMap<String, Selection>,
    live: HashSet<String>,
}

#[derive(Clone, Debug)]
struct Selection {
    execution: String,
    model: Option<String>,
}

impl StageModels {
    pub fn observe(&mut self, record: &LogRecord) {
        if record.corr_id.task().is_some() {
            return;
        }
        let EventKind::StageBoundary {
            stage,
            stage_run_id,
            stage_type,
            active,
        } = &record.event
        else {
            return;
        };
        // Only agent rows display selections. Other boundaries may carry
        // context, but must remain undecorated; observation is deliberately
        // silent so Watch does not add log traffic or change log scopes.
        if stage_type != "agent" {
            return;
        }
        self.live.insert(stage.clone());
        // A Watch opened mid-invocation may see only its closing boundary.
        let replace = match self.selections.get(stage) {
            Some(selection) => *active && selection.execution != *stage_run_id,
            None => true,
        };
        if replace {
            self.selections.insert(
                stage.clone(),
                Selection {
                    execution: stage_run_id.clone(),
                    model: None,
                },
            );
        }
        if let Some(selection) = self.selections.get_mut(stage) {
            if selection.execution == *stage_run_id && record.model.is_some() {
                selection.model.clone_from(&record.model);
            }
        }
    }

    pub fn seed(&mut self, history: Self) {
        for (path, selection) in history.selections {
            if !self.live.contains(&path) {
                self.selections.insert(path, selection);
            } else if let Some(live) = self.selections.get_mut(&path) {
                // History may fill a gap, but cannot select an older invocation.
                if live.execution == selection.execution && live.model.is_none() {
                    live.model = selection.model;
                }
            }
        }
    }

    pub fn get(&self, path: &str) -> Option<&str> {
        self.selections.get(path)?.model.as_deref()
    }
}
