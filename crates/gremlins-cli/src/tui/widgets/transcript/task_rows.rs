use super::{StreamingWidget, TranscriptWidget};
use crate::presentation::{usage_title_from_counts, Usage};
use gremlins::events::{CorrId, EventContext, EventKind, TurnStats, UsageStats};
use std::collections::HashMap;

pub(super) type TaskRowKey = String;
pub(super) type TaskRows = HashMap<TaskRowKey, TaskRow>;

pub(super) fn task_row_key(corr: &CorrId) -> Option<TaskRowKey> {
    let task = corr.task()?;
    let tool = corr.launch()?;
    // Each task appends its launching turn and hex id to its parent lineage.
    let parent = task
        .rsplit_once(gremlins_magic_bus::HIERARCHY_SEPARATOR)
        .and_then(|(head, _)| head.rsplit_once(gremlins_magic_bus::HIERARCHY_SEPARATOR))
        .map(|(parent, _)| parent);
    Some(parent.map_or_else(
        || tool.to_owned(),
        |parent| format!("{parent}{}{tool}", gremlins_magic_bus::HIERARCHY_SEPARATOR),
    ))
}

pub(super) struct TaskRow {
    title_base: String,
    usage: String,
    pub history: StreamingWidget,
    pub represented: String,
}

impl Default for TaskRow {
    fn default() -> Self {
        Self {
            title_base: String::new(),
            usage: String::new(),
            history: StreamingWidget::tool(TranscriptWidget::STREAM_MAX_ROWS),
            represented: String::new(),
        }
    }
}

impl TaskRow {
    pub fn title(&self) -> String {
        if self.usage.is_empty() {
            self.title_base.clone()
        } else {
            format!("{}  {}", self.title_base, self.usage)
        }
    }

    pub fn apply(&mut self, context: &EventContext, event: &EventKind) {
        if let Some(kind) = context.task_kind.as_deref().filter(|kind| !kind.is_empty()) {
            self.title_base = kind.to_owned();
            if let Some(model) = context.model.as_deref().filter(|model| !model.is_empty()) {
                self.title_base.push_str(&format!(" ({model})"));
            }
        }
        match event {
            EventKind::TurnComplete { stats, totals, .. } => {
                self.usage = usage_title(stats.as_ref(), totals.as_ref());
            }
            EventKind::StreamChunk { text } | EventKind::ReasoningChunk { text } => {
                self.history.push_text(text);
                self.represented.push_str(text);
            }
            _ => {}
        }
    }
}

fn usage_title(stats: Option<&TurnStats>, totals: Option<&UsageStats>) -> String {
    if stats.is_none() && totals.is_none() {
        return String::new();
    }
    let usage = Usage {
        prompt_tokens: stats.and_then(|s| s.prompt_tokens),
        completion_tokens: stats.and_then(|s| s.completion_tokens),
        reasoning_tokens: stats.and_then(|s| s.reasoning_tokens),
        cached_input_tokens: stats.and_then(|s| s.cached_input_tokens),
        ..Default::default()
    };
    let total = Usage {
        completion_tokens: totals.and_then(|s| s.completion_tokens),
        reasoning_tokens: totals.and_then(|s| s.reasoning_tokens),
        ..Default::default()
    };
    usage_title_from_counts(&usage, &total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use gremlins::events::ToolStatus;

    #[test]
    fn row_keys_require_task_and_launch_and_drop_current_task_pair() {
        for corr in [
            CorrId::new(),
            CorrId::new().with_launch("l"),
            CorrId::new().with_task("1.ab"),
        ] {
            assert_eq!(task_row_key(&corr), None);
        }
        for (task, key) in [
            ("1.ab", "l"),
            ("1.ab.2.cd", "1.ab.l"),
            ("1.ab.2.cd.3.ef", "1.ab.2.cd.l"),
        ] {
            assert_eq!(
                task_row_key(&CorrId::new().with_task(task).with_launch("l")),
                Some(key.into())
            );
        }
    }

    #[test]
    fn title_only_completion_seals_once_and_commits_unified_history() {
        let mut transcript = TranscriptWidget::new();
        let corr = CorrId::new().with_task("1.ab").with_launch("l");
        let context = EventContext {
            task_kind: Some("Scout".into()),
            ..Default::default()
        };
        let event = EventKind::TurnComplete {
            turn: 1,
            text: String::new(),
            tool_calls: vec![],
            stats: None,
            totals: None,
        };
        transcript.push_response("before");
        assert!(transcript.apply_task_event(&corr, &context, &event));
        assert!(transcript.response_is_empty());
        assert_eq!(transcript.tools["l"].title(), Some("Scout"));
        transcript.push_response("after");
        assert!(transcript.apply_task_event(&corr, &context, &event));
        assert_eq!(transcript.response_accumulator(), "after");
        transcript.commit_tool_result("l", "Task(find)", ToolStatus::Succeeded);
        assert!(transcript.task_rows.is_empty());
        assert!(transcript.apply_task_event(&corr, &context, &event));
        assert!(transcript.task_rows.is_empty());
        let rows: Vec<String> = transcript
            .scrollable
            .visible_lines()
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect()
            })
            .collect();
        assert!(rows.iter().any(|row| row.contains("Scout")));
    }

    #[test]
    fn typed_usage_matches_shared_presentation() {
        let stats: TurnStats = serde_json::from_value(serde_json::json!({
            "turn": 1, "prompt_tokens": 1200, "completion_tokens": 0,
            "reasoning_tokens": 20, "cached_input_tokens": 600
        }))
        .unwrap();
        let totals: UsageStats = serde_json::from_value(serde_json::json!({
            "turns": 2, "completion_tokens": 3000
        }))
        .unwrap();
        for (stats, totals) in [
            (None, Some(&totals)),
            (Some(&stats), None),
            (Some(&stats), Some(&totals)),
        ] {
            let stats_json = stats.map(|s| serde_json::to_value(s).unwrap());
            let totals_json = totals.map(|s| serde_json::to_value(s).unwrap());
            assert_eq!(
                usage_title(stats, totals),
                crate::presentation::usage_title_part(stats_json.as_ref(), totals_json.as_ref())
            );
        }
        assert_eq!(usage_title(None, None), "");
    }
}
