//! Activity metadata is rebuilt on updates, never while drawing rows.

use super::{RowKey, RowKind, StageKind, StageRow, StageTree, Status};
use std::collections::HashSet;
use unicode_width::UnicodeWidthStr;

#[derive(Debug)]
pub(super) struct ActivityCache {
    root: String,
    agents_with_tasks: HashSet<RowKey>,
    width: usize,
}

impl Default for ActivityCache {
    fn default() -> Self {
        Self {
            root: String::new(),
            agents_with_tasks: HashSet::new(),
            width: "Activity".width(),
        }
    }
}

impl StageTree {
    pub(super) fn activity_width(&self) -> usize {
        self.activity_cache.width
    }

    /// `status` is the displayed status (the root's comes from active runs).
    /// Constant-time lookup; returned text borrows the precomputed cache.
    pub(super) fn activity(&self, row: &StageRow, status: &str) -> &str {
        match &row.key {
            RowKey::Root if status == "running" => &self.activity_cache.root,
            RowKey::Stage(_) if self.activity_cache.agents_with_tasks.contains(&row.key) => {
                "includes Tasks"
            }
            _ => "",
        }
    }

    pub(super) fn refresh_activity(&mut self) {
        let mut cache = ActivityCache::default();
        let mut ancestors: Vec<&StageRow> = Vec::new();
        let mut running: Vec<(usize, usize)> = Vec::new();
        let mut branches = Vec::new();
        let mut current: Option<&StageRow> = None;
        let mut child: Option<&StageRow> = None;
        for row in &self.rows {
            while ancestors
                .last()
                .is_some_and(|parent| parent.depth >= row.depth)
            {
                ancestors.pop();
            }
            while running.last().is_some_and(|(depth, _)| *depth >= row.depth) {
                running.pop();
            }
            if row.kind == RowKind::Task {
                // Tasks may sit beneath an execution row or directly beneath a stage.
                if let Some(agent) = ancestors.iter().rev().find(|parent| {
                    matches!(parent.key, RowKey::Stage(_))
                        && parent.kind == RowKind::Stage(StageKind::Agent)
                }) {
                    cache.agents_with_tasks.insert(agent.key.clone());
                }
            }
            if row.status == Status::Running {
                if matches!(row.key, RowKey::Stage(_))
                    && current.is_none_or(|previous| row.depth >= previous.depth)
                {
                    current = Some(row);
                }
                if matches!(row.key, RowKey::Child(_)) {
                    child = Some(row);
                }
                // Running composite ancestors are not additional active branches.
                // Execution and Task rows describe work inside a branch, not branches.
                if matches!(row.key, RowKey::Stage(_) | RowKey::Child(_)) {
                    if let Some((_, parent)) = running.last() {
                        branches[*parent] = false;
                    }
                    running.push((row.depth, branches.len()));
                    branches.push(true);
                }
            }
            ancestors.push(row);
        }
        let count = branches.into_iter().filter(|active| *active).count();
        cache.root = if count > 1 {
            format!("{count} branches active")
        } else {
            current
                .or(child)
                .map(|row| row.path.clone())
                .unwrap_or_default()
        };
        cache.width = cache.width.max(cache.root.width());
        if !cache.agents_with_tasks.is_empty() {
            cache.width = cache.width.max("includes Tasks".width());
        }
        self.activity_cache = cache;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gremlins::definition::r#static::StaticDefinition;
    use serde_json::json;

    fn definition() -> StaticDefinition {
        StaticDefinition::deserialize_owned(
            &serde_json::to_vec(&json!({
                "__gremlins_expanded__": true, "name": "test", "default_model": "cmd/true",
                "stages": [
                    {"name":"outer", "type":"sequence", "body":[
                        {"name":"work", "type":"agent", "options":{"prompt":"Work"}},
                        {"name":"fork", "type":"parallel", "body":[
                            {"name":"leaf", "type":"exec", "options":{"cmds":["true"]}}
                        ]}
                    ]},
                    {"name":"last", "type":"exec", "options":{"cmds":["true"]}}
                ]
            }))
            .unwrap(),
        )
        .unwrap()
    }

    fn boundary(run: &str, stage: &str, active: bool) -> serde_json::Value {
        json!({"ts":1,"seq":1,"corr_id":format!("r:{run}"),"event":{
            "type":"stage_boundary", "stage":stage, "stage_run_id":"inv",
            "stage_type":"agent", "active":active
        }})
    }

    fn root(tree: &StageTree, status: &str) -> String {
        tree.activity(&tree.rows[0], status).to_owned()
    }

    fn task(id: &str, execution: &str) -> gremlins::log_record::LogRecord {
        gremlins::log_record::LogRecord {
            ts: 0,
            seq: 1,
            corr_id: gremlins::events::CorrId::new()
                .with_run("A")
                .with_stage("outer.work")
                .with_stage_run_id(execution)
                .with_task(id),
            model: None,
            task_kind: Some("test".into()),
            event: gremlins::events::EventKind::TaskFinished {
                outcome: gremlins::events::TaskOutcome::Succeeded,
            },
        }
    }

    #[test]
    fn root_tracks_frontier_not_running_composite_ancestors() {
        let mut tree = StageTree::new("A".into());
        tree.load(&definition());
        assert_eq!(root(&tree, "running"), "");
        tree.observe(&boundary("A", "outer.work", true));
        assert_eq!(root(&tree, "running"), "outer.work");
        for status in ["pending", "done", "failed", "stopped"] {
            assert_eq!(root(&tree, status), "");
        }
        tree.observe(&boundary("A", "last", true));
        assert_eq!(root(&tree, "running"), "2 branches active");
        tree.observe(&boundary("A", "last", false));
        assert_eq!(root(&tree, "running"), "outer.work");
        tree.observe(&boundary("A", "outer.work", false));
        assert_eq!(root(&tree, "running"), "outer");
        tree.observe(&boundary("A", "outer", false));
        assert_eq!(root(&tree, "running"), "");
    }

    #[test]
    fn tasks_are_cached_for_agent_stages_across_load_seed_and_executions() {
        let mut tree = StageTree::new("A".into());
        let record = task("one", "first");
        tree.observe_record(&record);
        tree.observe(&boundary("A", "outer.work", true));
        tree.load(&definition());
        let check = |tree: &StageTree| {
            for row in &tree.rows {
                let expected = if row.key == RowKey::Root {
                    "outer.work"
                } else if row.key == RowKey::Stage("outer.work".into()) {
                    "includes Tasks"
                } else {
                    ""
                };
                assert_eq!(tree.activity(row, "running"), expected, "{:?}", row.key);
            }
        };
        check(&tree);
        tree.observe_execution("outer.work".into(), "second".into(), Status::Running, true);
        check(&tree);
        let mut seeded = StageTree::new("A".into());
        seeded.load(&definition());
        seeded.seed(tree.statuses());
        check(&seeded);
    }

    #[test]
    fn child_without_running_stage_shows_its_path_and_display_width() {
        let mut tree = StageTree::new("A".into());
        assert_eq!(tree.activity_width(), "Activity".width());
        tree.load(&definition());
        let path = "A.fork.0.界界界界";
        let key = RowKey::Child(path.into());
        tree.apply_status(key.clone(), Status::Running, true);
        assert_eq!(root(&tree, "running"), path);
        assert_eq!(tree.activity_width(), path.width());
        assert_ne!(tree.activity_width(), path.len());
        tree.apply_status(key, Status::Done, true);
        assert_eq!(root(&tree, "running"), "");
        assert_eq!(tree.activity_width(), "Activity".width());
    }

    #[test]
    fn task_activity_width_is_refreshed_with_structure() {
        let mut tree = StageTree::new("A".into());
        tree.load(&definition());
        assert_eq!(tree.activity_width(), "Activity".width());
        tree.observe_record(&task("one", "first"));
        assert_eq!(tree.activity_width(), "includes Tasks".width());
    }

    #[test]
    fn existing_status_refreshes_only_when_a_branch_enters_or_leaves_running() {
        let mut tree = StageTree::new("A".into());
        tree.load(&definition());
        let stage = RowKey::Stage("outer.work".into());
        // A sentinel detects cache rebuilds even when the resulting text is unchanged.
        tree.activity_cache.width = usize::MAX;
        tree.apply_status(stage.clone(), Status::Done, true);
        tree.apply_status(stage.clone(), Status::Failed, true);
        tree.apply_status(stage.clone(), Status::Running, false);
        tree.apply_status(RowKey::Root, Status::Running, true);
        assert_eq!(tree.activity_width(), usize::MAX);
        tree.apply_status(stage.clone(), Status::Running, true);
        assert_eq!(root(&tree, "running"), "outer.work");
        assert_eq!(tree.activity_width(), "outer.work".width());
        tree.activity_cache.width = usize::MAX;
        tree.apply_status(stage.clone(), Status::Running, true);
        assert_eq!(tree.activity_width(), usize::MAX);
        tree.apply_status(stage, Status::Done, true);
        assert_eq!(tree.activity_width(), "Activity".width());

        let child = RowKey::Child("A.fork.0.one".into());
        tree.apply_status(child.clone(), Status::Pending, true);
        tree.activity_cache.width = usize::MAX;
        tree.apply_status(child.clone(), Status::Done, true);
        assert_eq!(tree.activity_width(), usize::MAX);
        tree.apply_status(child.clone(), Status::Running, true);
        assert_eq!(root(&tree, "running"), "A.fork.0.one");
        tree.apply_status(child, Status::Done, true);
        assert_eq!(tree.activity_width(), "Activity".width());
    }

    #[test]
    fn child_runs_count_as_branches_but_tasks_and_executions_do_not() {
        let mut tree = StageTree::new("A".into());
        tree.load(&definition());
        tree.observe(&boundary("A", "outer.fork", true));
        for child in ["A.fork.0.one", "A.fork.0.two"] {
            tree.apply_status(RowKey::Child(child.into()), Status::Running, true);
        }
        assert_eq!(root(&tree, "running"), "2 branches active");
        tree.apply_status(RowKey::Child("A.fork.0.two".into()), Status::Done, true);
        assert_eq!(root(&tree, "running"), "outer.fork");
    }
}
