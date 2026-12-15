use super::*;
use crate::tui::{app::App, screen_app::render_context};
use ratatui::{buffer::Buffer, layout::Rect};
use serde_json::json;
use unicode_width::UnicodeWidthStr;

fn definition() -> StaticDefinition {
    StaticDefinition::deserialize_owned(
        &serde_json::to_vec(&json!({
            "__gremlins_expanded__": true, "name": "models", "default_model": "cmd/true",
            "stages": [
                {"name": "work", "type": "agent", "prompt": ["work"]},
                {"name": "check", "type": "exec", "options": {"cmds": ["true"]}}
            ]
        }))
        .unwrap(),
    )
    .unwrap()
}

fn boundary(path: &str, execution: &str, active: bool, model: Option<&str>) -> LogRecord {
    LogRecord {
        ts: 0,
        seq: 1,
        corr_id: CorrId::new()
            .with_run("run")
            .with_stage(path)
            .with_stage_run_id(execution),
        model: model.map(str::to_owned),
        task_kind: None,
        event: EventKind::StageBoundary {
            stage: path.into(),
            stage_run_id: execution.into(),
            stage_type: if path == "check" { "exec" } else { "agent" }.into(),
            active,
        },
    }
}

fn task(id: &str, kind: &str, model: Option<&str>, finished: bool) -> LogRecord {
    let mut record = boundary("work", "b", true, model);
    record.corr_id = record.corr_id.with_task(id);
    record.task_kind = Some(kind.into());
    record.event = if finished {
        EventKind::TaskFinished {
            outcome: gremlins::events::TaskOutcome::Succeeded,
        }
    } else {
        EventKind::LogLine {
            level: gremlins::events::LogLevel::Info,
            line: "task: begin".into(),
        }
    };
    record
}

fn rendered(tree: &StageTree, width: u16) -> Vec<String> {
    let app = App::new();
    let mut ctx = render_context(&app, "0");
    ctx.watch_tree = Some(tree);
    let area = Rect::new(0, 0, width, tree.rows.len() as u16 + 1);
    let mut buf = Buffer::empty(area);
    view::render(area, &mut buf, &ctx);
    (0..area.height)
        .map(|y| (0..width).map(|x| buf[(x, y)].symbol()).collect())
        .collect()
}

fn stage_line(tree: &StageTree) -> String {
    let index = tree
        .rows
        .iter()
        .position(|row| row.key == RowKey::Stage("work".into()))
        .unwrap();
    rendered(tree, 240)[index + 1].clone()
}

#[test]
fn live_model_before_definition_survives_model_less_completion() {
    for buffered in [false, true] {
        let mut tree = StageTree::new("run".into());
        if !buffered {
            tree.load(&definition());
        }
        tree.observe_record(&boundary("work", "a", true, Some("model://provider/main")));
        tree.load(&definition());
        assert!(stage_line(&tree).contains("work (provider/main)"));
        tree.observe_record(&boundary("work", "a", false, None));
        assert!(stage_line(&tree).contains("work (provider/main)"));
        let row = tree
            .rows
            .iter()
            .find(|row| row.key == RowKey::Stage("work".into()))
            .unwrap();
        assert_eq!(row.name, "work");
        assert_eq!(row.status, Status::Done);
    }
}

#[test]
fn new_invocation_resets_model_and_stale_completion_cannot_restore_it() {
    let mut tree = StageTree::new("run".into());
    tree.load(&definition());
    tree.observe_record(&boundary("work", "a", true, Some("model://old")));
    let history = tree.statuses();
    tree.observe_record(&boundary("work", "b", true, None));
    tree.seed(history);
    tree.observe_record(&boundary("work", "a", false, Some("model://stale")));
    assert!(!stage_line(&tree).contains('('));
    tree.observe_record(&boundary("work", "b", true, Some("model://new")));
    assert!(stage_line(&tree).contains("work (new)"));
    tree.observe_record(&boundary("work", "b", false, None));
    assert!(stage_line(&tree).contains("work (new)"));
}

#[test]
fn persisted_records_seed_the_same_labels_as_live_records() {
    let records = [
        boundary("work", "a", true, Some("model://provider/first")),
        boundary("work", "a", false, None),
        boundary("work", "b", true, Some("model://provider/latest")),
        task(
            "1.scout",
            "Scout",
            Some("model://openrouter/vendor/model?temperature=0"),
            false,
        ),
        task(
            "1.scout.1.fork",
            "Fork",
            Some("model://provider/fork"),
            false,
        ),
        task("2.unknown", "Scout", None, false),
        task("1.scout.1.fork", "Fork", None, true),
        task("1.scout", "Scout", None, true),
        task("2.unknown", "Scout", None, true),
        boundary("work", "b", false, None),
    ];
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("records.jsonl");
    let lines = records
        .iter()
        .map(|record| serde_json::to_string(record).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&path, lines).unwrap();
    let mut history = StageTree::new("run".into());
    history.load(&definition());
    for line in std::fs::read_to_string(path).unwrap().lines() {
        history.observe_record(&LogRecord::decode(line).unwrap());
    }
    let mut live = StageTree::new("run".into());
    live.load(&definition());
    for record in &records {
        live.observe_record(record);
    }
    for buffered in [false, true] {
        let mut fresh = StageTree::new("run".into());
        if !buffered {
            fresh.load(&definition());
        }
        fresh.seed(history.statuses());
        fresh.load(&definition());
        assert_eq!(fresh.rows, live.rows);
        assert_eq!(rendered(&fresh, 120), rendered(&live, 120));
        assert!(stage_line(&fresh).contains("work (provider/latest)"));
        let lines = rendered(&fresh, 240);
        assert!(lines
            .iter()
            .any(|line| line.contains("Scout scout (openrouter/vendor/model?temperature=0)")));
        assert!(lines
            .iter()
            .any(|line| line.contains("Fork fork (provider/fork)")));
        assert!(fresh
            .rows
            .iter()
            .any(|row| row.name == "Scout scout" && row.status == Status::Done));
        assert!(fresh
            .rows
            .iter()
            .any(|row| row.name == "Fork fork" && row.status == Status::Done));
        assert!(fresh
            .rows
            .iter()
            .any(|row| row.name == "Scout unknown" && row.status == Status::Done));
    }
}

#[test]
fn task_models_before_definition_survive_completion_and_older_seed() {
    for buffered in [false, true] {
        let mut history = StageTree::new("run".into());
        history.load(&definition());
        history.observe_record(&boundary("work", "b", true, Some("model://old-stage")));
        history.observe_record(&task("1.scout", "Scout", Some("model://old-task"), false));

        let mut tree = StageTree::new("run".into());
        if !buffered {
            tree.load(&definition());
        }
        tree.observe_record(&boundary("work", "b", true, Some("model://live-stage")));
        tree.observe_record(&task(
            "1.scout",
            "Scout",
            Some("model://openrouter/vendor/model?temperature=0"),
            false,
        ));
        tree.observe_record(&task("1.scout.1.fork", "Fork", Some("model://fork"), false));
        tree.observe_record(&task("2.unknown", "Scout", None, false));
        for (id, kind) in [
            ("1.scout", "Scout"),
            ("1.scout.1.fork", "Fork"),
            ("2.unknown", "Scout"),
        ] {
            tree.observe_record(&task(id, kind, None, true));
        }
        tree.seed(history.statuses());
        tree.load(&definition());
        assert!(stage_line(&tree).contains("work (live-stage)"));
        let scout = tree
            .rows
            .iter()
            .find(|row| matches!(&row.key, RowKey::Task { task, .. } if task == "1.scout"))
            .unwrap();
        let fork = tree
            .rows
            .iter()
            .find(|row| matches!(&row.key, RowKey::Task { task, .. } if task == "1.scout.1.fork"))
            .unwrap();
        assert_eq!(scout.name, "Scout scout");
        assert_eq!(scout.status, Status::Done);
        assert_eq!(fork.name, "Fork fork");
        assert_eq!(fork.status, Status::Done);
        assert_eq!(fork.depth, scout.depth + 1);
        assert!(tree
            .rows
            .iter()
            .any(|row| row.name == "Scout unknown" && row.status == Status::Done));
        assert!(rendered(&tree, 240)
            .iter()
            .any(|line| line.contains("Scout scout (openrouter/vendor/model?temperature=0)")));
        let narrow = rendered(&tree, 38);
        assert!(narrow.iter().any(|line| line.contains('…')));
        assert!(!narrow
            .iter()
            .any(|line| line.contains("openrouter/vendor/model?temperature=0")));
    }
}

#[test]
fn task_models_stay_local_and_rendered_usage_columns_remain_aligned() {
    let mut tree = StageTree::new("run".into());
    tree.load(&definition());
    tree.observe_record(&boundary("work", "a", true, Some("model://main")));
    tree.observe_record(&boundary(
        "work",
        "b",
        true,
        Some("model://provider/a-very-long-model-name"),
    ));
    tree.observe_record(&boundary(
        "check",
        "exec",
        true,
        Some("model://not-an-agent"),
    ));
    let mut task = boundary("work", "b", true, Some("model://delegate"));
    task.corr_id = task.corr_id.with_task("1.child");
    task.task_kind = Some("Scout".into());
    task.event = EventKind::LogLine {
        level: gremlins::events::LogLevel::Info,
        line: "task: begin".into(),
    };
    tree.observe_record(&task);
    // Even a boundary carrying a task correlation must not select the stage model.
    let mut task_boundary = boundary("work", "b", true, Some("model://contaminant"));
    task_boundary.corr_id = task_boundary.corr_id.with_task("1.child");
    tree.observe_record(&task_boundary);
    tree.observe_record(&task);
    assert!(stage_line(&tree).contains("work (provider/a-very-long-model-name)"));
    assert!(!stage_line(&tree).contains("delegate"));
    let totals = tree
        .rows
        .iter()
        .map(|row| {
            (
                row.key.clone(),
                RunUsage {
                    prompt_tokens: Some(123),
                    completion_tokens: Some(45),
                    turns: Some(6),
                    cost_usd: Some(0.12),
                    ..RunUsage::default()
                },
            )
        })
        .collect::<Vec<_>>();
    tree.apply_usage(1, totals);
    for width in [240, 38] {
        let rendered = rendered(&tree, width);
        let lines = &rendered[1..];
        let usage_column = lines[0][..lines[0].find("123").unwrap()].width();
        for (row, line) in tree.rows.iter().zip(lines) {
            let column = line[..line.find("123").unwrap()].width();
            assert_eq!(column, usage_column, "{line}");
            match &row.key {
                RowKey::Root | RowKey::Execution { .. } => assert!(!line.contains('('), "{line}"),
                RowKey::Stage(path) if path == "check" => assert!(!line.contains('('), "{line}"),
                _ => {}
            }
        }
        if width == 240 {
            assert!(lines
                .iter()
                .any(|line| line.contains("Scout child (delegate)")));
            assert!(lines.iter().any(|line| line.contains("#1")));
            assert!(lines.iter().any(|line| line.contains("#2")));
        } else {
            assert!(lines.iter().any(|line| line.contains('…')));
        }
    }
    assert_eq!(
        tree.rows
            .iter()
            .find(|row| row.key == RowKey::Stage("work".into()))
            .unwrap()
            .name,
        "work"
    );
}

#[test]
fn closing_first_boundary_keeps_identity_and_merges_only_matching_history() {
    for closing_model in [None, Some("model://live")] {
        let mut tree = StageTree::new("run".into());
        tree.load(&definition());
        tree.observe_record(&boundary("work", "b", false, closing_model));
        let mut older = StageTree::new("run".into());
        older.observe_record(&boundary("work", "a", true, Some("model://older")));
        tree.seed(older.statuses());
        assert_eq!(
            tree.models.get("work"),
            closing_model.map(|_| "model://live")
        );
        let mut matching = StageTree::new("run".into());
        matching.observe_record(&boundary("work", "b", true, Some("model://history")));
        tree.seed(matching.statuses());
        let expected = closing_model.unwrap_or("model://history");
        assert_eq!(tree.models.get("work"), Some(expected));
        assert!(stage_line(&tree).contains(&format!(
            "work ({})",
            expected.strip_prefix("model://").unwrap()
        )));
    }
}
