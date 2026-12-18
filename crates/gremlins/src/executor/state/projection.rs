//! Stage and model-path fields are read projections of the durable cursor.
use serde_json::{Map, Value};

pub(crate) fn is_projected(key: &str) -> bool {
    matches!(
        key,
        "stage" | "sub_stage" | "active_sequence" | "model_stage_path"
    )
}

/// Parallel groups are intentionally a display boundary. Their branches run in
/// independent attempt stores, and multiple branches may be active at once.
/// Following an arbitrary branch (or a not-yet-dispatched rewind seed) would
/// falsely report a unique active stage and would mis-target the group's model.
/// Each child projects its own nested cursor with its model-stage prefix.
fn fields(tree: &Map<String, Value>) -> Map<String, Value> {
    let mut result = Map::new();
    let Some(root) = tree.get("cursor") else {
        return result;
    };
    let Some(name) = root.get("name").and_then(Value::as_str) else {
        return result;
    };
    let stage = name.to_owned();
    let mut frame = root;
    let mut path = vec![stage.clone()];
    let mut sequences = Vec::new();
    while frame["type"] == "sequence" && frame["done"] != true {
        let Some(child) = frame.get("child") else {
            break;
        };
        let Some(name) = child.get("name").and_then(Value::as_str) else {
            break;
        };
        sequences.push(frame["name"].clone());
        path.push(name.to_owned());
        frame = child;
    }
    let sub_stage = (path.len() > 1).then(|| frame["name"].clone());
    let active = frame["done"] != true && !sequences.is_empty();
    let prefix = tree
        .get("model_stage_prefix")
        .and_then(Value::as_str)
        .unwrap_or("");
    let path = if prefix.is_empty() {
        path.join("/")
    } else {
        format!("{prefix}/{}", path.join("/"))
    };
    result.insert("stage".into(), stage.into());
    result.insert("model_stage_path".into(), path.into());
    if let Some(sub_stage) = sub_stage {
        result.insert("sub_stage".into(), sub_stage);
    }
    if active {
        result.insert("active_sequence".into(), sequences.into());
    }
    result
}

pub(crate) fn project(tree: &mut Map<String, Value>) {
    let projected = fields(tree);
    for key in ["stage", "sub_stage", "active_sequence", "model_stage_path"] {
        tree.remove(key);
    }
    tree.extend(projected);
}

/// Read a projection without cloning unrelated state, registry, or history data.
pub(crate) fn borrowed_field(tree: &Map<String, Value>, key: &str) -> Option<Value> {
    fields(tree).remove(key)
}

pub(crate) fn field(tree: Map<String, Value>, key: &str) -> Option<Value> {
    borrowed_field(&tree, key)
}

pub(crate) fn string(value: Option<Value>) -> String {
    match value {
        Some(Value::String(value)) => value,
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parallel_group_does_not_claim_an_arbitrary_active_branch() {
        let mut tree = json!({"cursor": {"name":"fan", "type":"parallel", "done":false,
            "branches": {"left":{"done":false,"cursor_run_id":"left"},
                "right":{"done":false,"rewind_seed":{"cursor":{"name":"work"}}}}}})
        .as_object()
        .unwrap()
        .clone();
        assert_eq!(
            borrowed_field(&tree, "model_stage_path"),
            Some(json!("fan"))
        );
        project(&mut tree);
        assert_eq!(tree["stage"], "fan");
        assert!(!tree.contains_key("sub_stage"));
        assert!(!tree.contains_key("active_sequence"));
    }

    #[test]
    fn nested_cursor_overrides_stale_fields_and_scopes_models() {
        let mut tree = json!({"stage":"stale", "sub_stage":"stale", "model_stage_path":"stale", "model_stage_prefix":"fan/branch",
            "cursor":{"name":"pipeline","type":"sequence","done":false,"iteration":2,
                "child":{"name":"review","type":"sequence","done":false,
                    "child":{"name":"work","type":"agent","done":false}}}}).as_object().unwrap().clone();
        project(&mut tree);
        assert_eq!(tree["stage"], "pipeline");
        assert_eq!(tree["sub_stage"], "work");
        assert_eq!(tree["active_sequence"], json!(["pipeline", "review"]));
        assert_eq!(tree["model_stage_path"], "fan/branch/pipeline/review/work");
    }

    #[test]
    fn completed_cursor_preserves_display_without_active_sequence() {
        let mut tree = json!({"status":"done", "cursor":{"name":"pipeline","type":"sequence","done":true},"active_sequence":["stale"],"sub_stage":"stale"}).as_object().unwrap().clone();
        project(&mut tree);
        assert_eq!(tree["stage"], "pipeline");
        assert_eq!(tree["model_stage_path"], "pipeline");
        assert!(!tree.contains_key("active_sequence"));
        assert!(!tree.contains_key("sub_stage"));
    }

    #[test]
    fn absent_cursor_never_uses_legacy_fields() {
        let mut tree = json!({"stage":"stale","sub_stage":"stale","active_sequence":["stale"],"model_stage_path":"stale"}).as_object().unwrap().clone();
        project(&mut tree);
        assert!(tree.is_empty());
    }
}
