//! Stage and model-path fields are read projections of the durable cursor.
use serde_json::{Map, Value};

struct CursorProjection<'a> {
    names: Vec<&'a str>,
    prefix: &'a str,
    done: bool,
}

impl<'a> CursorProjection<'a> {
    /// Parallel groups are a display boundary: no branch or rewind seed claims
    /// a unique active stage in the group's checkpoint.
    fn derive(tree: &'a Map<String, Value>) -> Option<Self> {
        let mut frame = tree.get("cursor")?;
        let mut names = vec![frame.get("name")?.as_str()?];
        while frame["type"] == "sequence" && frame["done"] != true {
            let Some(child) = frame.get("child") else {
                break;
            };
            let Some(name) = child.get("name").and_then(Value::as_str) else {
                break;
            };
            names.push(name);
            frame = child;
        }
        Some(Self {
            names,
            prefix: tree
                .get("model_stage_prefix")
                .and_then(Value::as_str)
                .unwrap_or(""),
            done: frame["done"] == true,
        })
    }

    fn model_path(&self) -> String {
        let path = self.names.join("/");
        if self.prefix.is_empty() {
            path
        } else {
            format!("{}/{path}", self.prefix)
        }
    }

    fn display_fields(&self) -> Map<String, Value> {
        let mut fields = Map::new();
        fields.insert("stage".into(), self.names[0].into());
        fields.insert("model_stage_path".into(), self.model_path().into());
        if self.names.len() > 1 {
            fields.insert(
                "sub_stage".into(),
                self.names.last().unwrap().to_string().into(),
            );
            if !self.done {
                let parents = self.names[..self.names.len() - 1]
                    .iter()
                    .map(|name| Value::String((*name).into()))
                    .collect();
                fields.insert("active_sequence".into(), Value::Array(parents));
            }
        }
        fields
    }
}

pub(super) fn project(tree: &mut Map<String, Value>) {
    for key in ["stage", "sub_stage", "active_sequence", "model_stage_path"] {
        tree.remove(key);
    }
    if let Some(derived) = CursorProjection::derive(tree) {
        let fields = derived.display_fields();
        tree.extend(fields);
    }
}

pub(super) fn root_stage(tree: &Map<String, Value>) -> Option<&str> {
    tree.get("cursor")?.get("name")?.as_str()
}

pub(super) fn model_path(tree: &Map<String, Value>) -> Option<String> {
    CursorProjection::derive(tree).map(|derived| derived.model_path())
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
        assert_eq!(model_path(&tree).as_deref(), Some("fan"));
        project(&mut tree);
        assert_eq!(tree["stage"], "fan");
        assert!(!tree.contains_key("sub_stage"));
        assert!(!tree.contains_key("active_sequence"));
    }

    #[test]
    fn nested_cursor_overrides_stale_fields_and_scopes_models() {
        let mut tree = json!({"stage":"stale", "sub_stage":"stale", "model_stage_path":"stale", "active_sequence":["stale"], "model_stage_prefix":"fan/branch",
            "cursor":{"name":"pipeline","type":"sequence","done":false,"iteration":2,
                "child":{"name":"review","type":"sequence","done":false,
                    "child":{"name":"work","type":"agent","done":false}}}}).as_object().unwrap().clone();
        assert_eq!(root_stage(&tree), Some("pipeline"));
        assert_eq!(
            model_path(&tree).as_deref(),
            Some("fan/branch/pipeline/review/work")
        );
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
    fn absent_cursor_clears_stale_fields() {
        let mut tree = json!({"stage":"stale","sub_stage":"stale","active_sequence":["stale"],"model_stage_path":"stale"}).as_object().unwrap().clone();
        project(&mut tree);
        assert!(tree.is_empty());
    }
}
