use crate::stage_spec::node::StageSpec;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum StagePathError {
    #[error("invalid stage path")]
    EmptyComponent,
    #[error("unknown stage path component {0:?}")]
    Unknown(String),
}

/// Resolve an exact dot-separated path, returning its root-to-target chain.
pub(crate) fn resolve_stage_path<'a>(
    stages: &'a [StageSpec],
    path: &str,
) -> Result<Vec<&'a StageSpec>, StagePathError> {
    if path.split('.').any(str::is_empty) {
        return Err(StagePathError::EmptyComponent);
    }
    let mut siblings = stages;
    let mut result = Vec::new();
    for name in path.split('.') {
        let stage = siblings
            .iter()
            .find(|stage| stage.name() == name)
            .ok_or_else(|| StagePathError::Unknown(name.to_owned()))?;
        result.push(stage);
        siblings = stage.body();
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
    use crate::builders::exec::ExecBuilder;

    fn exec(name: &str, command: &str) -> StageSpec {
        ExecBuilder::new(name).cmd(command).build().unwrap()
    }

    fn sequence(name: &str, body: Vec<StageSpec>) -> StageSpec {
        SequenceBuilder::new(name).stages(body).build().unwrap()
    }

    #[test]
    fn resolve_uses_exact_names_in_qualified_scopes() {
        let stages = vec![
            sequence(
                "left",
                vec![exec("check", "true"), exec("check-more", "true")],
            ),
            ParallelBuilder::new("right")
                .stage(sequence("nested", vec![exec("check", "true")]))
                .build()
                .unwrap(),
        ];
        let path = resolve_stage_path(&stages, "right.nested.check").unwrap();
        assert!(std::ptr::eq(path[0], &stages[1]));
        assert!(std::ptr::eq(path[1], &stages[1].body()[0]));
        assert!(std::ptr::eq(path[2], &path[1].body()[0]));
        let left = resolve_stage_path(&stages, "left.check").unwrap();
        assert!(std::ptr::eq(left[1], &stages[0].body()[0]));
        assert_eq!(
            resolve_stage_path(&stages, "left.check-more").unwrap()[1].name(),
            "check-more"
        );
        assert!(resolve_stage_path(&stages, "left.chec").is_err());
        assert!(resolve_stage_path(&stages, "Left.check").is_err());
    }

    #[test]
    fn resolve_rejects_unknown_empty_and_leaf_children() {
        let mut empty = sequence("empty", vec![exec("unused", "true")]);
        if let StageSpec::Sequence { body, .. } = &mut empty {
            body.clear();
        }
        let stages = vec![sequence("group", vec![exec("leaf", "true")]), empty];
        for path in [
            vec![],
            vec![""],
            vec!["missing"],
            vec!["leaf"],
            vec!["group", "missing"],
            vec!["group", ""],
            vec!["group", "leaf", "child"],
            vec!["empty", "child"],
        ] {
            assert!(
                resolve_stage_path(&stages, &path.join(".")).is_err(),
                "path: {path:?}"
            );
        }
    }
}
