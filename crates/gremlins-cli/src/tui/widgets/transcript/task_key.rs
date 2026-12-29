use gremlins::events::CorrId;

pub(super) fn task_row_key(corr: &CorrId) -> Option<String> {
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
