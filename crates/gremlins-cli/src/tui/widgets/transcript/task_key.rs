use gremlins::events::CorrId;

pub(super) fn task_row_key(corr: &CorrId) -> Option<&str> {
    let task = corr.task()?;
    if task.split(gremlins_magic_bus::HIERARCHY_SEPARATOR).count() == 2 {
        corr.launch()
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_keys_require_a_direct_task_and_launch() {
        for corr in [
            CorrId::new(),
            CorrId::new().with_launch("l"),
            CorrId::new().with_task("1.ab"),
            CorrId::new().with_task("ab").with_launch("l"),
            CorrId::new().with_task("1.ab.2.cd").with_launch("l"),
            CorrId::new().with_task("1.ab.2.cd.3.ef").with_launch("l"),
        ] {
            assert_eq!(task_row_key(&corr), None);
        }
        assert_eq!(
            task_row_key(&CorrId::new().with_task("1.ab").with_launch("l")),
            Some("l")
        );
    }
}
