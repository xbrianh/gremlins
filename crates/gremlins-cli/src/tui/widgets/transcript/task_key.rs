use gremlins::events::CorrId;

pub(super) fn task_row_key(corr: &CorrId) -> Option<&str> {
    let task = corr.task()?;
    if task.split(gremlins_magic_bus::HIERARCHY_SEPARATOR).count() == 2 {
        corr.launch()
    } else {
        None
    }
}
