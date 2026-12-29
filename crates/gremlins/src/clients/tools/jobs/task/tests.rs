use super::*;
use crate::clients::naked_conversation::NakedConversation;
use crate::clients::tools::jobs::JobTable;
use std::time::Duration;

fn launch(cancel: Arc<CancelToken>) -> TaskLaunch {
    TaskLaunch {
        cancel,
        kind: TaskKind::Scout,
        model: None,
        prompt: "inspect".into(),
        raw_tool_call_id: "call_1".into(),
        turn: 1,
    }
}

fn conversation() -> Box<dyn Conversation> {
    Box::new(NakedConversation::with_history(
        "inspect",
        Vec::new(),
        crate::config::RunLimits::default(),
    ))
}

#[tokio::test]
async fn scout_report_and_prefix_lookup() {
    let jobs = JobTable::for_run("task-test");
    let runner: TaskFn =
        Arc::new(|_, _| async { Ok(ToolOutcome::from(Ok("evidence".into()))) }.boxed());
    let id = jobs.start(spec(launch(CancelToken::new()), conversation(), runner));
    assert!(jobs.wait_for_report().await);
    let prefix = &id[..id.len() - 1];
    assert_eq!(
        jobs.output(prefix).await.unwrap(),
        format!("[done; task://{id}]\n# Scout\n\nevidence")
    );
    let (notice, receipt) = jobs.notices();
    assert_eq!(receipt.unwrap().ids, vec![id.clone()]);
    assert!(notice.starts_with(&format!(
        "[background finished: done; task=Scout; task://{id}; duration="
    )));
    assert!(notice.ends_with("]\n# Scout\n\nevidence\n"));
}

#[tokio::test]
async fn last_table_drop_cancels_child_and_aborts_uncooperative_runner() {
    let jobs = JobTable::for_run("task-drop");
    let child = CancelToken::new();
    let (dropped, observed) = tokio::sync::oneshot::channel::<()>();
    let dropped = Arc::new(Mutex::new(Some(dropped)));
    let runner: TaskFn = Arc::new(move |_, _| {
        let dropped = dropped.lock().unwrap().take().unwrap();
        async move {
            let _dropped = dropped;
            futures::future::pending::<ToolResult>().await
        }
        .boxed()
    });
    jobs.start(spec(launch(child.clone()), conversation(), runner));
    tokio::task::yield_now().await;
    let clone = jobs.clone();
    drop(jobs);
    assert!(!child.is_cancelled());
    drop(clone);
    assert!(child.is_cancelled());
    assert!(tokio::time::timeout(Duration::from_secs(1), observed)
        .await
        .unwrap()
        .is_err());
}
