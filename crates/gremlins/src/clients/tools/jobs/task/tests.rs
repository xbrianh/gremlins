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
    let (_subscription, mut events) = crate::events::subscribe_run("task-test");
    let jobs = JobTable::new();
    let runner: TaskFn =
        Arc::new(|_, _| async { Ok(ToolOutcome::from(Ok("evidence".into()))) }.boxed());
    let id = jobs.start(
        spec(launch(CancelToken::new()), conversation(), runner),
        crate::events::EventRoute::new(
            crate::events::CorrId::new().with_run("task-test"),
            crate::events::EventContext::default(),
        ),
    );
    assert!(jobs.wait_for_report().await);
    for expected in ["job_started", "job_exited"] {
        let received = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap();
        let gremlins_magic_bus::Recv::Event(event) = received else {
            panic!("expected job event");
        };
        assert_eq!(
            event.corr_id(),
            &crate::events::CorrId::new().with_run("task-test")
        );
        let wire = serde_json::to_value(event.kind()).unwrap();
        assert_eq!(wire["type"], expected);
        assert_eq!(wire["id"], id);
        assert_eq!(wire["kind"], "task");
        assert_eq!(wire["label"], "Scout: inspect");
    }
    let rows = jobs.list();
    assert_eq!(rows[0]["kind"], "task");
    assert_eq!(rows[0]["label"], "Scout: inspect");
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
    let jobs = JobTable::new();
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
    jobs.start(
        spec(launch(child.clone()), conversation(), runner),
        crate::events::EventRoute::new(
            crate::events::CorrId::new().with_run("task-drop"),
            crate::events::EventContext::default(),
        ),
    );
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
