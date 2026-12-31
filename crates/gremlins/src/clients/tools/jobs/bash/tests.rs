use crate::clients::tools::shell_command::run_shell_command;
use crate::clients::tools::{CommandContext, CommandStreams, JobTable};
use crate::events::{CorrId, EventContext, EventRoute};
use std::time::Duration;

fn context(jobs: JobTable) -> CommandContext {
    CommandContext {
        cwd: Some(std::env::temp_dir()),
        base_env: None,
        extra_env: None,
        command_streams: Some(CommandStreams::new(
            crate::executor::tool_streams::temporary_tool_streams(),
        )),
        jobs: Some(jobs),
        max_tool_output_bytes: 8192,
    }
}

#[tokio::test]
async fn wait_for_report_observes_completion_without_consuming_it() {
    let (_subscription, mut events) = crate::events::subscribe_run("wait-test");
    let jobs = JobTable::new();
    let route = EventRoute::new(CorrId::new().with_run("wait-test"), EventContext::default());
    assert!(
        !tokio::time::timeout(Duration::from_millis(100), jobs.wait_for_report())
            .await
            .unwrap()
    );
    let ctx = context(jobs.clone());
    run_shell_command(&ctx, &route, "sleep 0.2", None, 10, true).await;
    let rows = jobs.list();
    assert_eq!(rows[0]["state"], "running");
    assert!(
        tokio::time::timeout(Duration::from_secs(5), jobs.wait_for_report())
            .await
            .unwrap()
    );
    for expected in ["job_started", "job_exited"] {
        let received = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap();
        let gremlins_magic_bus::Recv::Event(event) = received else {
            panic!("expected job event");
        };
        assert_eq!(event.corr_id(), &route.corr_id);
        let wire = serde_json::to_value(event.kind()).unwrap();
        assert_eq!(wire["type"], expected);
        assert_eq!(wire["kind"], "bash");
        assert_eq!(wire["label"], "sleep 0.2");
    }
    assert!(jobs.notices().0.contains("background finished: exit 0"));
    assert!(
        !tokio::time::timeout(Duration::from_millis(100), jobs.wait_for_report())
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn stop_and_report_requires_the_matching_uri_kind() {
    let jobs = JobTable::new();
    let route = EventRoute::new(
        CorrId::new().with_run("stop-uri-kind-test"),
        EventContext::default(),
    );
    let ctx = context(jobs.clone());
    run_shell_command(&ctx, &route, "exec sleep 60", None, 10, true).await;
    let rows = jobs.list();
    let id = rows[0]["id"].as_str().unwrap();
    let wrong_reference = format!("task://{}", &id[..1]);
    let error = jobs.stop_and_report(&wrong_reference).await.err().unwrap();
    assert_eq!(error, format!("unknown job: {wrong_reference}"));
    assert_eq!(jobs.list()[0]["state"], "running");

    let (result, _receipt) = tokio::time::timeout(
        Duration::from_secs(5),
        jobs.stop_and_report(&format!("bash://{id}")),
    )
    .await
    .expect("stopping the Bash job should finish promptly")
    .unwrap();
    assert!(result.contains("stopped"));
    assert_eq!(jobs.list()[0]["state"], "stopped");
    assert!(!jobs.has_outstanding());
    assert!(jobs.notices().0.is_empty());
}

#[tokio::test]
async fn dropping_every_table_handle_stops_the_process_group() {
    let jobs = JobTable::new();
    let route = EventRoute::new(CorrId::new().with_run("drop-test"), EventContext::default());
    let ctx = context(jobs.clone());
    let result = run_shell_command(&ctx, &route, "exec sleep 60", None, 10, true).await;
    let pgid: i32 = result
        .text
        .split("[process group: ")
        .nth(1)
        .unwrap()
        .split(']')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(unsafe { libc::kill(-pgid, 0) }, 0);
    drop(ctx);
    drop(jobs);
    tokio::time::timeout(Duration::from_secs(5), async {
        while unsafe { libc::kill(-pgid, 0) } == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("dropped table should stop and reap its process group");
}
