use crate::clients::tools::shell_command::run_shell_command;
use crate::clients::tools::{CommandContext, CommandStreams, JobTable};
use std::time::Duration;

fn context(jobs: JobTable) -> CommandContext {
    CommandContext {
        cwd: Some(std::env::temp_dir()),
        base_env: None,
        extra_env: None,
        command_streams: Some(CommandStreams::new(
            crate::executor::state::temporary_tool_streams(),
        )),
        jobs: Some(jobs),
        max_tool_output_bytes: 8192,
    }
}

#[tokio::test]
async fn wait_for_report_observes_completion_without_consuming_it() {
    let jobs = JobTable::for_run("wait-test");
    assert!(
        !tokio::time::timeout(Duration::from_millis(100), jobs.wait_for_report())
            .await
            .unwrap()
    );
    let ctx = context(jobs.clone());
    run_shell_command(&ctx, "sleep 0.2", None, 10, true).await;
    assert_eq!(jobs.list()[0]["state"], "running");
    assert!(
        tokio::time::timeout(Duration::from_secs(5), jobs.wait_for_report())
            .await
            .unwrap()
    );
    assert!(jobs.notices().0.contains("background finished: exit 0"));
    assert!(
        !tokio::time::timeout(Duration::from_millis(100), jobs.wait_for_report())
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn dropping_every_table_handle_stops_the_process_group() {
    let jobs = JobTable::for_run("drop-test");
    let ctx = context(jobs.clone());
    let result = run_shell_command(&ctx, "exec sleep 60", None, 10, true).await;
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
