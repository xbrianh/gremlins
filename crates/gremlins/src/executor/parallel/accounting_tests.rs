//! Exercise accounting through real forked, supervised parallel children.
use super::*;
use crate::builders::agent::AgentBuilder;
use crate::builders::composite::{ParallelBuilder, SequenceBuilder};
use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, test_ctx};
use crate::clients::agent::scripted::{done, Scripted, Step};
use crate::clients::backend::{Backend, ClientError, RunParams};
use crate::clients::client::install_test_backend;
use crate::clients::protocol::CompletedRun;
use crate::clients::InteractiveSession;
use crate::definition::StageSpec;
use crate::executor::accounting::UsageRecordKind;
use crate::executor::accounting_test_support::{read_json, records, usage_rows};
use crate::executor::state::FileSystemStateStore;
use crate::executor::test_harness::GremlinBuilder;
use serde_json::{json, Value};
use tokio::sync::Notify;

#[derive(Clone, Default)]
struct Gate {
    reached: Arc<Notify>,
    release: Arc<Notify>,
}

struct Native {
    tokens: u64,
    fail: bool,
    before: Option<Gate>,
    after: Option<Gate>,
}

#[async_trait::async_trait]
impl Backend for Native {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let mut steps = Vec::new();
        if let Some(gate) = &self.before {
            steps.push(Step::Wait {
                started: gate.reached.clone(),
                release: gate.release.clone(),
            });
        }
        steps.push(Step::Events(done(self.tokens)));
        let prompt = params.prompt.clone();
        let mut ctx = test_ctx(params.cwd.clone());
        ctx.params = params;
        let result = run_agent_loop(
            Scripted::steps([steps]).erase("parallel-accounting"),
            &prompt,
            ctx,
            crate::clients::CancelToken::new(),
            loop_opts(None),
            interactive,
        )
        .await;
        if let Some(gate) = &self.after {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
        if self.fail {
            Err(ClientError::Runtime {
                message: "failed after billed request".into(),
            })
        } else {
            result
        }
    }

    fn model(&self) -> &str {
        "parallel-accounting"
    }
}

fn native(tokens: u64) -> Native {
    Native {
        tokens,
        fail: false,
        before: None,
        after: None,
    }
}

fn agent(name: &str, backend: impl Backend + 'static, command: bool) -> StageSpec {
    // A unique spec prevents concurrently running tests replacing each other's backend.
    let spec = format!(
        "{}/parallel-accounting-{}",
        if command { "cmd" } else { "anthropic" },
        uuid::Uuid::new_v4()
    );
    let model = ModelURI::parse(&spec).unwrap();
    install_test_backend(&model.to_string(), Arc::new(backend));
    AgentBuilder::new(name)
        .model(model)
        .prompt("finish")
        .build()
        .unwrap()
}

fn group(children: impl IntoIterator<Item = StageSpec>) -> StageSpec {
    children
        .into_iter()
        .fold(ParallelBuilder::new("group"), |b, child| b.stage(child))
        .build()
        .unwrap()
}

async fn fixture(stage: StageSpec) -> (crate::test_support::Sandbox, Gremlin, ExecutorStage) {
    let (sandbox, mut gremlin) = GremlinBuilder::new([stage]).random_id().build();
    let stage = gremlin.definition.next_stage().await.unwrap();
    (sandbox, gremlin, stage)
}

async fn run(stage: &ExecutorStage, gremlin: &mut Gremlin) -> Result<(), RunError> {
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        run_parallel(stage, gremlin, "", "", None, None),
    )
    .await
    .expect("parallel accounting stalled")
}

fn assert_projection(path: &std::path::Path, tokens: u64, expected: &[(&str, String)]) {
    let paths: Vec<_> = expected.iter().map(|(path, _)| *path).collect();
    let journal = records(path);
    assert_eq!(
        journal.len(),
        paths.len(),
        "one durable charge per child request"
    );
    assert_eq!(
        read_json(path, "state.json")["token_usage"]["prompt_tokens"],
        tokens
    );
    let mut actual: Vec<_> = journal
        .iter()
        .map(|r| crate::executor::accounting::projection_path(&r.corr_id).unwrap())
        .collect();
    actual.sort_unstable();
    let mut expected_paths = paths.to_vec();
    expected_paths.sort_unstable();
    assert_eq!(actual, expected_paths);
    let rows = usage_rows(path);
    assert_eq!(rows.len(), paths.len(), "no legacy rows duplicated at join");
    assert_eq!(
        rows.iter()
            .map(|r| r["prompt_tokens"].as_u64().unwrap())
            .sum::<u64>(),
        tokens
    );
    let mut row_paths: Vec<_> = rows
        .iter()
        .map(|r| r["stage"].as_str().unwrap().to_owned())
        .collect();
    row_paths.sort();
    let mut dotted: Vec<_> = paths.iter().map(|p| p.replace('/', ".")).collect();
    dotted.sort();
    assert_eq!(row_paths, dotted);
    let mut actual: Vec<_> = rows
        .iter()
        .map(|row| {
            assert!(row["stage_run_id"]
                .as_str()
                .is_some_and(|id| !id.is_empty()));
            (
                row["stage"].as_str().unwrap().to_owned(),
                row["run_id"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    actual.sort();
    let mut expected: Vec<_> = expected
        .iter()
        .map(|(path, run)| (path.replace('/', "."), run.clone()))
        .collect();
    expected.sort();
    assert_eq!(actual, expected);
    let mut journal_ids: Vec<_> = journal
        .iter()
        .map(|record| {
            (
                record.corr_id.stage().unwrap().to_owned(),
                record.corr_id.run().unwrap().to_owned(),
            )
        })
        .collect();
    journal_ids.sort();
    assert_eq!(journal_ids, expected);
}

#[tokio::test]
async fn native_children_charge_once_and_resume_replay_is_deduplicated() {
    let (_sandbox, mut gremlin, stage) = fixture(group([
        agent("a", native(10), false),
        agent("b", native(20), false),
    ]))
    .await;
    run(&stage, &mut gremlin).await.unwrap();
    let path = gremlin.state.state_dir();
    assert_projection(
        &path,
        30,
        &[
            ("a", format!("{}.group.1.a", gremlin.id)),
            ("b", format!("{}.group.1.b", gremlin.id)),
        ],
    );
    assert!(records(&path)
        .iter()
        .all(|r| r.kind == UsageRecordKind::Request));
    assert!(read_json(&path, "state.json")
        .get("total_cost_usd")
        .is_none());
    let journal = records(&path);
    assert_ne!(journal[0].usage.request_id, journal[1].usage.request_id);
    let rows = std::fs::read(path.join("token_usage.jsonl")).unwrap();
    // The actual resume guard must skip finished children, not fold them again.
    run(&stage, &mut gremlin).await.unwrap();
    let reopened = FileSystemStateStore::from_path(path.clone());
    reopened.recover_native_accounting().unwrap();
    let log = std::fs::read_to_string(path.join("log")).unwrap();
    for record in &journal {
        let line = log
            .split_inclusive('\n')
            .find(|line| {
                let dispatch = crate::log_record::LogRecord::decode(line).unwrap();
                dispatch.corr_id == record.corr_id
                    && matches!(dispatch.event, crate::events::EventKind::ModelCallUsage { usage }
                        if usage.request_id == record.usage.request_id)
            })
            .expect("original usage dispatch");
        reopened
            .native_accounting_event(record, line.as_bytes())
            .unwrap();
    }
    assert_projection(
        &path,
        30,
        &[
            ("a", format!("{}.group.1.a", gremlin.id)),
            ("b", format!("{}.group.1.b", gremlin.id)),
        ],
    );
    assert_eq!(std::fs::read(path.join("token_usage.jsonl")).unwrap(), rows);
}

#[tokio::test]
async fn metered_native_child_with_parent_log_writer_preserves_usage_once() {
    use crate::events::{init_bus, CorrId, EventKind, Recv, SubscriberRegistration};
    use crate::log_record::LogRecord;

    let (_sandbox, mut gremlin, stage) = fixture(group([agent("a", native(10), false)])).await;
    let path = gremlin.state.state_dir();
    let id = gremlin.id.to_string();
    let (_observer, mut observed) = init_bus()
        .subscribe(SubscriberRegistration::lossless(
            CorrId::new().with_run(&id),
        ))
        .unwrap();
    // Attach the same writer used by a supervised parent, not a test substitute.
    let (_interactive, writer, subscription) =
        supervisor::lifecycle::setup_gremlin_channels(&mut gremlin);
    run(&stage, &mut gremlin).await.unwrap();
    run(&stage, &mut gremlin).await.unwrap();
    drop(subscription);
    writer.close().await;

    let emitted = crate::test_support::within(5, "native child usage dispatch", async {
        loop {
            if let Recv::Event(event) = observed.recv().await {
                if matches!(event.kind(), EventKind::ModelCallUsage { .. }) {
                    break event;
                }
            }
        }
    })
    .await;
    let usage: Vec<_> = std::fs::read_to_string(path.join("log"))
        .unwrap()
        .lines()
        .map(|line| LogRecord::decode(line).unwrap())
        .filter(|record| matches!(record.event, EventKind::ModelCallUsage { .. }))
        .collect();
    assert_eq!(
        usage.len(),
        1,
        "collector and supervisor must not double-write usage"
    );
    let record = &usage[0];
    assert_eq!(
        record.corr_id,
        *emitted.corr_id(),
        "preserve the full child CorrId"
    );
    assert_ne!(record.corr_id.run(), Some(id.as_str()));
    assert!(record.corr_id.stage_run_id().is_some());
    assert_eq!(record.seq, emitted.seq());
    assert_eq!(record.ts, emitted.ts().wall_millis());
    assert_eq!(
        read_json(&path, "state.json")["token_usage"]["prompt_tokens"],
        10
    );
    let rows = usage_rows(&path);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["prompt_tokens"], 10);
    assert_eq!(rows[0]["stage"], "a");
    assert_eq!(rows[0]["run_id"], format!("{id}.group.1.a"));
    assert!(rows[0]["stage_run_id"].as_str().is_some());
}

#[tokio::test]
async fn relaunched_parent_mid_group_preserves_usage_without_replaying_charges() {
    let gate = Gate::default();
    let spec = group([agent(
        "a",
        Native {
            after: Some(gate.clone()),
            ..native(10)
        },
        false,
    )]);
    let snapshot = json!({
        "__gremlins_expanded__": true,
        "name": "test",
        "default_model": "cmd/true",
        "stages": [spec.to_json()]
    });
    let (_sandbox, mut gremlin, stage) = fixture(spec).await;
    let (shutdown_tx, _rx) = tokio::sync::watch::channel(false);
    let registry = Arc::new(supervisor::run_registry::RunRegistry::new(shutdown_tx));
    gremlin.runtime_config.registry = Some(registry.clone());
    let path = gremlin.state.state_dir();
    let id = gremlin.id.to_string();
    gremlin
        .state
        .initialize_definition(&serde_json::to_vec(&snapshot).unwrap())
        .unwrap();
    gremlin.state.patch(
        &[],
        &serde_json::Map::from_iter([(
            "definition_path".into(),
            json!(path.join("definition.json")),
        )]),
    );
    let interrupted = async {
        gate.reached.notified().await;
        crate::executor::accounting_test_support::wait_for_projection(
            "interrupted parallel parent",
            &path,
            1,
            1,
        )
        .await;
    };
    tokio::select! {
        result = run(&stage, &mut gremlin) => panic!("group finished before interruption: {result:?}"),
        () = interrupted => {}
    }
    assert_projection(&path, 10, &[("a", format!("{id}.group.1.a"))]);
    let original = records(&path)[0].clone();
    registry.stop_and_reap(&format!("{id}.group.1.a")).await;
    drop(gremlin);

    // Reconstruct the parent from disk, rather than reusing its collector or handle.
    let mut resumed = Gremlin::from(&id).unwrap();
    resumed.init_runtime(None).await.unwrap();
    resumed.runtime_config.registry = Some(registry);
    let stage = resumed.definition.next_stage().await.unwrap();
    let release = async {
        gate.reached.notified().await;
        gate.release.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        tokio::join!(run(&stage, &mut resumed), release)
    })
    .await
    .expect("resumed parallel accounting gate stalled");
    result.unwrap();
    // The interrupted billed request and the new request are distinct charges.
    assert_projection(
        &path,
        20,
        &[
            ("a", format!("{id}.group.1.a")),
            ("a", format!("{id}.group.1.a")),
        ],
    );
    let journal = records(&path);
    assert_eq!(journal[0].usage.request_id, original.usage.request_id);
    assert_ne!(journal[0].usage.request_id, journal[1].usage.request_id);
    run(&stage, &mut resumed).await.unwrap();
    assert_projection(
        &path,
        20,
        &[
            ("a", format!("{id}.group.1.a")),
            ("a", format!("{id}.group.1.a")),
        ],
    );
}

#[tokio::test]
async fn parent_commits_native_usage_while_child_is_still_gated() {
    let gate = Gate::default();
    let (_sandbox, mut gremlin, stage) = fixture(group([agent(
        "a",
        Native {
            after: Some(gate.clone()),
            ..native(10)
        },
        false,
    )]))
    .await;
    let path = gremlin.state.state_dir();
    let id = gremlin.id.to_string();
    let commits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = commits.clone();
    let corr = crate::events::CorrId::new().with_run(gremlin.id.as_str());
    let expected = corr.clone();
    let (_subscription, _receiver) = crate::events::init_bus()
        .subscribe_filtered(
            crate::events::SubscriberRegistration::lossless(corr),
            move |event| {
                if event.corr_id() == &expected
                    && matches!(
                        event.kind(),
                        crate::events::EventKind::UsageCommitted { .. }
                    )
                {
                    observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                true
            },
        )
        .unwrap();
    let observe = async {
        gate.reached.notified().await;
        crate::executor::accounting_test_support::wait_for_projection(
            "parallel live child",
            &path,
            1,
            1,
        )
        .await;
        assert_projection(&path, 10, &[("a", format!("{id}.group.1.a"))]);
        crate::test_support::within(5, "parent usage commit before child release", async {
            while commits.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        gate.release.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        tokio::join!(run(&stage, &mut gremlin), observe)
    })
    .await
    .expect("parallel accounting observation gate stalled");
    result.unwrap();
    assert_projection(&path, 10, &[("a", format!("{id}.group.1.a"))]);
}

#[tokio::test]
async fn failing_native_child_keeps_billed_usage_and_stage_row() {
    let (_sandbox, mut gremlin, stage) = fixture(group([agent(
        "bad",
        Native {
            fail: true,
            ..native(15)
        },
        false,
    )]))
    .await;
    assert!(run(&stage, &mut gremlin).await.is_err());
    assert_projection(
        &gremlin.state.state_dir(),
        15,
        &[("bad", format!("{}.group.1.bad", gremlin.id))],
    );
}

#[tokio::test]
async fn nested_sequence_and_two_parallel_levels_preserve_structural_paths() {
    let seq = SequenceBuilder::new("sequence")
        .stage(agent("a", native(10), false))
        .build()
        .unwrap();
    let nested = ParallelBuilder::new("inner")
        .stage(agent("b", native(20), false))
        .build()
        .unwrap();
    let branch = SequenceBuilder::new("branch")
        .stage(nested)
        .build()
        .unwrap();
    let outer = SequenceBuilder::new("outer")
        .stage(group([seq, branch]))
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, stage) = fixture(outer).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::executor::run::run_stage(&stage, &mut gremlin),
    )
    .await
    .expect("nested parallel accounting stalled")
    .unwrap();
    assert_projection(
        &gremlin.state.state_dir(),
        30,
        &[
            ("sequence/a", format!("{}.group.1.sequence", gremlin.id)),
            ("b", format!("{}.group.1.branch.inner.1.b", gremlin.id)),
        ],
    );
    let rows = usage_rows(&gremlin.state.state_dir());
    for (stage, tokens) in [("sequence.a", 10), ("b", 20)] {
        let row = rows.iter().find(|row| row["stage"] == stage).unwrap();
        assert_eq!(row["prompt_tokens"], tokens);
    }
}

#[tokio::test]
async fn same_named_groups_in_distinct_sequences_preserve_both_children() {
    let sequence = |name, tokens| {
        SequenceBuilder::new(name)
            .stage(
                ParallelBuilder::new("g")
                    .stage(agent("c", native(tokens), false))
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap()
    };
    let outer = SequenceBuilder::new("outer")
        .stage(sequence("left", 10))
        .stage(sequence("right", 20))
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, stage) = fixture(outer).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::executor::run::run_stage(&stage, &mut gremlin),
    )
    .await
    .expect("same-named parallel groups stalled")
    .unwrap();
    assert_projection(
        &gremlin.state.state_dir(),
        30,
        &[
            ("c", format!("{}.g.1.c", gremlin.id)),
            ("c", format!("{}.g.2.c", gremlin.id)),
        ],
    );
    let rows = usage_rows(&gremlin.state.state_dir());
    for (ordinal, tokens) in [(1, 10), (2, 20)] {
        let id = format!("{}.g.{ordinal}.c", gremlin.id);
        let row = rows.iter().find(|row| row["run_id"] == id).unwrap();
        assert_eq!(row["prompt_tokens"], tokens);
    }
}

#[derive(Default)]
struct Command {
    cost: Option<f64>,
    before: Option<Gate>,
}
#[async_trait::async_trait]
impl Backend for Command {
    async fn run(
        &self,
        _params: RunParams,
        _interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        if let Some(gate) = &self.before {
            gate.reached.notify_one();
            gate.release.notified().await;
        }
        Ok(serde_json::from_value(json!({
            "exit_code": 0, "text_result": "finished",
            "cost_usd": self.cost,
            "token_usage": { "prompt_tokens": 12, "completion_tokens": 2, "turns": 1 }
        }))
        .unwrap())
    }
    fn model(&self) -> &str {
        "parallel-command"
    }
    fn name(&self) -> &'static str {
        "cmd"
    }
}

#[tokio::test]
async fn command_only_children_use_one_aggregate_each() {
    let (_sandbox, mut gremlin, stage) = fixture(group([
        agent("a", Command::default(), true),
        agent("b", Command::default(), true),
    ]))
    .await;
    run(&stage, &mut gremlin).await.unwrap();
    let path = gremlin.state.state_dir();
    assert_projection(
        &path,
        24,
        &[
            ("a", format!("{}.group.1.a", gremlin.id)),
            ("b", format!("{}.group.1.b", gremlin.id)),
        ],
    );
    assert!(records(&path)
        .iter()
        .all(|r| r.kind == UsageRecordKind::ReportedAggregate));
}

#[tokio::test]
async fn command_child_cost_is_live_before_join_and_not_doubled_at_join() {
    let gate = Gate::default();
    let (_sandbox, mut gremlin, stage) = fixture(group([
        agent(
            "a",
            Command {
                cost: Some(0.25),
                before: None,
            },
            true,
        ),
        agent(
            "b",
            Command {
                cost: Some(0.5),
                before: Some(gate.clone()),
            },
            true,
        ),
    ]))
    .await;
    let path = gremlin.state.state_dir();
    let id = gremlin.id.to_string();
    let (_subscriber, mut receiver) = crate::events::subscribe_run(&id);
    let observe = async {
        gate.reached.notified().await;
        crate::executor::accounting_test_support::wait_for_projection(
            "parallel live command cost",
            &path,
            1,
            1,
        )
        .await;
        assert_projection(&path, 12, &[("a", format!("{id}.group.1.a"))]);
        assert_eq!(read_json(&path, "state.json")["total_cost_usd"], 0.25);
        crate::test_support::within(5, "parent cost commit before child release", async {
            loop {
                if let crate::events::Recv::Event(event) = receiver.recv().await {
                    if event.corr_id().run() != Some(id.as_str()) {
                        continue;
                    }
                    if let crate::events::EventKind::UsageCommitted { revision, usage } =
                        event.kind()
                    {
                        let projected = crate::executor::gremlin::RunUsage::from_tree(
                            read_json(&path, "state.json").as_object().unwrap(),
                        );
                        assert_eq!(*revision, 1);
                        assert_eq!(usage, &projected);
                        assert_eq!(projected.revision, *revision);
                        assert_eq!(projected.cost_usd, Some(0.25));
                        assert_eq!(projected.prompt_tokens, Some(12));
                        break;
                    }
                }
            }
        })
        .await;
        gate.release.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        tokio::join!(run(&stage, &mut gremlin), observe)
    })
    .await
    .expect("parallel command cost observation stalled");
    result.unwrap();
    assert_projection(
        &path,
        24,
        &[
            ("a", format!("{id}.group.1.a")),
            ("b", format!("{id}.group.1.b")),
        ],
    );
    assert_eq!(read_json(&path, "state.json")["total_cost_usd"], 0.75);
}

#[tokio::test]
async fn parent_journal_write_failure_is_returned_before_done_marker() {
    let gate = Gate::default();
    let join_dir = tempfile::tempdir().unwrap();
    let join_marker = join_dir.path().join("joined");
    let child = agent(
        "a",
        Native {
            before: Some(gate.clone()),
            ..native(10)
        },
        false,
    );
    let stage = ParallelBuilder::new("group")
        .stage(child)
        .join(vec![format!("touch '{}'", join_marker.display())])
        .build()
        .unwrap();
    let (_sandbox, mut gremlin, stage) = fixture(stage).await;
    gremlin.ensure_accounting().unwrap();
    let path = gremlin.state.state_dir();
    let sabotage = async {
        gate.reached.notified().await;
        // Only the parent's WAL is unwritable; the child can still persist normally.
        let journal = path.join("log");
        match std::fs::remove_file(&journal) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("failed to remove parent WAL before sabotage: {error}"),
        }
        std::fs::create_dir(&journal).unwrap();
        gate.release.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        tokio::join!(run(&stage, &mut gremlin), sabotage)
    })
    .await
    .expect("parallel accounting sabotage gate stalled");
    assert!(
        result.is_err(),
        "parent persistence failure must not become success"
    );
    assert!(
        !join_marker.exists(),
        "join must not run after accounting failure"
    );
    let scope = stage_key(&gremlin.loop_iter, "group");
    assert!(
        !gremlin.state.is_registered(&done_uri(&scope, "a")).await,
        "accounting must fail before marking the child merged"
    );
    let state: Value = read_json(&path, "state.json");
    assert_ne!(
        state["token_usage"]["prompt_tokens"], 10,
        "legacy folding must not hide a failed journal write"
    );
}
