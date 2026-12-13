use super::*;
use crate::builders::agent::AgentBuilder;
use crate::builders::composite::SequenceBuilder;
use crate::clients::agent::agent_loop::{loop_opts, run_agent_loop, test_ctx};
use crate::clients::agent::scripted::{done, Scripted, Step};
use crate::clients::backend::Backend;
use crate::clients::client::install_test_backend;
use crate::clients::protocol::{CompletedRun, UsageStats};
use crate::clients::InteractiveSession;
use crate::events::Recv;
use crate::executor::gremlin::list_runs;
use crate::executor::test_harness::GremlinBuilder;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[test]
fn failed_stage_aggregate_discards_usage_and_cost() {
    for (usage, cost) in [UsageStats::default(), command_usage(3, 17)]
        .into_iter()
        .flat_map(|usage| {
            [
                None,
                Some(0.0),
                Some(0.5),
                Some(-0.5),
                Some(f64::NAN),
                Some(f64::INFINITY),
                Some(f64::NEG_INFINITY),
            ]
            .into_iter()
            .map(move |cost| (usage.clone(), cost))
        })
    {
        let aggregate = crate::events::ModelCallUsage::stage_aggregate(
            "stage", "cmd", "model", "agent", false, &usage, cost,
        )
        .unwrap();
        assert_eq!(aggregate.request_id, "stage:aggregate");
        assert_eq!(aggregate.request_kind, "stage_aggregate");
        assert_eq!(aggregate.provider, "cmd");
        assert_eq!(aggregate.model, "model");
        assert_eq!(aggregate.agent_id, "agent");
        assert!(!aggregate.completed);
        assert!(!aggregate.reported);
        assert_eq!(aggregate.cost_usd, None);
        assert_eq!(aggregate.raw, Value::Null);
        assert_eq!(
            serde_json::to_value(&aggregate.usage).unwrap(),
            serde_json::json!({"turns": 0})
        );
    }
}

#[test]
fn stage_aggregate_sanitizes_cost_without_inventing_tokens() {
    let usage: UsageStats = serde_json::from_value(serde_json::json!({"turns": 0})).unwrap();
    for cost in [
        None,
        Some(-0.5),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
    ] {
        assert!(crate::events::ModelCallUsage::stage_aggregate(
            "stage", "cmd", "model", "agent", true, &usage, cost,
        )
        .is_none());
        let with_tokens = command_usage(1, 1);
        let aggregate = crate::events::ModelCallUsage::stage_aggregate(
            "stage",
            "cmd",
            "model",
            "agent",
            true,
            &with_tokens,
            cost,
        )
        .unwrap();
        assert_eq!(aggregate.cost_usd, None);
        assert!(aggregate.reported);
    }
    for cost in [0.0, 0.5] {
        let aggregate = crate::events::ModelCallUsage::stage_aggregate(
            "stage",
            "cmd",
            "model",
            "agent",
            true,
            &usage,
            Some(cost),
        )
        .unwrap();
        assert_eq!(aggregate.cost_usd, Some(cost));
        assert!(!aggregate.reported);
        assert_eq!(
            serde_json::to_value(&aggregate.usage).unwrap(),
            serde_json::json!({"turns": 0})
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn real_command_stream_json_cost_only_and_plain_text_without_usage() {
    use crate::clients::backends::cmd::CmdBackend;
    use crate::executor::accounting_test_support::{records, usage_rows};
    use crate::executor::state::{FileSystemStateStore, StateStore};

    for stream_json in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("agent.sh");
        let output = if stream_json {
            r#"{"type":"result","subtype":"success","result":"finished","total_cost_usd":0.5}"#
        } else {
            "finished"
        };
        std::fs::write(&script, format!("printf '%s\\n' '{output}'\n")).unwrap();
        let command = format!(
            "sh -c 'sh \"$0\"' '{}' {}",
            script.display(),
            if stream_json {
                "--output-format stream-json"
            } else {
                ""
            },
        );
        let spec = format!("cmd/real-cost-{stream_json}");
        install_test_backend(
            &ModelURI::parse(&spec).unwrap().to_string(),
            Arc::new(CmdBackend::new(&command).unwrap()),
        );
        let (_sandbox, mut gremlin) = GremlinBuilder::new([accounting_pipeline("A", &spec)])
            .model(&spec)
            .build();
        assert_eq!(gremlin.run(None).await.unwrap(), 0);
        let path = gremlin.state.state_dir();
        let journal = records(&path);
        if stream_json {
            assert_eq!(journal.len(), 1);
            let usage = &journal[0].usage;
            assert_eq!(usage.cost_usd, Some(0.5));
            assert!(!usage.reported);
            assert!(usage.completed);
            assert_eq!(
                serde_json::to_value(&usage.usage).unwrap(),
                serde_json::json!({"turns": 0})
            );
            assert_eq!(usage_rows(&path).len(), 1);
        } else {
            assert!(journal.is_empty());
            assert!(!path.join("token_usage.jsonl").exists());
        }
        let rows = std::fs::read(path.join("token_usage.jsonl")).ok();
        drop(gremlin);
        let reopened = FileSystemStateStore::from_path(path.clone());
        for _ in 0..2 {
            reopened.recover_native_accounting().unwrap();
            assert_eq!(std::fs::read(path.join("token_usage.jsonl")).ok(), rows);
            assert_eq!(records(&path).len(), journal.len());
            let state = crate::executor::accounting_test_support::read_json(&path, "state.json");
            if stream_json {
                assert_eq!(state["total_cost_usd"], 0.5);
            } else {
                assert!(state.get("total_cost_usd").is_none());
            }
        }
    }
}

static COMMAND_FLUSH_HOOKS: std::sync::LazyLock<Mutex<HashMap<String, Arc<Notify>>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

struct CommandFlushHook(String);

impl CommandFlushHook {
    fn register(run_id: &str, release: Arc<Notify>) -> Self {
        assert!(COMMAND_FLUSH_HOOKS
            .lock()
            .unwrap()
            .insert(run_id.to_owned(), release)
            .is_none());
        Self(run_id.to_owned())
    }
}

impl Drop for CommandFlushHook {
    fn drop(&mut self) {
        COMMAND_FLUSH_HOOKS.lock().unwrap().remove(&self.0);
    }
}

pub(super) async fn wait_before_command_flush(run_id: &str) {
    let release = COMMAND_FLUSH_HOOKS.lock().unwrap().get(run_id).cloned();
    if let Some(release) = release {
        release.notified().await;
    }
}

/// Native requests stay open until replay; commands use the post-publication hook.
struct ReplayBackend {
    command: bool,
    finish: Arc<Notify>,
}

#[async_trait::async_trait]
impl Backend for ReplayBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let result = if self.command {
            let usage = command_usage(120, 1);
            Ok(serde_json::from_value(serde_json::json!({
                "exit_code": 0,
                "text_result": "finished",
                "token_usage": usage,
                "cost_usd": 0.5
            }))
            .unwrap())
        } else {
            let prompt = params.prompt.clone();
            let mut ctx = test_ctx(params.cwd.clone());
            ctx.params = params;
            run_agent_loop(
                Scripted::steps([vec![Step::Events(done(120))]]).erase(self.model()),
                &prompt,
                ctx,
                crate::clients::CancelToken::new(),
                loop_opts(None),
                interactive,
            )
            .await
        };
        if !self.command {
            self.finish.notified().await;
        }
        result
    }

    fn model(&self) -> &str {
        "pipeline-replay"
    }

    fn name(&self) -> &'static str {
        if self.command {
            "cmd"
        } else {
            "native"
        }
    }
}

struct PipelineBackend {
    scripted: Scripted,
    committed: Arc<Notify>,
    finish: Arc<Notify>,
}

#[async_trait::async_trait]
impl Backend for PipelineBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        let prompt = params.prompt.clone();
        let mut ctx = test_ctx(params.cwd.clone());
        ctx.params = params;
        let result = run_agent_loop(
            self.scripted.clone().erase("pipeline-accounting"),
            &prompt,
            ctx,
            crate::clients::CancelToken::new(),
            loop_opts(None),
            interactive,
        )
        .await;
        // Usage commits on stream drop; hold B after that, before backend return.
        if self.scripted.requests().len() == 2 {
            self.committed.notify_one();
            self.finish.notified().await;
        }
        result
    }

    fn model(&self) -> &str {
        "pipeline-accounting"
    }
}

async fn replay_stage_event(command: bool, conflict: bool) {
    use crate::executor::accounting_test_support::{read_json, records, usage_rows};

    let spec = format!(
        "{}/pipeline-replay-{conflict}",
        if command { "cmd" } else { "anthropic" }
    );
    let finish = Arc::new(Notify::new());
    install_test_backend(
        &ModelURI::parse(&spec).unwrap().to_string(),
        Arc::new(ReplayBackend {
            command,
            finish: finish.clone(),
        }),
    );
    let (_sandbox, mut gremlin) = GremlinBuilder::new([accounting_pipeline("A", &spec)])
        .model(&spec)
        .build();
    let path = gremlin.state.state_dir();
    let id = gremlin.id.to_string();
    let (_interactive, writer, log_subscription) =
        crate::executor::supervisor::lifecycle::setup_gremlin_channels(&mut gremlin);
    let _flush_hook = command.then(|| CommandFlushHook::register(&id, finish.clone()));
    let (_guard, mut events) = crate::events::subscribe_run(&id);
    let observe = async {
        let original = loop {
            let Recv::Event(event) = events.recv().await else {
                panic!("subscription lost")
            };
            if matches!(
                event.kind(),
                EventKind::ModelCallUsage { .. } | EventKind::ReportedAggregate { .. }
            ) {
                break event;
            }
        };
        loop {
            let Recv::Event(event) = events.recv().await else {
                panic!("subscription lost")
            };
            if matches!(event.kind(), EventKind::UsageCommitted { .. }) {
                break;
            }
        }
        let before = read_json(&path, "state.json")["token_usage"].clone();
        assert_eq!(before["prompt_tokens"], 120);
        assert_eq!(records(&path).len(), 1);
        let state = read_json(&path, "state.json");
        let status = crate::executor::gremlin::GremlinStatus::from_tree(
            &id,
            state.as_object().unwrap(),
            path.clone(),
        );
        assert_eq!(status.usage.cost_usd, command.then_some(0.5));
        let rows = std::fs::read(path.join("token_usage.jsonl")).unwrap();
        let mut replay = original.kind().clone();
        if conflict {
            match &mut replay {
                EventKind::ModelCallUsage { usage } | EventKind::ReportedAggregate { usage } => {
                    if command {
                        usage.cost_usd = Some(0.7);
                    } else {
                        usage.usage.prompt_tokens = Some(999);
                    }
                }
                _ => unreachable!(),
            }
        }
        crate::events::emit_corr_event(original.corr_id(), replay);
        finish.notify_one();
        (before, rows, original.corr_id().clone())
    };
    let (result, (before, rows, original_corr)) =
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            tokio::join!(gremlin.run(None), observe)
        })
        .await
        .expect("replay pipeline stalled");
    drop(log_subscription);
    writer.close().await;
    let stage_run_id = original_corr.stage_run_id().unwrap().to_owned();
    if conflict {
        let error = result.unwrap_err();
        assert!(
            matches!(&error, crate::executor::RunError::StageFailed { stage, .. } if stage == "A"),
            "{error:?}"
        );
        let error = error.to_string();
        assert!(error.contains("conflicting duplicate"), "{error}");
    } else {
        assert_eq!(result.unwrap(), 0);
    }
    let journal = records(&path);
    assert_eq!(journal.len(), 1, "writer must not append replayed usage");
    assert_eq!(
        journal[0].corr_id, original_corr,
        "retain the full usage identity"
    );
    let log = std::fs::read_to_string(path.join("log")).unwrap();
    assert!(log.lines().any(|line| matches!(
        crate::log_record::LogRecord::decode(line).unwrap().event,
        EventKind::UsageCommitted { .. }
    )));
    assert_eq!(
        journal[0].corr_id.stage_run_id(),
        Some(stage_run_id.as_str())
    );
    if command {
        assert_eq!(
            journal[0].usage.request_id,
            format!("{stage_run_id}:aggregate")
        );
        assert_eq!(journal[0].usage.cost_usd, Some(0.5));
    }
    let state = read_json(&path, "state.json");
    assert_eq!(state["token_usage"], before);
    if command {
        assert_eq!(state["total_cost_usd"], 0.5);
    } else {
        assert!(state.get("total_cost_usd").is_none());
    }
    assert_eq!(std::fs::read(path.join("token_usage.jsonl")).unwrap(), rows);
    let rows = usage_rows(&path);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["stage_run_id"], stage_run_id);
    assert_eq!(rows[0]["prompt_tokens"], 120);
    assert_totals(&path, &id, 120);
}

#[tokio::test]
async fn native_stage_duplicate_delivery_is_charged_once() {
    replay_stage_event(false, false).await;
}

#[tokio::test]
async fn native_stage_conflicting_duplicate_fails_without_extra_charge() {
    replay_stage_event(false, true).await;
}

#[tokio::test]
async fn command_stage_duplicate_aggregate_is_charged_once() {
    replay_stage_event(true, false).await;
}

#[tokio::test]
async fn command_stage_conflicting_aggregate_fails_without_extra_charge() {
    replay_stage_event(true, true).await;
}

struct RetryBackend;

#[async_trait::async_trait]
impl Backend for RetryBackend {
    async fn run(
        &self,
        params: RunParams,
        interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        use crate::clients::agent::scripted::{named_mock, usage, ReportedFailureWire};
        let mock = named_mock("pipeline-retry", [vec![usage(10)], done(20)]);
        let model = rig_core::driver::Model::new(
            ReportedFailureWire::new("pipeline-retry", 10),
            mock.transport,
        )
        .erase();
        let prompt = params.prompt.clone();
        let mut ctx = test_ctx(params.cwd.clone());
        ctx.params = params;
        run_agent_loop(
            model,
            &prompt,
            ctx,
            crate::clients::CancelToken::new(),
            loop_opts(None),
            interactive,
        )
        .await
    }

    fn model(&self) -> &str {
        "pipeline-retry"
    }
}

#[tokio::test]
async fn native_stage_retry_persists_two_requests_and_reopen_replay_is_unchanged() {
    use crate::executor::accounting::UsageRecordKind;
    use crate::executor::accounting_test_support::{read_json, records, usage_rows};
    use crate::executor::state::{FileSystemStateStore, StateStore};

    let spec = "anthropic/pipeline-retry";
    install_test_backend(
        &ModelURI::parse(spec).unwrap().to_string(),
        Arc::new(RetryBackend),
    );
    let (_sandbox, mut gremlin) = GremlinBuilder::new([accounting_pipeline("A", spec)])
        .model(spec)
        .build();
    let exit_code = tokio::time::timeout(std::time::Duration::from_secs(15), gremlin.run(None))
        .await
        .expect("retry pipeline stalled")
        .unwrap();
    assert_eq!(exit_code, 0);
    let path = gremlin.state.state_dir();
    let journal = records(&path);
    assert_eq!(journal.len(), 2);
    assert_ne!(journal[0].usage.request_id, journal[1].usage.request_id);
    assert_eq!(journal[0].corr_id, journal[1].corr_id);
    let stage_run_id = journal[0].corr_id.stage_run_id().unwrap();
    for record in &journal {
        assert_eq!(record.kind, UsageRecordKind::Request);
        assert_eq!(record.corr_id.stage_run_id(), Some(stage_run_id));
        assert_eq!(record.stage_path, "pipeline/A");
    }
    assert_eq!(journal[0].usage.usage.prompt_tokens, Some(10));
    assert!(!journal[0].usage.completed);
    assert_eq!(journal[0].usage.usage.turns, 0);
    assert_eq!(journal[1].usage.usage.prompt_tokens, Some(20));
    assert!(journal[1].usage.completed);
    assert_totals(&path, gremlin.id.as_str(), 30);
    assert_eq!(read_json(&path, "state.json")["token_usage"]["turns"], 1);
    let rows = usage_rows(&path);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["stage_run_id"], stage_run_id);
    assert_eq!(rows[0]["prompt_tokens"], 30);
    assert_eq!(rows[0]["turns"], 1);
    let state_bytes = std::fs::read(path.join("state.json")).unwrap();
    let row_bytes = std::fs::read(path.join("token_usage.jsonl")).unwrap();
    drop(gremlin);
    let reopened = FileSystemStateStore::from_path(path.clone());
    reopened.recover_native_accounting().unwrap();
    assert_eq!(std::fs::read(path.join("state.json")).unwrap(), state_bytes);
    assert_eq!(
        std::fs::read(path.join("token_usage.jsonl")).unwrap(),
        row_bytes
    );
    let log = std::fs::read_to_string(path.join("log")).unwrap();
    let line = log
        .split_inclusive('\n')
        .find(|line| {
            let dispatch = crate::log_record::LogRecord::decode(line).unwrap();
            dispatch.corr_id == journal[0].corr_id
                && matches!(dispatch.event, crate::events::EventKind::ModelCallUsage { usage }
                    if usage.request_id == journal[0].usage.request_id)
        })
        .expect("original usage dispatch");
    reopened
        .native_accounting_event(&journal[0], line.as_bytes())
        .unwrap();
    assert_eq!(records(&path).len(), 2);
    assert_eq!(std::fs::read(path.join("state.json")).unwrap(), state_bytes);
    assert_eq!(
        std::fs::read(path.join("token_usage.jsonl")).unwrap(),
        row_bytes
    );
}

fn assert_totals(path: &std::path::Path, id: &str, tokens: u64) {
    let state: Value =
        serde_json::from_slice(&std::fs::read(path.join("state.json")).unwrap()).unwrap();
    assert_eq!(state["token_usage"]["prompt_tokens"], tokens);
    let listing = list_runs()
        .into_iter()
        .find(|run| run.view.id == id)
        .unwrap();
    assert_eq!(listing.view.usage.prompt_tokens, Some(tokens));
}

fn assert_count_free_failure_totals(path: &std::path::Path, id: &str) {
    let state = crate::executor::accounting_test_support::read_json(path, "state.json");
    assert_eq!(state["token_usage"], serde_json::json!({"turns": 0}));
    assert_eq!(state["usage_revision"], 1);
    assert!(state.get("total_cost_usd").is_none());
    let listing = list_runs()
        .into_iter()
        .find(|run| run.view.id == id)
        .unwrap();
    assert_eq!(
        listing.view.usage,
        crate::usage::RunUsage {
            revision: Some(1),
            turns: Some(0),
            ..Default::default()
        }
    );
}

struct CommandBackend {
    fail: bool,
    invocation: Mutex<Option<crate::events::CorrId>>,
}

fn command_usage(tokens: u64, turns: usize) -> UsageStats {
    serde_json::from_value(serde_json::json!({
        "prompt_tokens": tokens,
        "completion_tokens": tokens / 10,
        "cached_input_tokens": 3,
        "cache_creation_input_tokens": 2,
        "reasoning_tokens": 1,
        "turns": turns
    }))
    .unwrap()
}

#[async_trait::async_trait]
impl Backend for CommandBackend {
    async fn run(
        &self,
        params: RunParams,
        _interactive: InteractiveSession,
    ) -> Result<CompletedRun, ClientError> {
        *self.invocation.lock().unwrap() = Some(params.output_corr_id.clone());
        // Cumulative snapshots must not become separate durable requests.
        for usage in [command_usage(40, 1), command_usage(100, 3)] {
            crate::events::emit_corr_event(
                &params.output_corr_id,
                EventKind::TokenUsage {
                    last_prompt_tokens: usage.prompt_tokens,
                    last_cached_input_tokens: usage.cached_input_tokens,
                },
            );
        }
        if self.fail {
            return Err(ClientError::Runtime {
                message: "command failed after reporting usage".into(),
            });
        }
        // Success uses the returned aggregate, not the last live snapshot.
        Ok(serde_json::from_value(serde_json::json!({
            "exit_code": 0,
            "text_result": "finished",
            "token_usage": command_usage(120, 4),
            "cost_usd": 0.5
        }))
        .unwrap())
    }

    fn model(&self) -> &str {
        "pipeline-command-accounting"
    }

    fn name(&self) -> &'static str {
        "cmd"
    }
}

fn accounting_pipeline(name: &str, spec: &str) -> crate::definition::StageSpec {
    SequenceBuilder::new("pipeline")
        .stage(
            AgentBuilder::new(name)
                .prompt("finish")
                .model(ModelURI::parse(spec).unwrap())
                .build()
                .unwrap(),
        )
        .build()
        .unwrap()
}

fn assert_command_journal(
    path: &std::path::Path,
    backend: &CommandBackend,
    tokens: u64,
    turns: usize,
) {
    use crate::executor::accounting::UsageRecordKind;
    use crate::executor::accounting_test_support::{records, usage_rows};

    let records = records(path);
    assert_eq!(records.len(), 1, "one aggregate per command invocation");
    let record = &records[0];
    assert_eq!(record.kind, UsageRecordKind::ReportedAggregate);
    assert_eq!(
        &record.corr_id,
        backend.invocation.lock().unwrap().as_ref().unwrap()
    );
    assert_eq!(record.corr_id.stage(), Some("pipeline.A"));
    assert!(record.corr_id.stage_run_id().is_some());
    assert_eq!(record.stage_path, "pipeline/A");
    assert_eq!(record.usage.reported, !backend.fail);
    assert_eq!(record.usage.provider, "cmd");
    assert!(!record.usage.model.is_empty());
    assert_eq!(
        record.usage.request_id,
        format!("{}:aggregate", record.corr_id.stage_run_id().unwrap())
    );
    assert_eq!(record.usage.request_kind, "stage_aggregate");
    assert_eq!(record.usage.agent_id, "A");
    assert_eq!(record.usage.completed, !backend.fail);
    assert_eq!(
        record.usage.cost_usd,
        if backend.fail { None } else { Some(0.5) }
    );
    assert!(record.usage.raw.is_null());
    if backend.fail {
        assert_eq!(
            serde_json::to_value(&record.usage.usage).unwrap(),
            serde_json::json!({"turns": 0})
        );
    } else {
        assert_eq!(record.usage.usage.prompt_tokens, Some(tokens));
    }
    assert_eq!(record.usage.usage.turns, turns);
    let rows = usage_rows(path);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["stage"], "pipeline.A");
    assert_eq!(rows[0]["run_id"], record.corr_id.run().unwrap());
    assert_eq!(
        rows[0]["stage_run_id"],
        record.corr_id.stage_run_id().unwrap()
    );
    if backend.fail {
        for field in [
            "prompt_tokens",
            "completion_tokens",
            "cached_input_tokens",
            "cache_creation_input_tokens",
            "reasoning_tokens",
        ] {
            assert!(rows[0].get(field).is_none(), "{field} must remain absent");
        }
        assert!(rows[0].get("cost_usd").is_none());
    } else {
        assert_eq!(rows[0]["prompt_tokens"], tokens);
        assert_eq!(rows[0]["completion_tokens"], tokens / 10);
        assert_eq!(rows[0]["cached_input_tokens"], 3);
        assert_eq!(rows[0]["cache_creation_input_tokens"], 2);
        assert_eq!(rows[0]["reasoning_tokens"], 1);
    }
    assert_eq!(rows[0]["turns"], turns);
    let totals = crate::executor::accounting_test_support::read_json(path, "state.json");
    for field in [
        "prompt_tokens",
        "completion_tokens",
        "cached_input_tokens",
        "cache_creation_input_tokens",
        "reasoning_tokens",
        "turns",
    ] {
        if backend.fail {
            if field == "turns" {
                assert_eq!(totals["token_usage"][field], 0);
            } else {
                assert!(
                    totals["token_usage"].get(field).is_none(),
                    "{field} must remain absent"
                );
            }
        } else {
            assert_eq!(totals["token_usage"][field], rows[0][field], "{field}");
        }
    }
    if backend.fail {
        assert!(totals.get("total_cost_usd").is_none());
    }
}

#[tokio::test]
async fn command_pipeline_persists_invocation_aggregate_on_success_and_failure() {
    for fail in [false, true] {
        let spec = if fail {
            "cmd/pipeline-accounting-failure"
        } else {
            "cmd/pipeline-accounting-success"
        };
        let backend = Arc::new(CommandBackend {
            fail,
            invocation: Mutex::new(None),
        });
        install_test_backend(&ModelURI::parse(spec).unwrap().to_string(), backend.clone());
        let (_sandbox, mut gremlin) = GremlinBuilder::new([accounting_pipeline("A", spec)])
            .model(spec)
            .build();
        let path = gremlin.state.state_dir();
        let (subscription, mut events) = crate::events::subscribe_run(gremlin.id.as_str());
        let result = gremlin.run(None).await;
        assert_eq!(result.is_err(), fail);
        drop(subscription);
        let mut commits = 0;
        let mut aggregates = 0;
        let mut closed = false;
        while let Recv::Event(event) = events.recv().await {
            match event.kind() {
                EventKind::ReportedAggregate { .. } => {
                    assert!(!closed);
                    aggregates += 1;
                    assert_eq!(
                        event.corr_id(),
                        backend.invocation.lock().unwrap().as_ref().unwrap()
                    );
                }
                EventKind::UsageCommitted { revision, usage } if !closed => {
                    assert_eq!(aggregates, 1);
                    assert_eq!(*revision, Some(1));
                    if fail {
                        assert_eq!(
                            *usage,
                            Some(crate::usage::RunUsage {
                                revision: Some(1),
                                turns: Some(0),
                                ..Default::default()
                            })
                        );
                    }
                    commits += 1;
                }
                EventKind::StageBoundary {
                    active: false,
                    stage,
                    ..
                } if stage == "pipeline.A" => {
                    assert_eq!(commits, 1);
                    closed = true;
                }
                _ => {}
            }
        }
        assert!(closed);
        assert_eq!(aggregates, 1);
        assert_eq!(commits, 1);
        let (tokens, turns) = if fail { (0, 0) } else { (120, 4) };
        assert_command_journal(&path, &backend, tokens, turns);
        if fail {
            assert_count_free_failure_totals(&path, gremlin.id.as_str());
        } else {
            assert_totals(&path, gremlin.id.as_str(), tokens);
        }
    }
}

#[tokio::test]
async fn command_aggregate_survives_recovery_reopen_and_subsequent_native_stage() {
    use crate::executor::accounting::UsageRecordKind;
    use crate::executor::accounting_test_support::{read_json, records, usage_rows};
    use crate::executor::state::{FileSystemStateStore, StateStore};

    let cmd_spec = "cmd/pipeline-accounting-recovery";
    let backend = Arc::new(CommandBackend {
        fail: false,
        invocation: Mutex::new(None),
    });
    install_test_backend(
        &ModelURI::parse(cmd_spec).unwrap().to_string(),
        backend.clone(),
    );
    let (sandbox, mut gremlin) = GremlinBuilder::new([accounting_pipeline("A", cmd_spec)])
        .model(cmd_spec)
        .build();
    let path = gremlin.state.state_dir();
    let id = gremlin.id.to_string();
    gremlin.run(None).await.unwrap();
    assert_command_journal(&path, &backend, 120, 4);
    let original_rows = usage_rows(&path);
    let original_totals = read_json(&path, "state.json")["token_usage"].clone();
    drop(gremlin);

    let reopened = FileSystemStateStore::from_path(path.clone());
    for _ in 0..2 {
        reopened.recover_native_accounting().unwrap();
        assert_eq!(usage_rows(&path), original_rows);
        assert_eq!(
            read_json(&path, "state.json")["token_usage"],
            original_totals
        );
    }
    drop(reopened);

    let native_spec = "anthropic/pipeline-accounting-after-command";
    install_test_backend(
        &ModelURI::parse(native_spec).unwrap().to_string(),
        Arc::new(PipelineBackend {
            scripted: Scripted::steps([vec![Step::Events(done(80))]]),
            committed: Arc::new(Notify::new()),
            finish: Arc::new(Notify::new()),
        }),
    );
    let mut resumed = GremlinBuilder::new([accounting_pipeline("B", native_spec)])
        .id(&id)
        .model(native_spec)
        .at(path.clone(), None, sandbox.path().to_path_buf());
    resumed.run(None).await.unwrap();
    assert_totals(&path, &id, 200);
    let rows = usage_rows(&path);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows.iter().find(|row| row["stage"] == "pipeline.A"),
        original_rows.first()
    );
    let native = rows
        .iter()
        .find(|row| row["stage"] == "pipeline.B")
        .unwrap();
    assert_eq!(native["prompt_tokens"], 80);
    assert_eq!(native["turns"], 1);
    let totals = read_json(&path, "state.json")["token_usage"].clone();
    for field in [
        "prompt_tokens",
        "completion_tokens",
        "cached_input_tokens",
        "turns",
    ] {
        assert_eq!(
            totals[field].as_u64().unwrap(),
            original_totals[field].as_u64().unwrap() + native[field].as_u64().unwrap_or(0),
            "{field} remains additive after reopening"
        );
    }
    let journal = records(&path);
    assert_eq!(journal.len(), 2);
    assert_eq!(journal[0].kind, UsageRecordKind::ReportedAggregate);
    assert_eq!(journal[1].kind, UsageRecordKind::Request);
    drop(resumed);
    let mut state = read_json(&path, "state.json");
    state.as_object_mut().unwrap().remove("token_usage");
    std::fs::write(path.join("state.json"), serde_json::to_vec(&state).unwrap()).unwrap();
    std::fs::remove_file(path.join("token_usage.jsonl")).unwrap();
    FileSystemStateStore::from_path(path.clone())
        .recover_native_accounting()
        .unwrap();
    assert_eq!(usage_rows(&path), rows);
    assert_eq!(read_json(&path, "state.json")["token_usage"], totals);
    assert_totals(&path, &id, 200);
}

#[tokio::test]
async fn command_then_native_pipeline_recovers_sum_without_double_counting() {
    use crate::executor::accounting_test_support::{read_json, records, usage_rows};
    use crate::executor::state::{FileSystemStateStore, StateStore};

    let cmd_spec = "cmd/pipeline-accounting-mixed-command";
    let native_spec = "anthropic/pipeline-accounting-mixed-native";
    install_test_backend(
        &ModelURI::parse(cmd_spec).unwrap().to_string(),
        Arc::new(CommandBackend {
            fail: false,
            invocation: Mutex::new(None),
        }),
    );
    install_test_backend(
        &ModelURI::parse(native_spec).unwrap().to_string(),
        Arc::new(PipelineBackend {
            scripted: Scripted::steps([vec![Step::Events(done(80))]]),
            committed: Arc::new(Notify::new()),
            finish: Arc::new(Notify::new()),
        }),
    );
    let pipeline = [("command", cmd_spec), ("native", native_spec)]
        .into_iter()
        .fold(SequenceBuilder::new("pipeline"), |builder, (name, spec)| {
            builder.stage(
                AgentBuilder::new(name)
                    .prompt("finish")
                    .model(ModelURI::parse(spec).unwrap())
                    .build()
                    .unwrap(),
            )
        })
        .build()
        .unwrap();
    let (_sandbox, mut gremlin) = GremlinBuilder::new([pipeline]).model(native_spec).build();
    gremlin.run(None).await.unwrap();
    let path = gremlin.state.state_dir();
    assert_totals(&path, gremlin.id.as_str(), 200);
    assert_eq!(records(&path).len(), 2);
    let rows = usage_rows(&path);
    let mut state = read_json(&path, "state.json");
    let totals = state
        .as_object_mut()
        .unwrap()
        .remove("token_usage")
        .unwrap();
    assert_eq!(totals["turns"], 5);
    std::fs::write(path.join("state.json"), serde_json::to_vec(&state).unwrap()).unwrap();
    std::fs::remove_file(path.join("token_usage.jsonl")).unwrap();
    FileSystemStateStore::from_path(path.clone())
        .recover_native_accounting()
        .unwrap();
    assert_eq!(read_json(&path, "state.json")["token_usage"], totals);
    assert_eq!(usage_rows(&path), rows);
}

#[tokio::test]
async fn two_native_stages_persist_additive_totals_while_second_is_running() {
    let spec = "anthropic/two-native-stage-accounting";
    let stages = ["A", "B"].map(|name| {
        AgentBuilder::new(name)
            .prompt("finish")
            .model(ModelURI::parse(spec).unwrap())
            .build()
            .unwrap()
    });
    let sequence = stages
        .into_iter()
        .fold(SequenceBuilder::new("pipeline"), |builder, stage| {
            builder.stage(stage)
        })
        .build()
        .unwrap();
    let (_sandbox, mut gremlin) = GremlinBuilder::new([sequence]).model(spec).build();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let committed = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let run_finished = std::cell::Cell::new(false);
    let backend = Arc::new(PipelineBackend {
        scripted: Scripted::steps([
            vec![Step::Events(done(12000))],
            vec![
                Step::Wait {
                    started: started.clone(),
                    release: release.clone(),
                },
                Step::Events(done(800)),
            ],
        ]),
        committed: committed.clone(),
        finish: finish.clone(),
    });
    install_test_backend(&ModelURI::parse(spec).unwrap().to_string(), backend.clone());
    let path = gremlin.state.state_dir();
    let id = gremlin.id.to_string();
    let (_guard, mut rx) = crate::events::subscribe_run(&id);
    let observe = async {
        started.notified().await;
        assert_eq!(
            backend.scripted.requests().len(),
            2,
            "B has started its real native request"
        );
        assert_totals(&path, &id, 12000);
        release.notify_one();
        loop {
            let Recv::Event(event) = rx.recv().await else {
                panic!("subscription lost");
            };
            if matches!(event.kind(), EventKind::UsageCommitted { .. }) {
                let state: Value =
                    serde_json::from_slice(&std::fs::read(path.join("state.json")).unwrap())
                        .unwrap();
                if state["token_usage"]["prompt_tokens"] == 12800 {
                    committed.notified().await;
                    assert!(
                        !run_finished.get(),
                        "B must still be running after usage commits"
                    );
                    assert_totals(&path, &id, 12800);
                    finish.notify_one();
                    break;
                }
            }
        }
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let run = async {
            let result = gremlin.run(None).await;
            run_finished.set(true);
            result
        };
        tokio::join!(run, observe)
    })
    .await
    .expect("native pipeline stalled");
    result.unwrap();
    assert_totals(&path, &id, 12800);
    let rows = crate::executor::accounting_test_support::usage_rows(&path);
    assert_eq!(rows.len(), 2);
    for (stage, tokens) in [("pipeline.A", 12000), ("pipeline.B", 800)] {
        let row = rows.iter().find(|row| row["stage"] == stage).unwrap();
        assert_eq!(row["prompt_tokens"], tokens);
    }
}
