use super::event_fixture::{log_line, AccountingEventFixture};
use super::*;
use crate::events::emit_corr_event;
use crate::executor::accounting::journal::NativeJournal;
use crate::executor::accounting_test_support::{
    read_summary, seeded_ledger as seed, with_ledger_seed, SeededLedger,
};
use crate::executor::run_log::RunLog;
use crate::executor::run_log::RUN_LOG;
use serde_json::{json, Value};

async fn totals(dir: &SeededLedger) -> Value {
    read_summary(dir.store()).await["token_usage"].clone()
}

async fn checkpoint_records(dir: &SeededLedger) -> usize {
    serde_json::from_slice::<Value>(&dir.journal().await.unwrap()).unwrap()["records"]
        .as_array()
        .unwrap()
        .len()
}

async fn rows(dir: &SeededLedger) -> Vec<Value> {
    String::from_utf8(dir.rows_bytes().await.unwrap())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn record(run: &str, execution: &str, request: &str, tokens: u64) -> UsageRecord {
    UsageRecord {
        corr_id: CorrId::new()
            .with_run(run)
            .with_stage("pipeline.agent")
            .with_stage_run_id(execution)
            .with_turn(1),
        usage: serde_json::from_value(json!({
            "request_id": request, "provider": "test", "model": "test",
            "agent_id": "agent", "request_kind": "", "reported": true,
            "completed": true, "raw": {},
            "usage": {"prompt_tokens": tokens, "turns": 1}
        }))
        .unwrap(),
    }
}

#[tokio::test]
async fn usage_ledger_reads_checkpoint_and_log_tail_without_writes() {
    with_ledger_seed(
        json!({"token_usage":{"prompt_tokens":9999}}),
        |fixture| async move {
            let view = fixture.view().await;
            let root = view.id().as_str();
            let first = record(root, "one", "first", 7);
            fixture.account_event(&first);
            fixture.recover_usage();
            let second = record(root, "two", "second", 11);
            let skipped = record(root, "pre-offset", "not-in-checkpoint", 1000);
            let mut bytes = log_line(&skipped);
            bytes.extend(log_line(&first));
            bytes.extend(log_line(&second));
            bytes.extend(log_line(&second));
            bytes.extend(b"not json\n{\"event\":{\"type\":\"unrelated\"}}\n");
            let tail = record(root, "three", "tail", 100);
            let tail_line = log_line(&tail);
            bytes.extend(&tail_line[..tail_line.len() - 1]);
            fixture.overwrite_log(&bytes).await;
            // The distinct pre-offset record is absent from the checkpoint: replaying from zero
            // would incorrectly add 1000 tokens, even with request deduplication.
            let mut checkpoint = fixture.journal_checkpoint().await;
            assert_eq!(checkpoint["records"].as_array().unwrap().len(), 1);
            assert_eq!(checkpoint["records"][0]["usage"]["request_id"], "first");
            checkpoint["log_offset"] = json!(log_line(&skipped).len() + log_line(&first).len());
            fixture
                .overwrite_journal_checkpoint(checkpoint.to_string().as_bytes())
                .await;
            fixture.overwrite_rows(b"invalid projection").await;
            fixture.arrange_invalid_usage_summary().await;
            let before = fixture.tree_snapshot().await;
            let ledger = view.usage_ledger().await.unwrap();
            assert_eq!(ledger.revision(), 2);
            let total = ledger.totals(&[CorrId::new().with_run(root)]);
            assert_eq!(total.prompt_tokens, Some(18));
            assert_eq!(total.turns, Some(2));
            assert_eq!(fixture.tree_snapshot().await, before);
            fixture
                .overwrite_log(&[bytes, b"\n".to_vec()].concat())
                .await;
            assert_eq!(view.usage_ledger().await.unwrap().revision(), 3);
            assert_eq!(ledger.revision(), 2, "snapshot is immutable");
        },
    )
    .await;
}

#[tokio::test]
async fn usage_ledger_stage_totals_require_exact_run_or_attached_descendant() {
    with_ledger_seed(json!({"status":"running"}), |fixture| async move {
        let view = fixture.view().await;
        let root = view.id().as_str();
        let sibling_run = format!("{root}.sibling");
        let attached_run = format!("{root}.attached");
        let nested_run = format!("{root}.attached.nested");
        let attached_other_run = format!("{root}.attached-other");
        for (run, stage, tokens) in [
            (root, "inspect", 2),
            (root, "inspect.plan", 3),
            (root, "inspection", 100),
            (sibling_run.as_str(), "inspect", 1000),
            (attached_run.as_str(), "unrelated", 7),
            (nested_run.as_str(), "inspect", 11),
            (attached_other_run.as_str(), "inspect", 10000),
        ] {
            let mut entry = record(run, run, &format!("{run}:{stage}"), tokens);
            entry.corr_id = entry.corr_id.with_stage(stage);
            fixture.account_event(&entry);
        }
        let ledger = view.usage_ledger().await.unwrap();
        let direct = ledger.totals_for_stage(root, "inspect", &[]);
        assert_eq!(direct.revision, 7);
        assert_eq!(direct.prompt_tokens, Some(5));
        assert_eq!(direct.turns, Some(2));
        let attached = CorrId::new().with_run(&attached_run);
        let nested = CorrId::new().with_run(&nested_run);
        let total = ledger.totals_for_stage(root, "inspect", &[attached.clone(), nested, attached]);
        assert_eq!(total.revision, 7);
        assert_eq!(total.prompt_tokens, Some(23));
        assert_eq!(total.turns, Some(4));
        assert_eq!(total.completion_tokens, None);
        // General prefix totals still include descendant runs with the same stage.
        assert_eq!(
            ledger
                .totals(&[CorrId::new().with_run(root).with_stage("inspect")])
                .prompt_tokens,
            Some(11016)
        );
    })
    .await;
}

#[tokio::test]
async fn usage_ledger_real_store_inspect_failures_child_and_torn_tail() {
    with_ledger_seed(json!({"status":"running"}), |fixture| async move {
        let view = fixture.view().await;
        let root = view.id().as_str();
        let child_run = format!("{root}.verify.1.left");
        let mut plan = record(root, "plan", "plan-request", 7);
        plan.corr_id = plan.corr_id.with_stage("inspect.plan");
        plan.usage.usage.completion_tokens = Some(0);
        let mut reported = record(root, "investigate", "reported-failure", 11);
        reported.corr_id = reported.corr_id.with_stage("inspect.investigate");
        reported.usage.completed = false;
        let mut unreported = record(root, "investigate", "unreported-failure", 999);
        unreported.corr_id = unreported.corr_id.with_stage("inspect.investigate");
        unreported.usage.reported = false;
        unreported.usage.completed = false;
        let mut child = record(&child_run, "check", "child-request", 13);
        child.corr_id = child.corr_id.with_stage("check");
        for entry in [&plan, &reported, &unreported, &child] {
            fixture.account_event(entry);
        }

        let before = fixture.tree_snapshot().await;
        let ledger = view.usage_ledger().await.unwrap();
        let revision = fixture.usage_revision().await;
        assert_eq!(revision, 4);
        assert_eq!(ledger.revision(), revision);
        let run = CorrId::new().with_run(root);
        let inspect = run.clone().with_stage("inspect");
        let inspected = ledger.totals(std::slice::from_ref(&inspect));
        assert_eq!(inspected.prompt_tokens, Some(18));
        assert_eq!(inspected.completion_tokens, Some(0));
        assert_eq!(inspected.turns, Some(1));
        assert_eq!(
            ledger.totals(&[plan.corr_id.clone()]).prompt_tokens,
            Some(7)
        );
        let failed = ledger.totals(&[reported.corr_id.clone()]);
        assert_eq!(failed.prompt_tokens, Some(11));
        assert_eq!(failed.turns, Some(0));
        let checked = ledger.totals(&[run.clone().with_stage("check")]);
        assert_eq!(checked.prompt_tokens, Some(13));
        assert_eq!(checked.turns, Some(1));
        let exec = ledger.totals(&[run.clone().with_stage("exec")]);
        assert_eq!(exec.prompt_tokens, None);
        assert_eq!(exec.completion_tokens, None);
        assert_eq!(exec.turns, None);
        let total = ledger.totals(std::slice::from_ref(&run));
        assert_eq!(total.prompt_tokens, Some(31));
        assert_eq!(total.completion_tokens, Some(0));
        assert_eq!(total.turns, Some(2));
        assert_eq!(
            ledger.totals(&[
                run.clone(),
                inspect,
                plan.corr_id.clone(),
                child.corr_id.clone(),
                run.clone(),
            ]),
            total
        );
        assert_eq!(fixture.tree_snapshot().await, before);

        fixture.account_event(&reported);
        let duplicate_revision = fixture.usage_revision().await;
        assert_eq!(duplicate_revision, revision);
        let duplicate = view.usage_ledger().await.unwrap();
        assert_eq!(duplicate.revision(), duplicate_revision);
        assert_eq!(duplicate.totals(std::slice::from_ref(&run)), total);

        let mut bytes = fixture.log_bytes().await;
        let tail = log_line(&record(root, "tail", "torn-request", 100));
        bytes.extend_from_slice(&tail[..tail.len() - 1]);
        fixture.overwrite_log(&bytes).await;
        let before_tail_read = fixture.tree_snapshot().await;
        let torn = view.usage_ledger().await.unwrap();
        assert_eq!(torn.revision(), duplicate_revision);
        assert_eq!(torn.totals(std::slice::from_ref(&run)), total);
        assert_eq!(fixture.tree_snapshot().await, before_tail_read);
        assert_eq!(fixture.log_bytes().await, bytes);

        // A separate writer commits after this view was opened. The same view must
        // read the new journal revision and totals, without mutating old snapshots.
        let next = record(root, "next", "next-request", 17);
        let committed = fixture.account_event(&next);
        let before_live_read = fixture.tree_snapshot().await;
        let live = view.usage_ledger().await.unwrap();
        assert_eq!(committed.revision, revision + 1);
        assert_eq!(live.revision(), committed.revision);
        assert_eq!(live.totals(std::slice::from_ref(&run)), committed);
        assert_eq!(committed.prompt_tokens, Some(48));
        assert_eq!(committed.turns, Some(3));
        assert_eq!(ledger.revision(), revision);
        assert_eq!(ledger.totals(&[run]), total);
        assert_eq!(fixture.tree_snapshot().await, before_live_read);
    })
    .await;
}

#[tokio::test]
async fn usage_ledger_checkpoint_only_and_log_only_agree() {
    with_ledger_seed(json!({"status":"running"}), |fixture| async move {
        let view = fixture.view().await;
        let root = view.id().as_str();
        let child_run = format!("{root}.child");
        let partial_root = &root[..root.len() - 1];
        let mut entry = record(&child_run, "execution", "request", 3);
        entry.usage.usage.completion_tokens = Some(5);
        entry.usage.usage.reasoning_tokens = Some(2);
        entry.usage.usage.cached_input_tokens = Some(1);
        entry.usage.usage.cache_creation_input_tokens = Some(4);
        fixture.account_event(&entry);
        fixture.recover_usage();
        let prefix = CorrId::new().with_run(root);
        let expected = view
            .usage_ledger()
            .await
            .unwrap()
            .totals(std::slice::from_ref(&prefix));
        assert_eq!(expected.prompt_tokens, Some(3));
        assert_eq!(expected.completion_tokens, Some(5));
        assert_eq!(expected.reasoning_tokens, Some(2));
        assert_eq!(expected.cached_input_tokens, Some(1));
        assert_eq!(expected.cache_creation_input_tokens, Some(4));
        let log = fixture.log_bytes().await;
        fixture.remove_log().await;
        assert_eq!(
            view.usage_ledger()
                .await
                .unwrap()
                .totals(std::slice::from_ref(&prefix)),
            expected
        );
        fixture.overwrite_log(&log).await;
        fixture.remove_journal_checkpoint().await;
        assert_eq!(
            view.usage_ledger().await.unwrap().totals(&[prefix]),
            expected
        );
        assert_eq!(
            view.usage_ledger()
                .await
                .unwrap()
                .totals(&[CorrId::new().with_run(partial_root)])
                .prompt_tokens,
            None
        );
        assert_eq!(
            view.usage_ledger()
                .await
                .unwrap()
                .totals(&[CorrId::new().with_stage_run_id("other")])
                .prompt_tokens,
            None
        );
    })
    .await;
}

#[tokio::test]
async fn usage_ledger_rejects_conflicts_malformed_records_and_corrupt_checkpoint() {
    for case in ["conflict", "malformed", "checkpoint", "overflow"] {
        with_ledger_seed(json!({"status":"running"}), |fixture| async move {
            let view = fixture.view().await;
            let root = view.id().as_str();
            let first = record(root, "one", "first", 7);
            fixture.account_event(&first);
            fixture.recover_usage();
            let offset = fixture.journal_checkpoint().await["log_offset"]
                .as_u64()
                .unwrap() as usize;
            let mut log = vec![b' '; offset];
            match case {
                "checkpoint" => fixture.overwrite_journal_checkpoint(b"broken").await,
                "malformed" => {
                    log.extend(b"{\"event\":{\"type\":\"model_call_usage\"}}\n");
                    fixture.overwrite_log(&log).await;
                }
                _ => {
                    let second = record(
                        root,
                        "one",
                        if case == "conflict" {
                            "first"
                        } else {
                            "second"
                        },
                        if case == "conflict" { 8 } else { u64::MAX },
                    );
                    log.extend(log_line(&second));
                    fixture.overwrite_log(&log).await;
                }
            }
            let before = fixture.tree_snapshot().await;
            assert!(view.usage_ledger().await.is_err(), "{case}");
            assert_eq!(fixture.tree_snapshot().await, before, "{case}");
        })
        .await;
    }
}

#[tokio::test]
async fn descendant_capture_is_live_isolated_and_resume_stable() {
    let run = "gr-a";
    let child = "gr-a.group.1.scout";
    let nested = "gr-a.group.1.scout.inner.1.worker";
    let (dir, store) = seed(json!({})).await;
    let (child_dir, child_store) = dir.seed_sibling(json!({})).await;
    let collector = AccountingCollector::start(
        run,
        store.clone(),
        RunLog::start(store, run.to_string(), None),
        crate::executor::accounting_test_support::summary(),
    );
    let own = AccountingCollector::start(
        child,
        child_store.clone(),
        RunLog::start(child_store, child.to_string(), None),
        crate::executor::accounting_test_support::summary(),
    );
    let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
    let request = record(child, "execution", "child-request", 10);
    emit_corr_event(
        &request.corr_id,
        EventKind::ModelCallUsage {
            usage: request.usage.clone(),
        },
    );
    // A durable parent commit is observable before the producer returns or joins.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Recv::Event(event) = receiver.recv().await {
                if event.corr_id().run() == Some(run)
                    && matches!(event.kind(), EventKind::UsageCommitted { .. })
                {
                    assert_committed_snapshot(event.kind(), &dir).await;
                    break;
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(totals(&dir).await["prompt_tokens"], 10);
    assert_eq!(
        dir.store().read_checkpoint_summary().await.unwrap()["token_usage"]["prompt_tokens"],
        10
    );
    own.flush().await.unwrap();
    assert_eq!(totals(&child_dir).await["prompt_tokens"], 10);
    let unrelated = record("gr-ab", "unrelated", "unrelated-request", 99);
    emit_corr_event(
        &unrelated.corr_id,
        EventKind::ModelCallUsage {
            usage: unrelated.usage,
        },
    );
    let grandchild = record(nested, "grandchild-execution", "grandchild-request", 20);
    emit_corr_event(
        &grandchild.corr_id,
        EventKind::ModelCallUsage {
            usage: grandchild.usage.clone(),
        },
    );
    collector.flush().await.unwrap();
    own.flush().await.unwrap();
    assert_eq!(totals(&dir).await["prompt_tokens"], 30);
    let projected = rows(&dir).await;
    assert_eq!(projected.len(), 2);
    let child_row = projected.iter().find(|row| row["run_id"] == child).unwrap();
    assert_eq!(child_row["stage"], "pipeline.agent");
    assert_eq!(child_row["stage_run_id"], "execution");
    let nested_row = projected
        .iter()
        .find(|row| row["run_id"] == nested)
        .unwrap();
    assert_eq!(nested_row["stage"], "pipeline.agent");
    assert_eq!(nested_row["stage_run_id"], "grandchild-execution");
    assert_eq!(checkpoint_records(&dir).await, 2);
    let logged: Vec<Value> = String::from_utf8(dir.log().await.unwrap())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for source in [child, nested] {
        let entry = logged
            .iter()
            .find(|entry| entry["corr_id"].as_str().unwrap().contains(source))
            .unwrap();
        assert!(entry["ts"].as_u64().unwrap() > 0);
        assert!(entry["seq"].as_u64().is_some());
    }
    drop(collector);
    let log = dir.log().await.unwrap();
    let resumed = AccountingCollector::start(
        run,
        dir.reopen().await.clone(),
        RunLog::start(dir.reopen().await, run.to_string(), None),
        crate::executor::accounting_test_support::summary(),
    );
    emit_corr_event(
        &request.corr_id,
        EventKind::ModelCallUsage {
            usage: request.usage,
        },
    );
    emit_corr_event(
        &grandchild.corr_id,
        EventKind::ModelCallUsage {
            usage: grandchild.usage,
        },
    );
    resumed.flush().await.unwrap();
    assert_eq!(totals(&dir).await["prompt_tokens"], 30);
    assert_eq!(checkpoint_records(&dir).await, 2);
    assert_eq!(rows(&dir).await, projected);
    assert_eq!(dir.log().await.unwrap(), log);
}

#[tokio::test]
async fn recovery_ignores_torn_log_tail_without_truncation() {
    let (dir, store) = seed(json!({})).await;
    dir.overwrite_journal(
        json!({
            "records": [], "log_offset": 0
        })
        .to_string()
        .as_bytes(),
    )
    .await
    .unwrap();
    let pending = record("partial", "execution", "pending", 9);
    let mut partial = log_line(&pending);
    partial.pop();
    dir.overwrite_log(&partial).await.unwrap();
    store
        .recover_usage(crate::executor::accounting_test_support::summary())
        .unwrap();
    assert_eq!(dir.log().await.unwrap(), partial);
    store
        .account_event(
            &pending,
            crate::executor::accounting_test_support::summary(),
        )
        .unwrap();
    assert!(dir.log().await.unwrap().starts_with(&partial));
    store
        .recover_usage(crate::executor::accounting_test_support::summary())
        .unwrap();
    assert_eq!(totals(&dir).await, json!({"prompt_tokens": 9, "turns": 1}));
    assert_eq!(rows(&dir).await[0]["prompt_tokens"], 9);
}

#[tokio::test]
async fn malformed_usage_log_record_does_not_rewrite_projections() {
    let (dir, store) = seed(json!({"cmd": "keep"})).await;
    store
        .account_event(
            &record("malformed", "execution", "first", 3),
            crate::executor::accounting_test_support::summary(),
        )
        .unwrap();
    let before = dir.projections().await;
    let mut log = dir.log().await.unwrap();
    let mut malformed = record("malformed", "execution", "invalid", 9);
    malformed.usage.request_id.clear();
    log.extend_from_slice(&log_line(&malformed));
    dir.overwrite_log(&log).await.unwrap();
    assert!(store
        .recover_usage(crate::executor::accounting_test_support::summary())
        .is_err());
    assert_eq!(dir.projections().await, before);
    assert_eq!(dir.log().await.unwrap(), log);
}

#[tokio::test]
async fn recovery_preserves_usage_after_loss_of_a_flushed_display_tail() {
    let (dir, store) = seed(json!({})).await;
    let first = record("offset", "execution", "first", 3);
    store
        .account_event(&first, crate::executor::accounting_test_support::summary())
        .unwrap();
    let prefix = dir.log().await.unwrap();
    async {
        let mut stream = store.as_ref().append_stream(RUN_LOG).await.unwrap();
        // This display-only tail is visible, but has not crossed a sync barrier.
        stream
            .write(format!("{}\n", "display".repeat(200)).as_bytes())
            .await
            .unwrap();
        stream.flush().await.unwrap();
        let mut journal = NativeJournal::load(store.clone()).await.unwrap();
        journal
            .project(
                store.clone(),
                true,
                None,
                crate::executor::accounting_test_support::summary(),
            )
            .await
            .unwrap();
        stream.close().await.unwrap();
    }
    .await;
    // Model a crash losing only the unsynced display tail.
    dir.overwrite_log(&prefix).await.unwrap();
    let second = record("offset", "execution", "next", 9);
    let mut log = prefix;
    log.extend_from_slice(&log_line(&second));
    dir.overwrite_log(&log).await.unwrap();
    drop(store);
    for _ in 0..2 {
        let reopened = dir.reopen().await;
        reopened
            .recover_usage(crate::executor::accounting_test_support::summary())
            .unwrap();
        assert_eq!(totals(&dir).await, json!({"prompt_tokens": 12, "turns": 2}));
        assert_eq!(checkpoint_records(&dir).await, 2);
        let checkpoint = serde_json::from_slice::<Value>(&dir.journal().await.unwrap()).unwrap();
        let requests: Vec<_> = checkpoint["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|record| record["usage"]["request_id"].as_str().unwrap())
            .collect();
        assert_eq!(requests, ["first", "next"]);
    }
}

#[tokio::test]
async fn crash_window_recovery_preserves_log_bytes_and_descendant_corr_path() {
    let (dir, store) = seed(json!({"cmd": "keep"})).await;
    store
        .recover_usage(crate::executor::accounting_test_support::summary())
        .unwrap();
    let mut pending = record("parent.group.1.child", "execution", "pending", 9);
    pending.corr_id = pending.corr_id.with_stage("inspect.plan");
    let log = log_line(&pending);
    dir.append_log(&log).await;
    let checkpoint = dir.journal().await.unwrap();
    for _ in 0..2 {
        // Simulate a crash after projections but before advancing the checkpoint.
        dir.overwrite_journal(&checkpoint).await.unwrap();
        let reopened = dir.reopen().await;
        reopened
            .recover_usage(crate::executor::accounting_test_support::summary())
            .unwrap();
        assert_eq!(totals(&dir).await, json!({"prompt_tokens": 9, "turns": 1}));
        let projected = rows(&dir).await;
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0]["stage"], "inspect.plan");
        assert_eq!(projected[0]["run_id"], "parent.group.1.child");
        assert_eq!(projected[0]["prompt_tokens"], 9);
        assert_eq!(checkpoint_records(&dir).await, 1);
        assert_eq!(dir.log().await.unwrap(), log);
        let before = dir.ledger().await;
        reopened
            .account_event(
                &pending,
                crate::executor::accounting_test_support::summary(),
            )
            .unwrap();
        reopened
            .recover_usage(crate::executor::accounting_test_support::summary())
            .unwrap();
        assert_eq!(dir.ledger().await, before);
    }
}

#[tokio::test]
async fn outer_usage_keeps_failed_attempts_and_excludes_tasks_and_other_runs() {
    with_ledger_seed(json!({}), |fixture| async move {
        let mut failed = record("session_chat", "outer", "failed", 3);
        failed.usage.agent_id.clear();
        failed.usage.completed = false;
        failed.usage.usage.turns = 0;
        let mut completed = record("session_chat", "outer", "completed", 7);
        completed.usage.agent_id.clear();
        let mut task = record("session_chat", "task", "task", 100);
        task.corr_id = task.corr_id.with_task("child");
        let mut foreign = record("other", "outer", "foreign", 100);
        foreign.usage.agent_id.clear();
        let mut compaction = record("session_chat", "outer", "compact", 200);
        compaction.usage.request_kind = "compaction".into();
        let child = record("session_chat.child", "outer", "child", 300);
        let expected = vec![failed.usage.clone(), completed.usage.clone()];
        for record in [failed, completed, task, foreign, compaction, child] {
            fixture.account_event(&record);
        }
        let ledger = fixture.view().await.usage_ledger().await.unwrap();
        let history = ledger.conversational_records("session_chat");
        assert_eq!(
            serde_json::to_value(&history).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
        assert_eq!(
            history
                .iter()
                .filter_map(|record| record.usage.prompt_tokens)
                .sum::<u64>(),
            10
        );
        assert_eq!(
            history
                .iter()
                .map(|record| record.usage.turns)
                .sum::<usize>(),
            1
        );
        assert!(ledger.conversational_records("missing").is_empty());
    })
    .await;
}

#[tokio::test]
async fn request_id_conflicts_across_envelopes_without_charging_again() {
    let (dir, store) = seed(json!({})).await;
    let root = uuid::Uuid::new_v4().to_string();
    let first = record(&root, "execution", "unique-request", 11);
    store
        .account_event(&first, crate::executor::accounting_test_support::summary())
        .unwrap();
    drop(store);
    let store = dir.reopen().await;
    let before = dir.ledger().await;
    let mut changed_path = first.clone();
    changed_path.corr_id = changed_path.corr_id.with_stage("other.agent");
    for conflict in [
        record(&format!("{root}-other"), "execution", "unique-request", 11),
        record(&root, "other-execution", "unique-request", 11),
        record(&root, "execution", "unique-request", 12),
        changed_path,
    ] {
        let error = store
            .account_event(
                &conflict,
                crate::executor::accounting_test_support::summary(),
            )
            .unwrap_err();
        assert!(error.to_string().contains("conflicting duplicate"));
        assert_eq!(
            error.accounting_conflict_request_id(),
            Some("unique-request")
        );
        assert_eq!(dir.ledger().await, before);
    }
    store
        .account_event(&first, crate::executor::accounting_test_support::summary())
        .unwrap();
    assert_eq!(totals(&dir).await["prompt_tokens"], 11);
}

#[tokio::test]
async fn completed_unreported_request_counts_turn_without_inventing_tokens() {
    let (dir, store) = seed(json!({})).await;
    let mut entry = record("unreported", "execution", "request", 100);
    entry.usage.reported = false;
    entry.usage.usage.turns = 42;
    store
        .account_event(&entry, crate::executor::accounting_test_support::summary())
        .unwrap();
    assert_eq!(totals(&dir).await, json!({"turns": 1}));
    assert!(rows(&dir).await[0].get("prompt_tokens").is_none());
    let mut failed = record("unreported", "execution", "failed", 3);
    failed.usage.completed = false;
    failed.usage.usage.turns = 99;
    store
        .account_event(&failed, crate::executor::accounting_test_support::summary())
        .unwrap();
    let mut unreported_failure = record("unreported", "execution", "unreported-failure", 100);
    unreported_failure.usage.reported = false;
    unreported_failure.usage.completed = false;
    unreported_failure.usage.usage.turns = 99;
    store
        .account_event(
            &unreported_failure,
            crate::executor::accounting_test_support::summary(),
        )
        .unwrap();
    drop(store);
    let store = dir.reopen().await;
    store
        .account_event(&entry, crate::executor::accounting_test_support::summary())
        .unwrap();
    assert_eq!(totals(&dir).await, json!({"prompt_tokens": 3, "turns": 1}));
    let rows = rows(&dir).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["turns"], 1);
    assert_eq!(rows[0]["prompt_tokens"], 3);
}

#[tokio::test]
async fn interrupted_projection_duplicate_then_next_request_fresh_and_legacy() {
    let (dir, store) = seed(json!({})).await;
    let first = record("interrupted", "execution", "first", 9);
    dir.overwrite_journal(
        json!({
            "records": [first.clone()], "log_offset": 0
        })
        .to_string()
        .as_bytes(),
    )
    .await
    .unwrap();
    // Replay the duplicate directly, with neither projection committed.
    store
        .account_event(&first, crate::executor::accounting_test_support::summary())
        .unwrap();
    store
        .account_event(
            &record("interrupted", "execution", "next", 3),
            crate::executor::accounting_test_support::summary(),
        )
        .unwrap();
    store
        .recover_usage(crate::executor::accounting_test_support::summary())
        .unwrap();
    let summary = read_summary(dir.store()).await;
    assert_eq!(
        summary["token_usage"],
        json!({"prompt_tokens": 12, "turns": 2})
    );
    let projected = rows(&dir).await;
    assert_eq!(projected.len(), 1);
    let native = projected
        .iter()
        .find(|row| row["stage_run_id"] == "execution")
        .unwrap();
    assert_eq!(native["run_id"], "interrupted");
    assert_eq!(native["prompt_tokens"], 12);
    assert_eq!(native["turns"], 2);
}

#[tokio::test]
async fn missing_corr_segments_fail_stickily_without_committing() {
    for (suffix, missing) in [("x:e1", "s:"), ("s:a", "x:")] {
        let run = format!("accounting-missing-{}", missing.trim_end_matches(':'));
        let (dir, store) = seed(json!({})).await;
        let collector = AccountingCollector::start(
            &run,
            store.clone(),
            RunLog::start(store, run.to_string(), None),
            crate::executor::accounting_test_support::summary(),
        );
        let (_subscriber, mut receiver) = crate::events::subscribe_run(&run);
        let corr = format!("r:{run}:{suffix}").parse::<CorrId>().unwrap();
        emit_corr_event(
            &corr,
            EventKind::ModelCallUsage {
                usage: record(&run, "e1", "request", 7).usage,
            },
        );
        for _ in 0..2 {
            let error = collector.flush().await.unwrap_err().to_string();
            assert!(error.contains(missing), "{error}");
        }
        assert!(dir.rows_bytes().await.map_or(true, |rows| rows.is_empty()));
        while let Ok(event) = receiver.try_recv() {
            assert!(!matches!(event.kind(), EventKind::UsageCommitted { .. }));
        }
    }
}

#[tokio::test]
async fn committed_notification_follows_durable_projection_and_not_recovery() {
    let run = "accounting-commit-order";
    let (dir, store) = seed(json!({})).await;
    let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
    let collector = AccountingCollector::start(
        run,
        store.clone(),
        RunLog::start(store, run.to_string(), None),
        crate::executor::accounting_test_support::summary(),
    );

    collector.flush().await.unwrap();
    assert!(receiver.try_recv().is_err());

    let record = record(run, "execution", "request", 5);
    emit_corr_event(
        &record.corr_id,
        EventKind::ModelCallUsage {
            usage: record.usage,
        },
    );
    let source = match receiver.recv().await {
        Recv::Event(event) => event,
        other => panic!("expected usage, got {other:?}"),
    };
    let committed = tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
        .await
        .unwrap();
    let Recv::Event(committed) = committed else {
        panic!("missing commit event")
    };
    assert_committed_snapshot(committed.kind(), &dir).await;
    assert_eq!(committed.corr_id(), &CorrId::new().with_run(run));
    assert!(committed.seq() > source.seq());
    let log = String::from_utf8(dir.log().await.unwrap()).unwrap();
    let persisted = crate::log_record::LogRecord::decode(log.trim_end()).unwrap();
    assert_eq!(persisted.corr_id, *source.corr_id());
    assert_eq!(persisted.seq, source.seq());
    assert_eq!(persisted.ts, source.ts().wall_millis());
    assert_eq!(
        serde_json::to_value(&persisted.event).unwrap(),
        serde_json::to_value(source.kind()).unwrap()
    );
    assert_eq!(totals(&dir).await["prompt_tokens"], 5);
    collector.flush().await.unwrap();
    collector.flush().await.unwrap();
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn accounting_projection_recovers_at_flush() {
    let (dir, store) = seed(json!({})).await;
    let collector = AccountingCollector::start(
        "accounting-write-failure",
        store.clone(),
        RunLog::start(store, "accounting-write-failure".to_string(), None),
        crate::executor::accounting_test_support::summary(),
    );

    collector.flush().await.unwrap();
    let (_subscriber, mut receiver) = crate::events::subscribe_run("accounting-write-failure");
    let blocked = dir.block_rows();
    let event = record("accounting-write-failure", "execution", "request", 5);
    emit_corr_event(
        &event.corr_id,
        EventKind::ModelCallUsage { usage: event.usage },
    );
    assert!(collector.flush().await.is_err());
    let second = record("accounting-write-failure", "second-execution", "second", 7);
    emit_corr_event(
        &second.corr_id,
        EventKind::ModelCallUsage {
            usage: second.usage,
        },
    );
    assert!(collector.flush().await.is_err());
    let requests: Vec<_> = dir
        .log()
        .await
        .unwrap()
        .split_inclusive(|byte| *byte == b'\n')
        .filter_map(|line| crate::log_record::decode_usage_line(line).unwrap())
        .map(|parts| parts.usage.request_id)
        .collect();
    assert_eq!(requests, ["request", "second"]);
    while let Ok(event) = receiver.try_recv() {
        assert!(!matches!(event.kind(), EventKind::UsageCommitted { .. }));
    }
    drop(blocked);
    collector.flush().await.unwrap();
    assert_eq!(totals(&dir).await, json!({"prompt_tokens": 12, "turns": 2}));
    assert_eq!(read_summary(dir.store()).await["usage_revision"], 2);
    assert_eq!(checkpoint_records(&dir).await, 2);
    let notifications: Vec<_> = std::iter::from_fn(|| receiver.try_recv().ok())
        .filter(|event| matches!(event.kind(), EventKind::UsageCommitted { .. }))
        .collect();
    assert_eq!(notifications.len(), 2);
    for notification in notifications {
        assert_committed_snapshot(notification.kind(), &dir).await;
    }
    collector.flush().await.unwrap();
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn accounting_append_recovers_before_new_usage_at_flush() {
    let run = "accounting-append-recovery";
    let (dir, store) = seed(json!({})).await;
    let blocked = dir.block_log();
    let collector = AccountingCollector::start(
        run,
        store.clone(),
        RunLog::start(store, run.to_string(), None),
        crate::executor::accounting_test_support::summary(),
    );
    let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
    let first = record(run, "first-execution", "first", 5);
    emit_corr_event(
        &first.corr_id,
        EventKind::ModelCallUsage { usage: first.usage },
    );
    assert!(collector.flush().await.is_err());
    while let Ok(event) = receiver.try_recv() {
        assert!(!matches!(event.kind(), EventKind::UsageCommitted { .. }));
    }
    drop(blocked);
    let second = record(run, "second-execution", "second", 7);
    emit_corr_event(
        &second.corr_id,
        EventKind::ModelCallUsage {
            usage: second.usage,
        },
    );
    collector.flush().await.unwrap();
    assert_eq!(read_summary(dir.store()).await["usage_revision"], 2);
    let projected = rows(&dir).await;
    assert_eq!(projected.len(), 2);
    for (execution, tokens) in [("first-execution", 5), ("second-execution", 7)] {
        let row = projected
            .iter()
            .find(|row| row["stage_run_id"] == execution)
            .unwrap();
        assert_eq!(row["prompt_tokens"], tokens);
        assert_eq!(row["turns"], 1);
    }
    assert_eq!(totals(&dir).await, json!({"prompt_tokens": 12, "turns": 2}));
    let notifications = std::iter::from_fn(|| receiver.try_recv().ok())
        .filter(|event| matches!(event.kind(), EventKind::UsageCommitted { .. }))
        .count();
    assert_eq!(notifications, 2);
    collector.flush().await.unwrap();
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn corrupt_journal_failure_is_visible_at_barrier() {
    let (dir, store) = seed(json!({"cmd": "unchanged"})).await;
    dir.overwrite_journal(b"not-json").await.unwrap();
    let collector = AccountingCollector::start(
        "accounting-corrupt-start",
        store.clone(),
        RunLog::start(store, "accounting-corrupt-start".to_string(), None),
        crate::executor::accounting_test_support::summary(),
    );
    assert!(collector.flush().await.is_err());
    assert_eq!(read_summary(dir.store()).await, json!({"cmd": "unchanged"}));
}

#[tokio::test]
async fn interleaved_executions_keep_paths_and_preserve_cmd_state() {
    let initial = json!({"cmd": ["sh", "-c", "echo hello"], "stage": "cmd", "attempt": 3});
    let (_dir, store) = seed(initial.clone()).await;
    let (_subscriber, mut commits) = crate::events::subscribe_run("accounting-interleaving");
    let collector = AccountingCollector::start(
        "accounting-interleaving",
        store.clone(),
        RunLog::start(store.clone(), "accounting-interleaving".to_string(), None),
        crate::executor::accounting_test_support::summary(),
    );
    for (execution, request, tokens) in [
        ("left", "left-request", 2),
        ("right", "right-request", 3),
        ("left", "next-request", 5),
        ("left-again", "repeated-path-request", 11),
        ("slash", "slash-stage-request", 13),
    ] {
        let mut event = record("accounting-interleaving", execution, request, tokens);
        event.corr_id = event.corr_id.with_stage(match execution {
            "right" => "parallel.right.agent",
            "slash" => "parallel/left/agent",
            _ => "parallel.left.agent",
        });
        emit_corr_event(
            &event.corr_id,
            EventKind::ModelCallUsage { usage: event.usage },
        );
    }
    // A run sharing only a string prefix is unrelated.
    let (prefix_subscriber, mut prefix_receiver) =
        crate::events::subscribe_run("accounting-interleaving");
    let foreign = record("accounting-interleaving-other", "left", "foreign", 100);
    emit_corr_event(
        &foreign.corr_id,
        EventKind::ModelCallUsage {
            usage: foreign.usage,
        },
    );
    collector.flush().await.unwrap();
    while let Ok(event) = prefix_receiver.try_recv() {
        assert_ne!(event.corr_id().run(), Some("accounting-interleaving-other"));
    }
    drop(prefix_subscriber);
    let summary = store
        .read_checkpoint()
        .await
        .unwrap()
        .decode_object()
        .unwrap();
    assert_eq!(
        summary["token_usage"],
        json!({"prompt_tokens": 34, "turns": 5})
    );
    for key in ["cmd", "stage", "attempt"] {
        assert_eq!(summary[key], initial[key]);
    }
    assert_eq!(summary["usage_revision"], 5);
    // Each request produces one notification.
    let notifications = std::iter::from_fn(|| commits.try_recv().ok())
        .filter(|event| matches!(event.kind(), EventKind::UsageCommitted { .. }))
        .count();
    assert_eq!(notifications, 5);
    let log = String::from_utf8(
        store
            .as_ref()
            .read_stream(RUN_LOG, 0..u64::MAX)
            .await
            .unwrap()
            .bytes,
    )
    .unwrap();
    assert_eq!(log.lines().count(), 5);
    let journal: Value =
        serde_json::from_slice(&store.as_ref().read_blob(USAGE_CHECKPOINT).await.unwrap()).unwrap();
    let records = journal["records"].as_array().unwrap();
    assert_eq!(records.len(), 5);
    let projected: Vec<Value> =
        String::from_utf8(store.as_ref().read_blob(USAGE_ROWS).await.unwrap())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
    assert_eq!(projected.len(), 4);
    for (execution, stage, tokens, turns) in [
        ("left", "parallel.left.agent", 7, 2),
        ("right", "parallel.right.agent", 3, 1),
        ("left-again", "parallel.left.agent", 11, 1),
        ("slash", "parallel/left/agent", 13, 1),
    ] {
        let row = projected
            .iter()
            .find(|row| row["stage_run_id"] == execution)
            .unwrap();
        assert_eq!(row["stage"], stage);
        assert_eq!(row["prompt_tokens"], tokens);
        assert_eq!(row["turns"], turns);
    }
}
#[tokio::test]
async fn compaction_then_agent_turn_persists_one_turn_and_both_requests() {
    use crate::clients::backends::anthropic::capture_compaction;
    use crate::clients::request_usage::RequestUsage;
    use crate::executor::accounting_test_support::{accounting_run, read_summary, usage_rows};
    use rig_core::completion::Usage;

    let (store, run, collector) = accounting_run();
    let corr = CorrId::new()
        .with_run(run)
        .with_stage("pipeline.agent")
        .with_stage_run_id("stage-instance");

    let route = crate::events::EventRoute::new(corr, crate::events::EventContext::default());
    let mut compaction = RequestUsage::new(&route, "anthropic", "model", "agent");
    compaction.mark_compaction();
    capture_compaction(
        &mut compaction,
        &json!({
            "usage": {"iterations": [{"type": "compaction",
                "input_tokens": 100, "output_tokens": 20,
                "cache_read_input_tokens": 40, "cache_creation_input_tokens": 10}]}
        }),
        true,
    );
    drop(compaction);
    let mut usage = Usage::default();
    usage.input_tokens = Some(30);
    usage.output_tokens = Some(5);
    let mut agent = RequestUsage::new(&route, "provider", "model", "agent");
    agent.capture_usage(&usage, &json!({}), true, true);
    drop(agent);
    collector.flush().await.unwrap();

    let run = read_summary(store.as_ref()).await;
    let execution = usage_rows(store.as_ref()).await.remove(0);
    for summary in [&run["token_usage"], &execution] {
        assert_eq!(summary["turns"], 1);
        assert_eq!(summary["prompt_tokens"], 180);
        assert_eq!(summary["completion_tokens"], 25);
        assert_eq!(summary["cached_input_tokens"], 40);
        assert_eq!(summary["cache_creation_input_tokens"], 10);
    }
    let journal =
        serde_json::from_slice::<Value>(&store.as_ref().read_blob(USAGE_CHECKPOINT).await.unwrap())
            .unwrap();
    let records = journal["records"].as_array().unwrap();
    assert_eq!(records.len(), 2);
    assert_ne!(
        records[0]["usage"]["request_id"],
        records[1]["usage"]["request_id"]
    );
    for record in records {
        assert_eq!(record["usage"]["completed"], true);
        assert_eq!(record["usage"]["reported"], true);
    }
}

async fn store_snapshot(dir: &SeededLedger) -> super::super::gremlin::RunUsage {
    super::super::gremlin::RunUsage::from_tree(read_summary(dir.store()).await.as_object().unwrap())
}

#[tokio::test]
async fn usage_revision_recovers_log_ahead_and_lost_projections_without_advancing_twice() {
    for checkpoint in [false, true] {
        let (dir, store) = seed(json!({})).await;
        let first = record("revision-recovery", "execution", "first", 9);
        store
            .account_event(&first, crate::executor::accounting_test_support::summary())
            .unwrap();
        store
            .recover_usage(crate::executor::accounting_test_support::summary())
            .unwrap();
        let second = record("revision-recovery", "execution", "second", 3);
        dir.append_log(&log_line(&second)).await;
        drop(store);

        // Neither summary nor stage projection survived, but the checkpoint and log did.
        dir.overwrite_summary(b"{}").await;
        dir.remove_rows().await;
        // Interrupt publication after its optional checkpoint, before rows and state.
        let blocked = dir.block_rows();
        let reopened = dir.reopen().await;
        let log_before = dir.log().await.unwrap();
        let checkpoint_before = dir.journal().await.unwrap();
        async {
            assert!(NativeJournal::load(reopened.clone())
                .await
                .unwrap()
                .project(
                    reopened.clone(),
                    checkpoint,
                    None,
                    crate::executor::accounting_test_support::summary()
                )
                .await
                .is_err());
        }
        .await;
        assert_eq!(read_summary(dir.store()).await, json!({}));
        assert_eq!(dir.log().await.unwrap(), log_before);
        if checkpoint {
            let published = serde_json::from_slice::<Value>(&dir.journal().await.unwrap()).unwrap();
            assert_eq!(published["records"], json!([first.clone(), second.clone()]));
            assert_ne!(dir.journal().await.unwrap(), checkpoint_before);
        } else {
            // Omitted replacement must not reformat or advance the checkpoint blob.
            assert_eq!(dir.journal().await.unwrap(), checkpoint_before);
        }

        drop(blocked);
        reopened
            .recover_usage(crate::executor::accounting_test_support::summary())
            .unwrap();
        assert_eq!(dir.log().await.unwrap(), log_before);
        let recovered = store_snapshot(&dir).await;
        assert_eq!(recovered.revision, 2);
        assert_eq!(recovered.prompt_tokens, Some(12));
        assert_eq!(recovered.turns, Some(2));
        let projected = rows(&dir).await;
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0]["prompt_tokens"], 12);
        assert_eq!(projected[0]["turns"], 2);

        let recovered_files = dir.ledger().await;
        reopened
            .recover_usage(crate::executor::accounting_test_support::summary())
            .unwrap();
        assert_eq!(
            reopened
                .account_event(&first, crate::executor::accounting_test_support::summary())
                .unwrap(),
            recovered
        );
        assert_eq!(
            reopened
                .account_event(&second, crate::executor::accounting_test_support::summary())
                .unwrap(),
            recovered
        );
        assert_eq!(dir.ledger().await, recovered_files);
        let third = record("revision-recovery", "execution", "third", 1);
        assert_eq!(
            reopened
                .account_event(&third, crate::executor::accounting_test_support::summary())
                .unwrap()
                .revision,
            3
        );
    }
}

async fn assert_committed_snapshot(event: &EventKind, dir: &SeededLedger) {
    let EventKind::UsageCommitted { revision, usage } = event else {
        panic!("expected usage commit, got {event:?}");
    };
    let projected = store_snapshot(dir).await;
    assert_eq!(*revision, projected.revision);
    assert_eq!(usage, &projected);
}

#[tokio::test]
async fn committed_payload_tracks_each_projection_and_duplicate() {
    let run = "accounting-commit-snapshots";
    let (dir, store) = seed(json!({})).await;
    let collector = AccountingCollector::start(
        run,
        store.clone(),
        RunLog::start(store, run.to_string(), None),
        crate::executor::accounting_test_support::summary(),
    );
    let (_subscriber, mut receiver) = crate::events::subscribe_run(run);
    for (request, tokens, revision, total) in [
        ("first", 11, 1, 11),
        ("second", 3, 2, 14),
        ("first", 11, 2, 14),
    ] {
        let entry = record(run, "execution", request, tokens);
        emit_corr_event(
            &entry.corr_id,
            EventKind::ModelCallUsage { usage: entry.usage },
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Recv::Event(event) = receiver.recv().await {
                    if matches!(event.kind(), EventKind::UsageCommitted { .. }) {
                        assert_committed_snapshot(event.kind(), &dir).await;
                        let projected = store_snapshot(&dir).await;
                        assert_eq!(projected.revision, revision);
                        assert_eq!(projected.prompt_tokens, Some(total));
                        break;
                    }
                }
            }
        })
        .await
        .unwrap();
    }
    collector.flush().await.unwrap();
    assert!(receiver.try_recv().is_err());
}
