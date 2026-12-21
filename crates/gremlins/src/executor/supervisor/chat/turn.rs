//! Chat turn execution: the persistent chat-gremlin task, its prompt channel,
//! and per-turn cancellation.
//!
//! A chat session's gremlin is driven by a single long-lived task
//! ([`spawn_chat_gremlin`]). The session holds a [`ChatGremlinHandle`] (stored
//! on the actor-owned `SessionState`) and queues one [`PromptMsg`] per operator
//! turn onto its bounded(1) prompt channel. Between turns the gremlin is parked
//! in its session; the task takes it out at the start of each turn and re-parks
//! it when the turn ends.
//!
//! For each prompt the task:
//!
//! 1. takes the gremlin out of its session,
//! 2. after wake release, atomically admits setup through cleanup with a fresh
//!    per-turn [`CancelToken`] and shared producer lifetime,
//! 3. runs exactly one agent loop turn (`next_stage` → `run_chat_stage`), and
//! 4. conditionally restores the token and parks under live membership before
//!    releasing the lifetime and signaling turn completion.
//!
//! Two cancel tokens govern the task. A *persistent* token (the handle's
//! [`ChatGremlinHandle::cancel`]) stops the task for good — when it fires the
//! loop exits and subsequent prompt sends fail, which the session detects. A
//! per-turn *child* token is created fresh for every turn; the turn's event
//! loop races on it (the actor-owned `current_turn.cancel` is the same token)
//! so a soft/hard cancel interrupts just the in-flight turn.
//!
//! Terminal-path handling (re-park the gremlin, restore the run-map token,
//! clear `current_turn`, signal `done`, emit the terminal event) lives in
//! [`super::turn_runner`].

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use serde_json::Value;
use tokio::sync::{mpsc, watch};

use super::super::rpc::ReplyWriter as SharedWriter;
use crate::clients::cancel::CancelToken;
use crate::clients::client::Client as ModelClient;
use crate::definition::ChatDefinition;
use crate::events::{emit_corr_event, CorrId, EventKind};
use crate::executor::chat_conversation;
use crate::executor::gremlin::Gremlin;
use crate::executor::stage_boundary::{stage_path, StageInvocation};
#[cfg(test)]
use crate::executor::state::contracts::ACTIVE_INVOCATIONS;

use super::super::chat_handle::ChatGremlinHandle;
use super::super::error_response;
use super::super::prompt_msg::{PromptMsg, WakeDecision};
use super::super::run_registry::{RunRegistry, StoppedRun};
use super::super::session_task::SessionTaskHandle;
use super::turn_runner::{TurnRunner, TurnRunnerCfg};
use super::{ok_response, CurrentTurn};

/// Spawn the persistent task that drives a chat gremlin.
///
/// Registers the gremlin (parking it in its session and installing the run-map
/// entry) via the registry, then spawns a task that loops on the returned
/// handle's prompt channel. A fresh persistent [`CancelToken`] is created here
/// and stored on the handle.
///
/// Returns `None` when the registry is gone or the session no longer exists.
pub(crate) async fn spawn_chat_gremlin(
    gremlin: Gremlin,
    registry: Arc<RunRegistry>,
    session_task: SessionTaskHandle,
) -> Option<ChatGremlinHandle> {
    spawn_chat_gremlin_inner(gremlin, registry, session_task, false).await
}

/// Restart a parked chat's driver without creating a new run-map entry.
pub(super) async fn spawn_redriven_chat_gremlin(
    gremlin: Gremlin,
    registry: Arc<RunRegistry>,
    session_task: SessionTaskHandle,
) -> Option<ChatGremlinHandle> {
    spawn_chat_gremlin_inner(gremlin, registry, session_task, true).await
}

async fn spawn_chat_gremlin_inner(
    gremlin: Gremlin,
    registry: Arc<RunRegistry>,
    session_task: SessionTaskHandle,
    redrive: bool,
) -> Option<ChatGremlinHandle> {
    if !redrive {
        gremlin.clear_stale_active_invocations();
    }

    let id = gremlin.id.to_string();
    let cancel = CancelToken::new();
    let finished = Arc::new(AtomicBool::new(false));
    let (prompt_tx, prompt_rx) = mpsc::channel::<PromptMsg>(1);

    // Re-drive must not resurrect a run removed by stop or teardown.
    // The gremlin lives in the session between turns.
    let gremlin = if redrive {
        registry
            .redrive_chat_gremlin(id.clone(), gremlin, cancel.clone())
            .await?
    } else {
        registry
            .register_chat_gremlin(id.clone(), gremlin, cancel.clone())
            .await
    };
    // Claim ownership *before* parking: `reinsert_gremlin` only accepts the
    // gremlin if the session already lists `id` in its chat-id set, and
    // `add_chat_id` rejects a session that is already tearing down so a
    // concurrent teardown cannot strand a live run-map entry.
    if !session_task.add_chat_id(&id).await {
        let _ = registry.stop_run(&id).await;
        return None;
    }
    if !session_task.reinsert_gremlin(&id, gremlin).await {
        // The session is gone (its loop already exited). Drop the run-map
        // entry we just installed so it does not orphan `maybe_shutdown`.
        let _ = registry.stop_run(&id).await;
        return None;
    }

    let handle = ChatGremlinHandle {
        id,
        prompt_tx,
        cancel,
        finished: finished.clone(),
    };
    // Store the handle on the session so later turns (and `cancel_chat`) can
    // reach the task's prompt channel and persistent cancel token.
    session_task.set_chat_handle(Some(handle.clone())).await;

    let task_id = handle.id.clone();
    let task_cancel = handle.cancel.clone();
    let task_registry = Arc::clone(&registry);
    let task_session = session_task.clone();
    tokio::spawn(async move {
        chat_gremlin_task(
            task_id,
            task_cancel,
            task_registry,
            task_session,
            finished,
            prompt_rx,
        )
        .await;
    });

    Some(handle)
}

/// The persistent chat-gremlin task: one turn per queued prompt, until the
/// persistent cancel token fires or every handle is dropped.
async fn chat_gremlin_task(
    id: String,
    cancel: Arc<CancelToken>,
    registry: Arc<RunRegistry>,
    session_task: SessionTaskHandle,
    finished: Arc<AtomicBool>,
    mut prompt_rx: mpsc::Receiver<PromptMsg>,
) {
    loop {
        let prompt = tokio::select! {
            biased;
            // Permanent stop: exit the loop.
            _ = cancel.cancelled() => break,
            maybe = prompt_rx.recv() => match maybe {
                Some(prompt) => prompt,
                // Every handle dropped — nothing more will ever arrive.
                None => break,
            },
        };

        run_turn(&id, &cancel, &registry, &session_task, prompt).await;

        // A permanent cancel that landed while the turn ran ends the task now,
        // as does a control-side `stop` that removed the run-map entry.
        if cancel.is_cancelled() || !registry.contains_run(&id).await {
            break;
        }
    }
    prompt_rx.close();
    while let Some(prompt) = prompt_rx.recv().await {
        publish_unstarted_end(&id, prompt.turn.as_deref());
    }
    // Task cancellation also supports redrive; retirement belongs to the caller.
    finished.store(true, Ordering::Relaxed);
    log::debug!("chat gremlin task {id} exiting");
}

fn turn_corr(id: &str, turn: Option<&str>) -> CorrId {
    let corr = CorrId::new().with_run(id);
    match turn.filter(|turn| !turn.is_empty()) {
        Some(turn) => corr.with_turn_token(turn),
        None => corr,
    }
}

fn publish_unstarted_end(id: &str, turn: Option<&str>) {
    emit_corr_event(
        &turn_corr(id, turn),
        EventKind::Ended {
            reason: "gremlin stopped before turn started".into(),
        },
    );
}

/// Run exactly one turn for `prompt`, publishing events to the bus.
///
/// Takes the worker, resolves wake release, then admits before any backing write.
/// Completion conditionally restores the token and attempts guarded parking.
async fn run_turn(
    id: &str,
    persistent: &Arc<CancelToken>,
    registry: &Arc<RunRegistry>,
    session_task: &SessionTaskHandle,
    prompt: PromptMsg,
) {
    let PromptMsg {
        wake_decision,
        mut text,
        context,
        turn,
        chat_model,
        task_models,
        limits,
        clear_scratchpad,
        tool_hooks,
        system_prompt,
        project_root,
        env,
        requested_skills,
        all_skills,
        ..
    } = prompt;

    let wake = wake_decision.is_some();

    // A control-side stop can remove the gremlin before the queued prompt runs.
    // Emit a terminal event even if a wake has not yet been acknowledged.
    let Some(mut gremlin) = session_task.take_gremlin(id).await else {
        log::debug!("chat turn {id}: gremlin gone, skipping turn");
        if wake {
            emit_corr_event(
                &turn_corr(id, turn.as_deref()),
                EventKind::Error {
                    message: "chat gremlin gone before turn started".into(),
                    turn: turn.clone(),
                },
            );
        } else {
            publish_unstarted_end(id, turn.as_deref());
        }
        return;
    };

    let (background_notices, notice_receipt) = gremlin
        .background_commands
        .as_ref()
        .map(|commands| commands.notices())
        .unwrap_or_default();
    if wake && notice_receipt.is_none() {
        session_task.reinsert_gremlin(id, gremlin).await;
        if let Some(decision) = wake_decision {
            let _ = decision.send(WakeDecision::Empty);
        }
        return;
    }

    if let Some(decision) = wake_decision {
        let (release, released) = tokio::sync::oneshot::channel();
        match decision.send(WakeDecision::Admitted(release)) {
            Ok(()) => {
                let _ = released.await;
            }
            Err(returned_decision) => drop(returned_decision),
        }
    }

    // Admission follows wake release: stop never waits for an acknowledgment.
    let turn_cancel = CancelToken::new();
    let Some(producer) = registry
        .admit_chat_turn(id, persistent, turn_cancel.clone())
        .await
    else {
        if let Some(receipt) = notice_receipt {
            receipt.restore();
        }
        persistent.cancel();
        drop(gremlin);
        publish_unstarted_end(id, turn.as_deref());
        return;
    };

    // ── Prepare the gremlin for this turn ──────────────────────────────

    let trusted_section = crate::skills::build_system_prompt_section(&all_skills);
    let mut retained_content = Vec::new();
    let mut unresolved_skills = Vec::new();
    let mut dynamic_preamble = crate::executor::supervisor::chat_system_prompt::build_chat_preamble(
        &context,
        &trusted_section,
    );
    if !background_notices.is_empty() {
        if !dynamic_preamble.is_empty() {
            dynamic_preamble.push('\n');
        }
        dynamic_preamble.push_str(&background_notices);
    }
    if wake {
        text = dynamic_preamble.clone();
    }

    // A fresh per-turn child cancel token.
    let (done_tx, done_rx) = watch::channel(false);
    let done_tx = Arc::new(done_tx);
    let hard = Arc::new(AtomicBool::new(false));

    // Validate setup without creating an interactive execution target.
    let llm_client = ModelClient::from_uri(chat_model.clone());
    let backend = match &llm_client {
        Ok(client) => client.get_or_build_backend().map_err(|error| {
            log::warn!("chat turn {id}: failed to build backend: {error}");
            error
        }),
        Err(error) => Err(error.clone()),
    };
    gremlin.cancel_token = Some(turn_cancel.clone());

    // Announce the in-flight turn so cancel / stop / compact can find it.
    if !session_task
        .set_current_turn(CurrentTurn {
            id: id.to_string(),
            turn: turn.clone(),
            cancel: turn_cancel.clone(),
            done: done_rx.clone(),
            hard: hard.clone(),
        })
        .await
    {
        if let Some(receipt) = notice_receipt {
            receipt.restore();
        }
        registry
            .restore_chat_turn_cancel(id, &turn_cancel, persistent.clone())
            .await;
        persistent.cancel();
        drop(gremlin);
        drop(producer);
        publish_unstarted_end(id, turn.as_deref());
        return;
    }

    let corr_id = turn_corr(id, turn.as_deref());
    let mut runner = TurnRunner::new(TurnRunnerCfg {
        id: id.to_string(),
        turn,
        turn_cancel,
        persistent: persistent.clone(),
        registry: Arc::clone(registry),
        session_task: session_task.clone(),
        corr_id,
        done: done_tx,
        hard: hard.clone(),
        notice_receipt,
        producer,
    });

    if persistent.is_cancelled() || runner.turn_cancel.is_cancelled() {
        let checkpoint = gremlin.definition.clone_box();
        runner.stop_before_stage(gremlin, checkpoint).await;
        return;
    }

    // Refresh the reused gremlin's definition so a `/model`
    // change takes effect on the next turn rather than only after the chat
    // gremlin is recreated.
    match (llm_client, backend) {
        (Ok(_), Ok(_)) => {}
        (Err(error), _) => {
            let msg = format!("invalid chat model '{chat_model}': {error}");
            runner.abort(gremlin, &msg).await;
            return;
        }
        (Ok(_), Err(error)) => {
            let msg = format!("failed to build chat backend for '{chat_model}': {error}");
            runner.abort(gremlin, &msg).await;
            return;
        }
    };
    gremlin.definition.with_model(&chat_model);
    // Refresh per-turn fields: the chat gremlin is persistent and reused, so a
    // later turn's environment / project root must replace the earlier ones.
    gremlin.project_root = project_root;
    gremlin.env = env;
    gremlin.session_access =
        crate::clients::tools::runtime::SessionAccess::Session(Arc::clone(&all_skills));
    // Checkpoint before set_pending consumes a prior interruption notice.
    // Restore it if cancellation wins before stage execution, including after
    // next_stage has advanced the conversation artifact slot.
    let definition_checkpoint = gremlin.definition.clone_box();
    // The request supplies the complete task map, including current global
    // defaults. Do not merge defaults cached when this chat was created.
    gremlin.runtime_config.default_task_models = None;
    gremlin.runtime_config.limits = limits;
    gremlin.runtime_config.clear_scratchpad = clear_scratchpad;
    if !wake {
        let command_context = gremlin.command_context(Some(gremlin.env.clone()));
        for requested in &requested_skills {
            let Some(loaded) = crate::skills::find_skill(&all_skills, &requested.name, false)
            else {
                unresolved_skills.push(requested.name.as_str());
                continue;
            };
            let rendered = tokio::select! {
                biased;
                _ = persistent.cancelled() => None,
                _ = runner.turn_cancel.cancelled() => None,
                result = crate::clients::tools::render_skill(
                    &command_context, loaded, &requested.arguments, &gremlin.project_root, id,
                ) => Some(result),
            };
            match rendered {
                None => {
                    runner
                        .stop_before_stage(gremlin, definition_checkpoint)
                        .await;
                    return;
                }
                Some(Err(error)) => {
                    runner.abort(gremlin, &error).await;
                    return;
                }
                Some(Ok(text)) => {
                    retained_content.push(crate::clients::conversation::RetainedContent {
                        key: loaded.skill.name.clone(),
                        text,
                    })
                }
            }
        }
        if !retained_content.is_empty() {
            let bodies = retained_content
                .iter()
                .map(|item| item.text.as_str())
                .collect::<Vec<_>>()
                .join("\n\n");
            text = format!("{bodies}\n---\n{text}");
        }
        if !dynamic_preamble.is_empty() {
            text = format!("{dynamic_preamble}\n---\n{text}");
        }
    }
    // Queue this turn's prompt onto the ChatDefinition so `next_stage()` builds
    // the agent stage on demand.
    let definition = gremlin
        .definition
        .as_any_mut()
        .and_then(|a| a.downcast_mut::<ChatDefinition>())
        .expect("chat gremlin must carry a ChatDefinition");
    definition.set_pending_with_hooks(
        &text,
        &chat_model,
        &system_prompt,
        task_models,
        tool_hooks,
        retained_content,
    );
    // Keep the state.json `model` field in sync.
    gremlin.save_model_label(chat_model.to_string());
    // ── Drive the event loop ───────────────────────────────────────────

    if persistent.is_cancelled() || runner.turn_cancel.is_cancelled() {
        runner
            .stop_before_stage(gremlin, definition_checkpoint)
            .await;
        return;
    }
    // Build the stage (consumes the pending prompt).
    let stage = match gremlin.definition.next_stage().await {
        Ok(stage) => stage,
        Err(e) => {
            let msg = format!("definition error: {e}");
            runner.abort(gremlin, &msg).await;
            return;
        }
    };

    if persistent.is_cancelled() || runner.turn_cancel.is_cancelled() {
        runner
            .stop_before_stage(gremlin, definition_checkpoint)
            .await;
        return;
    }
    let client = if matches!(stage, crate::definition::ExecutorStage::Agent { .. }) {
        Some(
            gremlin
                .resolve_agent_client(&stage, gremlin.enclosing_model.as_ref())
                .await,
        )
    } else {
        None
    };
    let model = crate::executor::model_resolution::stage_event_model(client.as_ref());
    let invocation = StageInvocation::new_with_model(
        &gremlin,
        &stage_path(&[], stage.name()),
        &stage,
        runner.turn.as_deref(),
        model,
    );
    runner.bind_corr(invocation.corr_id());
    runner
        .write_event(EventKind::TurnStarted {
            stage_run_id: invocation.stage_run_id.clone(),
        })
        .await;

    // Invalidate the per-turn artifact so a stale `conversation/NNNN.json`
    // from an abandoned branch is not loaded by `run_agent`.
    if let Some(turn_num) = chat_conversation::chat_turn_from_stage_name(stage.name()) {
        chat_conversation::clear_chat_turn_artifact(gremlin.state.store_ref(), turn_num).await;
    }

    // Surface unresolved skill names as a non-fatal warning.
    if !unresolved_skills.is_empty() {
        let msg = format!("skill(s) not found: {}", unresolved_skills.join(", "));
        runner
            .write_event(EventKind::SystemWarning {
                message: msg,
                turn: runner.turn.clone(),
            })
            .await;
    }

    if persistent.is_cancelled() || runner.turn_cancel.is_cancelled() {
        drop(invocation);
        runner
            .stop_before_stage(gremlin, definition_checkpoint)
            .await;
        return;
    }
    runner.run(stage, gremlin, invocation, client).await;
}

/// Cancel the in-flight chat turn, or (for a permanent stop) the chat task.
///
/// The `mode` field selects the token to cancel. The soft/hard turn modes cancel
/// the in-flight turn's per-turn child token; `"hard"` (double Esc) additionally
/// marks the turn for discard, and a late hard cancel clears a lingering
/// interrupted flag on the parked gremlin. `"permanent"` cancels both the
/// in-flight child token (aborting the current turn instead of letting it drain)
/// and the persistent token (ending the task; later prompt sends fail).
///
/// Acknowledges with `ok`, except when this permanent stop fails to publish
/// terminal state: cancellation still completes, but the reply is an error.
pub(crate) async fn handle_cancel_chat(
    request: &Value,
    writer: &SharedWriter,
    session_task: &SessionTaskHandle,
    registry: &Arc<RunRegistry>,
) {
    let turn = request
        .get("turn")
        .and_then(|v| v.as_str())
        .map(String::from);
    let mode = request
        .get("mode")
        .and_then(|v| v.as_str())
        .unwrap_or("soft");

    // A permanent stop cancels both tokens: the in-flight turn's child token
    // (so the turn aborts now instead of draining to completion) and the
    // persistent token (so the task exits and later prompt sends fail).
    if mode == "permanent" {
        let mut response = ok_response(serde_json::json!({}));
        if let Some(handle) = session_task.take_chat_handle().await {
            let snapshot = session_task.get_current_turn().await;
            if snapshot.as_ref().is_some_and(|cur| cur.id == handle.id) {
                let _ = session_task.cancel_turn(Some(&handle.id)).await;
            }
            handle.cancel.cancel();
            let stopped = registry.stop_run(&handle.id).await;
            if let Some(StoppedRun::PublicationFailed { message, .. }) = stopped {
                response = error_response(&message);
            }
        }
        let _ = writer.write_json_line(&response).await;
        return;
    }

    let snapshot = session_task.get_current_turn().await;
    let matches = match &snapshot {
        Some(cur) => turn
            .as_deref()
            .is_none_or(|t| Some(t) == cur.turn.as_deref()),
        None => false,
    };
    if !matches {
        if mode == "hard" {
            // Clear any lingering interrupted flag from a prior soft cancel on
            // parked chat gremlins so the next "start typing" does not see a
            // stale interruption.
            let keys = session_task.get_chat_gremlin_keys().await;
            for id in keys {
                if let Some(mut gremlin) = session_task.take_gremlin(&id).await {
                    if let Some(chat) = gremlin
                        .definition
                        .as_any_mut()
                        .and_then(|a| a.downcast_mut::<ChatDefinition>())
                    {
                        chat.clear_interrupted();
                    }
                    let _ = session_task.reinsert_gremlin(&id, gremlin).await;
                }
            }
        }
        let _ = writer
            .write_json_line(&ok_response(serde_json::json!({})))
            .await;
        return;
    }
    let cur = snapshot.expect("matched turn is present");

    // Hard cancel: communicate the intent to the turn loop through the shared
    // atomic flag before signalling the cancel token.
    if mode == "hard" {
        session_task.set_turn_hard().await;
    }
    let _ = session_task.cancel_turn(Some(&cur.id)).await;

    let _ = writer
        .write_json_line(&ok_response(serde_json::json!({})))
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn emit_request(id: &str, request: &str, tokens: u64) {
        let usage = serde_json::from_value(serde_json::json!({
            "request_id": request, "provider": "test", "model": "test",
            "agent_id": "chat", "request_kind": "", "reported": true,
            "completed": true, "raw": {},
            "usage": {"prompt_tokens": tokens, "turns": 1}
        }))
        .unwrap();
        emit_corr_event(
            &CorrId::new()
                .with_run(id)
                .with_stage("chat")
                .with_stage_run_id(request)
                .with_turn(1),
            EventKind::ModelCallUsage { usage },
        );
    }

    #[tokio::test]
    async fn permanent_cancel_retires_run() {
        let _sandbox = crate::test_support::Sandbox::new();
        let tmp = tempfile::tempdir().unwrap();
        let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
        let gremlin = super::super::create_chat_gremlin(
            "chat-permanent-cancel",
            &model,
            "",
            tmp.path(),
            &Default::default(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let session = crate::executor::supervisor::session_task::spawn_session_task(
            tmp.path().to_path_buf(),
            "sess-permanent-cancel".into(),
            registry.clone(),
            None,
        );
        let handle = spawn_chat_gremlin(gremlin, registry.clone(), session.clone())
            .await
            .unwrap();
        let (_client, server) = tokio::net::UnixStream::pair().unwrap();
        let (_, write) = server.into_split();
        let writer = SharedWriter::new(write);

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            handle_cancel_chat(
                &serde_json::json!({"mode": "permanent"}),
                &writer,
                &session,
                &registry,
            ),
        )
        .await
        .unwrap();
        assert!(!registry.contains_run(&handle.id).await);
        assert!(session.get_chat_handle().await.is_none());
        session.teardown(true).await;
    }

    #[tokio::test]
    async fn redrive_preserves_accounting_and_bus_log_through_teardown() {
        let _sandbox = crate::test_support::Sandbox::new();
        let tmp = tempfile::TempDir::new().unwrap();
        let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
        let gremlin = super::super::create_chat_gremlin(
            "chat-redrive",
            &model,
            "",
            tmp.path(),
            &Default::default(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let session = crate::executor::supervisor::session_task::spawn_session_task(
            tmp.path().to_path_buf(),
            "sess-redrive".into(),
            registry.clone(),
            None,
        );
        let first = spawn_chat_gremlin(gremlin, registry.clone(), session.clone())
            .await
            .unwrap();
        let mut parked = session.take_gremlin(&first.id).await.unwrap();
        let store = parked.state.store_handle();
        let collector = parked.ensure_accounting().unwrap();
        emit_request(&first.id, "before-redrive", 7);
        parked.flush_accounting().await.unwrap();
        assert!(session.reinsert_gremlin(&first.id, parked).await);
        first.cancel.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !first.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let second = super::super::spawn_resumed_chat_gremlin(&first.id, &session, &registry)
            .await
            .unwrap();
        assert_eq!(second.id, first.id);
        assert!(!second.cancel.is_cancelled());
        let mut parked = session.take_gremlin(&second.id).await.unwrap();
        parked.ensure_accounting().unwrap();
        emit_request(&second.id, "after-redrive", 11);
        emit_corr_event(
            &CorrId::new().with_run(&second.id),
            EventKind::info("ordinary event after resume"),
        );
        assert!(session.reinsert_gremlin(&second.id, parked).await);
        session.teardown(true).await;
        // This must still succeed after stop closes the run log: all usage
        // queued before teardown must already have been durably committed.
        collector.flush().await.unwrap();
        assert!(second.cancel.is_cancelled());
        assert!(!registry.contains_run(&second.id).await);
        let bytes = store
            .read_stream(crate::executor::state::contracts::RUN_LOG_BLOB, 0..u64::MAX)
            .unwrap()
            .bytes;
        let records: Vec<crate::log_record::LogRecord> = bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        let mut requests: Vec<_> = records
            .iter()
            .filter_map(|record| match &record.event {
                EventKind::ModelCallUsage { usage } => Some(usage.request_id.as_str()),
                _ => None,
            })
            .collect();
        requests.sort_unstable();
        assert_eq!(requests, ["after-redrive", "before-redrive"]);
        assert_eq!(
            records
                .iter()
                .filter(|record| matches!(
                    &record.event,
                    EventKind::LogLine { line, .. } if line == "ordinary event after resume"
                ))
                .count(),
            1
        );
        let journal = crate::executor::state::usage_journal::NativeJournal::load(store.clone())
            .await
            .unwrap();
        let ledger = crate::executor::accounting::UsageLedger::new(journal.into_records());
        assert_eq!(ledger.revision(), 2);
        assert_eq!(
            ledger
                .totals(&[CorrId::new().with_run(&second.id)])
                .prompt_tokens,
            Some(18)
        );
        assert_eq!(
            store.read_field("token_usage").unwrap()["prompt_tokens"],
            18
        );
    }

    #[tokio::test]
    async fn redrive_does_not_resurrect_a_removed_parked_run() {
        let _sandbox = crate::test_support::Sandbox::new();
        let tmp = tempfile::tempdir().unwrap();
        let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
        let gremlin = super::super::create_chat_gremlin(
            "chat-removed-redrive",
            &model,
            "",
            tmp.path(),
            &Default::default(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let session = crate::executor::supervisor::session_task::spawn_session_task(
            tmp.path().to_path_buf(),
            "sess-removed-redrive".into(),
            registry.clone(),
            None,
        );
        let first = spawn_chat_gremlin(gremlin, registry.clone(), session.clone())
            .await
            .unwrap();
        registry.stop_run(&first.id).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !first.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!registry.contains_run(&first.id).await);
        // Stop removed the registry entry, but the session still has its
        // parked gremlin. Resuming that object must not create a new run.
        assert!(
            super::super::spawn_resumed_chat_gremlin(&first.id, &session, &registry)
                .await
                .is_none()
        );
        assert!(!registry.contains_run(&first.id).await);
        assert!(session.take_gremlin(&first.id).await.is_none());
        session.teardown(true).await;
    }

    #[tokio::test]
    async fn spawn_clears_stale_active_invocations_without_a_turn() {
        let _sandbox = crate::test_support::Sandbox::new();
        let tmp = tempfile::TempDir::new().unwrap();
        let model = crate::model_uri::ModelURI::parse("openai/echo").unwrap();
        let gremlin = super::super::create_chat_gremlin(
            "chat-stale-invocations",
            &model,
            "",
            tmp.path(),
            &Default::default(),
            std::sync::Arc::new(crate::config::Config::default()),
        )
        .unwrap();
        let store = gremlin.state.store_handle();
        {
            let store = gremlin.state.store_ref();
            let checkpoint = store.read_checkpoint().expect("read fixture checkpoint");
            let mut candidate = checkpoint
                .decode_object()
                .expect("decode fixture checkpoint");
            candidate.insert(
                ACTIVE_INVOCATIONS.into(),
                serde_json::json!({"stale-execution": {
                    "stage": "chat-0001",
                    "stage_type": "agent",
                }}),
            );
            let bytes = serde_json::to_vec(&candidate).expect("serialize fixture checkpoint");
            assert_eq!(
                store
                    .replace_checkpoint(checkpoint.version(), &bytes)
                    .expect("replace fixture checkpoint"),
                crate::executor::state::contracts::CheckpointWrite::Applied
            );
        }
        assert_eq!(
            store.read_field(ACTIVE_INVOCATIONS),
            Some(serde_json::json!({
                "stale-execution": {
                    "stage": "chat-0001",
                    "stage_type": "agent",
                }
            }))
        );

        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown_tx));
        let session = crate::executor::supervisor::session_task::spawn_session_task(
            tmp.path().to_path_buf(),
            "sess-stale-invocations".into(),
            registry.clone(),
            None,
        );
        let handle = spawn_chat_gremlin(gremlin, registry.clone(), session.clone())
            .await
            .unwrap();

        assert!(store.read_field(ACTIVE_INVOCATIONS).is_none());
        assert!(registry.contains_run(&handle.id).await);
        assert!(session.get_current_turn().await.is_none());
        let mut parked = session.take_gremlin(&handle.id).await.unwrap();
        assert_eq!(
            parked
                .definition
                .as_any_mut()
                .unwrap()
                .downcast_mut::<ChatDefinition>()
                .unwrap()
                .turn_count(),
            0
        );
        assert!(session.reinsert_gremlin(&handle.id, parked).await);
        session.teardown(true).await;
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn requested_skill_accompanies_one_message_and_stays_retained() {
        use crate::clients::agent::scripted::{named_mock, reply_turn, ScriptedBackend};
        use crate::executor::supervisor::{
            chat::handle_chat, rpc::ReplyWriter, session_task::spawn_session_task,
        };
        use rig_core::completion::{message::UserContent, Message};
        use serde_json::json;
        use tokio::io::{AsyncBufReadExt, BufReader};

        let suffix = crate::executor::state::token_hex(8);
        let spec = format!("openai/skill-message-{suffix}");
        let sandbox =
            crate::test_support::Sandbox::with_config(Some(&format!("tui-model: {spec}\n")));
        let directory = sandbox.join(".gremlins/skills/review");
        std::fs::create_dir_all(&directory).unwrap();
        const BODY: &str = "Inspect every public interface before proposing a change: $ARGUMENTS";
        const FIRST_ARGUMENTS: &str = "first interface";
        const REPLACEMENT_ARGUMENTS: &str = "replacement interface";
        std::fs::write(
            directory.join("SKILL.md"),
            format!("---\nname: review\ndescription: Review interfaces\n---\n{BODY}\n!`printf 'skill-command-output'`\n"),
        )
        .unwrap();
        let failing_directory = sandbox.join(".gremlins/skills/failing");
        std::fs::create_dir_all(&failing_directory).unwrap();
        std::fs::write(
            failing_directory.join("SKILL.md"),
            "---\nname: failing\ndescription: Fail deliberately\n---\n!`printf 'skill-command-failed'; exit 7`\n",
        )
        .unwrap();
        let script = named_mock(
            "skill-message",
            [
                reply_turn("First answer", "done"),
                reply_turn("Second answer", "done"),
                reply_turn("Replacement skill answer", "done"),
                reply_turn("Recovery answer", "done"),
            ],
        );
        crate::clients::client::install_test_backend(
            &crate::model_uri::ModelURI::parse(&spec)
                .unwrap()
                .to_string(),
            Arc::new(ScriptedBackend(script.clone())),
        );
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let session = spawn_session_task(
            sandbox.join("sessions"),
            format!("sess-{suffix}"),
            registry.clone(),
            None,
        );
        let (server, client) = tokio::net::UnixStream::pair().unwrap();
        let (_, output) = server.into_split();
        let writer = ReplyWriter::new(output);
        let mut replies = BufReader::new(client).lines();
        // A malformed list is rejected atomically, before a valid prefix can
        // start a turn or execute its skill command.
        for (skills, field) in [
            (
                json!([{"name": "review", "arguments": ""}, {"name": "review", "arguments": 42}]),
                "skills[1]",
            ),
            (
                json!([{"name": "review", "arguments": ""}, ["review", "raw arguments"]]),
                "skills[1]",
            ),
            (json!({"name": "review"}), "skills"),
        ] {
            handle_chat(
                &json!({"text": "Do not admit", "project_root": sandbox.path(), "skills": skills}),
                &writer,
                &registry,
                &session,
            )
            .await;
            let reply: serde_json::Value =
                serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(reply["type"], "error", "{reply}");
            assert!(reply.to_string().contains(field), "{reply}");
            assert!(script.requests().is_empty());
            assert!(session.is_idle_for_chat().await);
        }
        let mut id = String::new();
        for (index, skills) in [
            vec![json!({"name": "review", "arguments": FIRST_ARGUMENTS})],
            vec![],
            vec![json!({"name": "review", "arguments": REPLACEMENT_ARGUMENTS})],
        ]
        .into_iter()
        .enumerate()
        {
            handle_chat(&json!({"text": format!("Operator message {index}"), "turn": format!("turn-{index}"), "project_root": sandbox.path(), "skills": skills}), &writer, &registry, &session).await;
            let reply: serde_json::Value =
                serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(reply["type"], "ok", "{reply}");
            id = reply["chat_run_id"].as_str().unwrap().to_owned();
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while script.requests().len() <= index || !session.is_idle_for_chat().await {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("chat turn must finish");
        }
        use crate::events::{subscribe_run, Recv};
        let (_subscription, mut events) = subscribe_run(&id);
        handle_chat(
            &json!({"text": "Failed operator message", "turn": "failed-turn", "project_root": sandbox.path(), "skills": [{"name": "failing", "arguments": ""}]}),
            &writer, &registry, &session,
        ).await;
        let reply: serde_json::Value =
            serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply["type"], "ok", "{reply}");
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let Recv::Event(event) = events.recv().await else {
                    panic!("event stream closed")
                };
                if let EventKind::Error { message, .. } = event.into_kind() {
                    assert!(message.contains("skill-command-failed"), "{message}");
                    break;
                }
            }
        })
        .await
        .expect("failing skill must end the turn with an error");
        assert!(session.is_idle_for_chat().await);
        assert_eq!(script.requests().len(), 3);
        handle_chat(
            &json!({"text": "Operator message after failure", "turn": "recovery-turn", "project_root": sandbox.path()}),
            &writer, &registry, &session,
        ).await;
        let reply: serde_json::Value =
            serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply["type"], "ok", "{reply}");
        assert_eq!(reply["chat_run_id"], id);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while script.requests().len() != 4 || !session.is_idle_for_chat().await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("chat must recover after a failed skill");
        let gremlin = session.take_gremlin(&id).await.unwrap();
        let (messages, _, retained) =
            chat_conversation::read_chat_conversation_with_context(gremlin.state.store_ref(), None)
                .await;
        let operator_messages: Vec<_> = messages
            .iter()
            .filter_map(|message| {
                let Message::User { content } = message else {
                    return None;
                };
                let text = content
                    .iter()
                    .filter_map(|part| match part {
                        UserContent::Text(text) => Some(text.text.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                text.contains("Operator message").then_some(text)
            })
            .collect();
        let saved_history = serde_json::to_string(&messages).unwrap();
        assert!(!saved_history.contains("Failed operator message"));
        assert!(!saved_history.contains("skill-command-failed"));
        assert_eq!(operator_messages.len(), 4);
        let (preamble, remainder) = operator_messages[0].split_once("\n---\n").unwrap();
        let (body, operator) = remainder.rsplit_once("\n---\n").unwrap();
        assert!(!preamble.contains(BODY));
        assert!(preamble.contains("Available skills"));
        assert!(body.contains(&BODY.replace("$ARGUMENTS", FIRST_ARGUMENTS)));
        assert!(!body.contains("$ARGUMENTS"));
        assert!(body.contains("skill-command-output"));
        assert!(!body.contains("!`printf"));
        assert_eq!(operator, "Operator message 0");
        assert!(!operator_messages[1].contains(&BODY.replace("$ARGUMENTS", FIRST_ARGUMENTS)));
        assert!(!operator_messages[1].contains("skill-command-output"));
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].key, "review");
        let (_, remainder) = operator_messages[2].split_once("\n---\n").unwrap();
        let (replacement_body, operator) = remainder.rsplit_once("\n---\n").unwrap();
        assert_eq!(operator, "Operator message 2");
        assert!(replacement_body.contains(&BODY.replace("$ARGUMENTS", REPLACEMENT_ARGUMENTS)));
        assert!(!replacement_body.contains(FIRST_ARGUMENTS));
        assert!(replacement_body.contains("skill-command-output"));
        assert_eq!(retained[0].text, replacement_body);
        session.reinsert_gremlin(&id, gremlin).await;
        session.teardown(true).await;
    }

    #[tokio::test]
    async fn cancelling_requested_skill_reaps_waiting_command() {
        use crate::clients::agent::scripted::{named_mock, ScriptedBackend};
        use crate::events::{subscribe_run, Recv};
        use crate::executor::supervisor::{
            chat::handle_chat, rpc::ReplyWriter, session_task::spawn_session_task,
        };
        use serde_json::json;
        use tokio::io::{AsyncBufReadExt, BufReader};

        let suffix = crate::executor::state::token_hex(8);
        let spec = format!("openai/skill-cancel-{suffix}");
        let sandbox =
            crate::test_support::Sandbox::with_config(Some(&format!("tui-model: {spec}\n")));
        let directory = sandbox.join(".gremlins/skills/waiting");
        std::fs::create_dir_all(&directory).unwrap();
        let fifo = sandbox.join("skill-ready");
        let fifo_c = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) }, 0);
        std::fs::write(
            directory.join("SKILL.md"),
            format!("---\nname: waiting\ndescription: Wait for cancellation\n---\n!`printf '%s\\n' $$ > '{}'; exec sleep 300`\n", fifo.display()),
        ).unwrap();
        let ready = tokio::task::spawn_blocking(move || {
            use std::io::BufRead;
            use std::os::fd::AsRawFd;
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(fifo)
                .unwrap();
            let mut poll = libc::pollfd {
                fd: file.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            assert_eq!(
                unsafe { libc::poll(&mut poll, 1, 9000) },
                1,
                "skill readiness timed out"
            );
            let mut line = String::new();
            std::io::BufReader::new(file).read_line(&mut line).unwrap();
            line.trim().parse::<libc::pid_t>().unwrap()
        });
        let script = named_mock("skill-cancel", []);
        crate::clients::client::install_test_backend(
            &crate::model_uri::ModelURI::parse(&spec)
                .unwrap()
                .to_string(),
            Arc::new(ScriptedBackend(script.clone())),
        );
        let (shutdown, _) = watch::channel(false);
        let registry = Arc::new(RunRegistry::new(shutdown));
        let session = spawn_session_task(
            sandbox.join("sessions"),
            format!("sess-{suffix}"),
            registry.clone(),
            None,
        );
        let (server, client) = tokio::net::UnixStream::pair().unwrap();
        let (_, output) = server.into_split();
        let writer = ReplyWriter::new(output);
        let mut replies = BufReader::new(client).lines();
        handle_chat(
            &json!({"text": "Cancelled operator message", "turn": "waiting-turn", "project_root": sandbox.path(), "skills": [{"name": "waiting", "arguments": ""}]}),
            &writer, &registry, &session,
        ).await;
        let reply: serde_json::Value =
            serde_json::from_str(&replies.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply["type"], "ok", "{reply}");
        let id = reply["chat_run_id"].as_str().unwrap();
        let (_subscription, mut events) = subscribe_run(id);
        let pid = tokio::time::timeout(std::time::Duration::from_secs(10), ready)
            .await
            .expect("skill command must signal readiness")
            .unwrap();
        assert_eq!(
            unsafe { libc::kill(pid, 0) },
            0,
            "command must be running before cancellation"
        );
        assert!(session.cancel_turn(Some(id)).await.is_some());
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let Recv::Event(event) = events.recv().await else {
                    panic!("event stream closed")
                };
                if let EventKind::Ended { reason } = event.into_kind() {
                    assert_eq!(reason, "interrupted");
                    break;
                }
            }
            while unsafe { libc::kill(pid, 0) } == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancellation must finish the turn and reap its command");
        assert_eq!(
            unsafe { libc::kill(pid, 0) },
            -1,
            "cancelled command must be gone"
        );
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
        assert!(script.requests().is_empty());
        assert!(session.is_idle_for_chat().await);
        let gremlin = session.take_gremlin(id).await.unwrap();
        let (messages, _, retained) =
            chat_conversation::read_chat_conversation_with_context(gremlin.state.store_ref(), None)
                .await;
        assert!(!serde_json::to_string(&messages)
            .unwrap()
            .contains("Cancelled operator message"));
        assert!(retained.is_empty());
        session.reinsert_gremlin(id, gremlin).await;
        session.teardown(true).await;
    }
}
