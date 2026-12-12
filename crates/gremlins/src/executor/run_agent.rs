//! Agent stage runner.
//!
//! [`run_agent`] drives a single agent stage: it resolves the client and task
//! models, prepares the agent, runs the client, records token usage, persists
//! chat conversation turns, and commits the produced artifacts.
//!
//! Persisted chat turns and compaction storage live in `chat_conversation`.

use std::collections::HashMap;
use std::path::PathBuf;

use crate::artifacts::resolve::collect_checkout_keys;
use crate::clients::agent::done_assess::DoneAssessment;
use crate::clients::backend::{ClientError, RunParams};
use crate::clients::client::ModelURI;
#[cfg(test)]
use crate::clients::compaction::ResolvedRequestContext;
use crate::config;
use crate::definition::ExecutorStage;
use crate::events::{emit_corr_event, EventContext, EventKind, EventRoute, Subscriber};
use crate::executor::agent_runner::{
    agent_commit_err, agent_prepare_err, commit_agent, prepare_agent,
};
#[cfg(test)]
use crate::executor::chat_conversation::read_chat_conversation_with_context;
use crate::executor::chat_conversation::{
    chat_turn_from_stage_name, conversation_uri, messages_from_conversation,
    persist_chat_conversation_turn, persist_chat_conversation_turn_with_context,
    persist_compacted_conversation_with_context,
};
use crate::executor::gremlin::Gremlin;
use crate::executor::state::{Checkout, Collision};
use crate::executor::{stage_failed, RunError};
use crate::task_kind::TaskKind;
use indexmap::IndexMap;
use rig_core::completion::Message;

async fn run_with_usage_subscriber<T>(
    run: impl std::future::Future<Output = T>,
    subscription: Subscriber<EventKind>,
    usage_subscriber: impl std::future::Future<Output = ()>,
) -> T {
    // Keep accounting scoped to the run: abort drops the subscriber, while
    // normal completion drains queued usage before returning.
    let (result, ()) = tokio::join!(
        async move {
            let result = run.await;
            drop(subscription);
            result
        },
        usage_subscriber,
    );
    result
}

// ---------------------------------------------------------------------------
// Agent
// ---------------------------------------------------------------------------

fn usage_baseline_from_state(
    value: Option<&serde_json::Value>,
) -> crate::clients::protocol::UsageStats {
    let counter = |key: &str| value.and_then(|v| v.get(key)).and_then(|v| v.as_u64());
    crate::clients::protocol::UsageStats {
        prompt_tokens: counter("prompt_tokens"),
        completion_tokens: counter("completion_tokens"),
        cached_input_tokens: counter("cached_input_tokens"),
        cache_creation_input_tokens: counter("cache_creation_input_tokens"),
        reasoning_tokens: counter("reasoning_tokens"),
        turns: counter("turns").unwrap_or(0) as usize,
    }
}

fn chat_done_usage(
    baseline: Option<&crate::clients::protocol::UsageStats>,
    local: Option<&crate::clients::protocol::UsageStats>,
) -> Option<crate::clients::protocol::UsageStats> {
    use crate::clients::protocol::{add_opt, UsageStats};
    match (baseline, local) {
        (None, usage) | (usage, None) => usage.cloned(),
        (Some(base), Some(local)) => Some(UsageStats {
            turns: base.turns + local.turns,
            prompt_tokens: add_opt(base.prompt_tokens, local.prompt_tokens),
            completion_tokens: add_opt(base.completion_tokens, local.completion_tokens),
            cached_input_tokens: add_opt(base.cached_input_tokens, local.cached_input_tokens),
            cache_creation_input_tokens: add_opt(
                base.cache_creation_input_tokens,
                local.cache_creation_input_tokens,
            ),
            reasoning_tokens: add_opt(base.reasoning_tokens, local.reasoning_tokens),
        }),
    }
}

/// Move persisted pre-rename balances together, before consulting the native journal.
/// Removing the old keys makes this a one-time migration; new keys always win.
fn migrate_session_chat_usage(gremlin: &Gremlin) {
    let mut fields = serde_json::Map::new();
    let mut delete = Vec::new();
    for suffix in ["starting_usage", "cmd_usage", "outer_usage"] {
        let old = format!("home_{suffix}");
        let new = format!("session_chat_{suffix}");
        if let Some(value) = gremlin.state.read_field(&old) {
            if gremlin.state.read_field(&new).is_none() {
                fields.insert(new, value);
            }
            delete.push(old);
        }
    }
    if !delete.is_empty() {
        gremlin.state.patch(&delete, &fields);
    }
}

fn session_chat_starting_usage(gremlin: &Gremlin) -> crate::clients::protocol::UsageStats {
    migrate_session_chat_usage(gremlin);
    if let Some(value) = gremlin.state.read_field("session_chat_starting_usage") {
        return usage_baseline_from_state(Some(&value));
    }
    // Recovery can create a baseline-only checkpoint before the first native call.
    let store = gremlin.state.store_ref();
    let legacy_only = !store.exists(crate::executor::state::USAGE_CHECKPOINT)
        || store
            .open(
                crate::executor::state::USAGE_CHECKPOINT,
                crate::executor::state::BlobMode::Read,
            )
            .ok()
            .and_then(|blob| serde_json::from_reader::<_, serde_json::Value>(blob).ok())
            .and_then(|journal| journal.get("records")?.as_array().map(Vec::is_empty))
            .unwrap_or(false);
    let legacy = legacy_only
        .then(|| {
            gremlin
                .state
                .read_field("session_chat_outer_usage")
                .or_else(|| gremlin.state.read_field("token_usage"))
        })
        .flatten();
    let usage = usage_baseline_from_state(legacy.as_ref());
    gremlin.state.patch(
        &[],
        serde_json::json!({"session_chat_starting_usage": usage})
            .as_object()
            .unwrap(),
    );
    usage
}

/// Starting balance and command usage are separate from the corrected native ledger.
fn session_chat_native_usage(
    gremlin: &Gremlin,
) -> Result<crate::clients::protocol::UsageStats, RunError> {
    let starting = session_chat_starting_usage(gremlin);
    let command =
        usage_baseline_from_state(gremlin.state.read_field("session_chat_cmd_usage").as_ref());
    let native = gremlin
        .state
        .store_ref()
        .outer_conversational_usage(gremlin.id.as_str())
        .map_err(|error| RunError::Message(format!("session_chat usage journal: {error}")))?;
    let baseline = chat_done_usage(Some(&starting), Some(&command));
    Ok(chat_done_usage(baseline.as_ref(), Some(&native)).unwrap())
}

fn advance_session_chat_cmd_usage(gremlin: &Gremlin, local: &crate::clients::protocol::UsageStats) {
    let previous =
        usage_baseline_from_state(gremlin.state.read_field("session_chat_cmd_usage").as_ref());
    let usage = chat_done_usage(Some(&previous), Some(local)).unwrap();
    gremlin.state.patch(
        &[],
        serde_json::json!({"session_chat_cmd_usage": usage})
            .as_object()
            .unwrap(),
    );
}

struct CommandUsageBackend<'a> {
    provider: &'a str,
    model: &'a str,
    agent_name: &'a str,
}

fn publish_cmd_aggregate(
    result: &Result<crate::clients::protocol::CompletedRun, ClientError>,
    partial_usage: &std::sync::Mutex<Option<crate::clients::protocol::UsageStats>>,
    gremlin: &Gremlin,
    corr_id: &crate::events::CorrId,
    backend: CommandUsageBackend<'_>,
    is_chat: bool,
) {
    let (usage, cost_usd) = match result {
        Ok(completed) => (completed.token_usage.clone(), completed.cost_usd),
        Err(_) => (partial_usage.lock().unwrap().take(), None),
    };
    if let Some(usage) = usage.as_ref().filter(|_| is_chat) {
        advance_session_chat_cmd_usage(gremlin, usage);
    }
    if let Some(usage) = crate::events::ModelCallUsage::stage_aggregate(
        corr_id.stage_run_id().unwrap_or("unknown"),
        backend.provider,
        backend.model,
        backend.agent_name,
        result.is_ok(),
        &usage.unwrap_or_default(),
        cost_usd,
    ) {
        emit_corr_event(corr_id, EventKind::ReportedAggregate { usage });
    }
}

/// Merge task-model layers into a kind-keyed map.
pub(crate) fn resolve_task_models(
    global: Option<&IndexMap<String, String>>,
    enclosing: Option<&IndexMap<String, String>>,
    stage: Option<&IndexMap<String, String>>,
) -> Result<HashMap<TaskKind, String>, config::ConfigError> {
    let effective = config::merge_task_models_runtime(global, enclosing, stage);
    config::parse_task_models_map(effective.as_ref())
}

pub(crate) async fn run_agent(
    node: &ExecutorStage,
    gremlin: &mut Gremlin,
    invocation: &crate::executor::stage_boundary::StageInvocation,
    scope: &str,
    stage_usage_path: &str,
    enclosing_model: Option<&ModelURI>,
    enclosing_task_models: Option<&IndexMap<String, String>>,
) -> Result<(), RunError> {
    let ExecutorStage::Agent {
        stage: agent,
        model: _stage_model,
        task_models: stage_task_models,
    } = node
    else {
        unreachable!("run_agent is only called for agent stages")
    };

    // Chat turns publish their stage run identity before TurnStarted. If setup
    // fails before we take that prepared session, revoke it rather than leaving
    // the announced execution live. Pipeline sessions are not published yet.
    let is_chat = gremlin.state.read_str("kind") == "chat";

    let task_models_by_kind =
        if let Some(selection) = &gremlin.runtime_config.resolved_model_selection {
            // Replacement maps are complete, not another layer over old pins.
            resolve_task_models(selection.task_models.as_ref(), None, None)
        } else {
            resolve_task_models(
                gremlin.runtime_config.default_task_models.as_ref(),
                enclosing_task_models,
                stage_task_models.as_ref(),
            )
        };
    let task_models_by_kind = match task_models_by_kind {
        Ok(models) => models,
        Err(error) => {
            if is_chat {
                gremlin.discard_prepared_interactive_session();
            }
            return Err(stage_failed(&agent.name, error));
        }
    };

    let client = match gremlin.resolve_client(node, enclosing_model) {
        Ok(client) => client,
        Err(error) => {
            if is_chat {
                gremlin.discard_prepared_interactive_session();
            }
            return Err(error);
        }
    };
    // Resolve the actual backend before preparing a session. Lookup failures
    // are real stage failures; don't silently publish a command-disabled
    // session and then retry backend selection inside Client::run.
    let backend = match client.get_or_build_backend() {
        Ok(backend) => backend,
        Err(error) => {
            if is_chat {
                gremlin.discard_prepared_interactive_session();
            }
            return Err(stage_failed(&agent.name, error));
        }
    };
    let accepts_commands = backend.accepts_commands();
    // Input and output share the actual invocation identity.
    let session =
        gremlin.next_pipeline_interactive_session(&invocation.stage_run_id, accepts_commands);
    let mut interactive = match session {
        Ok(session) => session,
        Err(error) => return Err(stage_failed(&agent.name, error)),
    };
    interactive.bind_input(
        &gremlin.execution_inputs,
        invocation.input_identity(),
        accepts_commands,
        gremlin.cancel_token.as_deref(),
    );
    let corr_id = invocation.corr_id();
    let framework_subs = gremlin.framework_subs(&agent.name);
    let _attempt = gremlin.state.read_str("attempt");
    let loop_iter = gremlin.loop_iter.clone();

    let checkout_keys = collect_checkout_keys(
        gremlin.state.store_ref(),
        &agent.interpolation_map,
        &agent.outputs_map,
        &agent.options,
        &loop_iter,
        &framework_subs,
    )
    .await
    .map_err(|error| RunError::artifact_resolution(error, &agent.name))?;

    let Checkout {
        store: local_registry,
        artifact_dir,
    } = gremlin
        .state
        .checkout_registry(&checkout_keys)
        .await
        .map_err(|error| stage_failed(&agent.name, error))?;

    let mut prepared = prepare_agent(
        agent,
        gremlin.state.store_ref(),
        local_registry.as_ref(),
        &loop_iter,
        &framework_subs,
    )
    .await
    .map_err(|e| agent_prepare_err(e, &agent.name))?;

    prepared.cwd = gremlin.cwd().to_string_lossy().into_owned();
    prepared.artifact_dir = artifact_dir.to_string_lossy().into_owned();

    // Ensure the checkout artifact directory exists so the agent's
    // local state store can create files under it.
    std::fs::create_dir_all(&artifact_dir)?;

    let system_prompt = prepared.system_prompt();

    let stage_env = gremlin.env.clone();

    let task_model_factory: crate::clients::agent::task::TaskModelFactory =
        std::sync::Arc::new(|spec: &str| {
            let spec = spec.to_string();
            Box::pin(async move { crate::clients::client::resolve_model(&spec).await })
        });
    let task_models = if gremlin.runtime_config.resolved_model_selection.is_some() {
        Some(
            crate::clients::agent::task::TaskModelSelector::from_overrides(
                task_models_by_kind,
                task_model_factory,
            )
            .with_fallback_spec(client.to_string()),
        )
    } else {
        crate::clients::agent::task::build_task_selector(task_model_factory, &task_models_by_kind)
    };

    let chat_turn: Option<usize> = chat_turn_from_stage_name(&agent.name);

    // Messages from turns before the current one — the canonical baseline
    // used for diff computation on rollback.
    let mut canonical_prefix: Vec<Message> = Vec::new();
    let verbatim_history = if is_chat {
        let Some(current_turn) = chat_turn else {
            return Err(RunError::Message(format!(
                "chat stage name '{}' does not contain a valid turn number",
                agent.name
            )));
        };

        // Load baseline: turns 1..current_turn-1.
        for t in 1..current_turn {
            let uri = conversation_uri(t);
            let json = gremlin.state.content(&uri, None).await.map_err(|e| {
                RunError::Message(format!("failed to read conversation artifact {uri}: {e}"))
            })?;
            let msgs = messages_from_conversation(&json).map_err(|e| {
                RunError::Message(format!("conversation artifact {uri} unparseable: {e}"))
            })?;
            canonical_prefix.extend(msgs);
        }

        let mut all_msgs = canonical_prefix.clone();

        // Recover partial messages from a prior attempt (soft-interrupt).
        let cur_uri = conversation_uri(current_turn);
        match gremlin.state.content(&cur_uri, None).await {
            Ok(json) => all_msgs.extend(messages_from_conversation(&json).map_err(|e| {
                RunError::Message(format!(
                    "current-turn conversation artifact {cur_uri} unparseable: {e}"
                ))
            })?),
            Err(e)
                if e.downcast_ref::<crate::executor::state::MissingArtifact>()
                    .is_some() => {}
            Err(e) => {
                return Err(RunError::Message(format!(
                    "failed to read current-turn conversation artifact {cur_uri}: {e}"
                )));
            }
        }

        (!all_msgs.is_empty()).then_some(all_msgs)
    } else {
        None
    };

    let mut conv = crate::conversation::standard::StandardConversation::new(
        "",
        false,
        verbatim_history,
        Some(backend),
    );
    if is_chat {
        if let Some(chat) = gremlin
            .definition
            .as_any_mut()
            .and_then(|definition| definition.downcast_mut::<crate::definition::ChatDefinition>())
        {
            conv = conv.with_prompt_cache_key(chat.prompt_cache_key());
        }
    }
    // Let the request environment override the compaction threshold
    // so the TUI chat gremlin can pin it to u64::MAX without changing
    // the daemon's process-wide environment (which would affect
    // headless pipeline runs as well).
    if let Some(t) = stage_env
        .get("GREMLINS_COMPACTION_THRESHOLD_TOKENS")
        .and_then(|v| v.parse().ok())
    {
        conv.set_compaction_threshold_tokens(t);
    }

    // Track live usage even when a stage fails before returning its totals.
    let stage_usage: std::sync::Arc<
        std::sync::Mutex<Option<crate::clients::protocol::UsageStats>>,
    > = std::sync::Arc::new(std::sync::Mutex::new(None));
    let (usage_subscription, usage_subscriber) = {
        use crate::events::{subscribe_run, Recv};
        let (subscription, mut rx) = subscribe_run(gremlin.id.as_str());
        let usage_run_id = gremlin.id.to_string();
        let usage_snap = stage_usage.clone();
        let usage_subscriber = async move {
            loop {
                match rx.recv().await {
                    Recv::Event(dispatch) => match dispatch.kind() {
                        EventKind::TokenUsage { usage, .. }
                            if dispatch.corr_id().run() == Some(usage_run_id.as_str()) =>
                        {
                            *usage_snap.lock().unwrap() = Some(usage.clone());
                        }
                        _ => {}
                    },
                    Recv::Lagged(_) => continue,
                    Recv::Closed => break,
                }
            }
        };
        (subscription, usage_subscriber)
    };
    let prepopulated_conversation: Box<dyn crate::clients::conversation::Conversation> =
        Box::new(conv);

    let required_outputs = prepared.required_outputs();
    let mut done_check = agent.done_check.clone();
    let mut artifact_check = None;
    let is_dsl = agent
        .options
        .get(crate::stage_spec::constants::DSL_STAGE_KEY)
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if is_dsl {
        if let Some(command) = prepared.done_check.clone() {
            done_check = Some(crate::executor::dsl_done::dsl_done_check(
                crate::executor::dsl_done::DslDoneParams {
                    env: done_check_env(&gremlin.env, &command),
                    command: command.source,
                },
            ));
        }
        // Standalone runs have no supervisor to serve the CLI query. Leave
        // `artifact` unset so Done checks the resolved checkout paths instead.
        if let (false, Some(registry)) = (
            required_outputs.is_empty(),
            gremlin.runtime_config.registry.clone(),
        ) {
            let scope_outputs = prepared
                .output_uris
                .iter()
                .filter_map(|(key, uri, _)| {
                    prepared
                        .output_paths
                        .get(key)
                        .map(|p| (uri.clone(), PathBuf::from(p)))
                })
                .collect();
            artifact_check = Some(crate::executor::dsl_done::dsl_artifact_check(
                crate::executor::dsl_done::ArtifactParams {
                    run_id: gremlin.id.to_string(),
                    pending_scopes: registry.pending_scopes(),
                    env: gremlin.env.clone(),
                    checkout_root: artifact_dir.canonicalize()?,
                    scope_outputs,
                    required_uris: required_outputs.iter().map(|o| o.uri.clone()).collect(),
                },
            ));
        }
    }
    let done_assessment =
        (!required_outputs.is_empty() || done_check.is_some()).then(|| DoneAssessment {
            outputs: required_outputs,
            check: done_check,
            artifact: artifact_check,
        });

    let is_native = client.provider() != "cmd";
    let usage_baseline = if is_chat {
        Some(session_chat_native_usage(gremlin)?)
    } else {
        None
    };
    let accounting = crate::executor::accounting::AccountingCollector::start(
        gremlin.id.as_str(),
        gremlin.state.store_handle(),
    )
    .map_err(|error| stage_failed(&agent.name, error))?;
    if !is_native {
        if let Some(stage_run_id) = corr_id.stage_run_id() {
            let stage_path = super::stage_boundary::stage_key(
                if stage_usage_path.is_empty() {
                    scope
                } else {
                    stage_usage_path
                },
                &agent.name,
            );
            accounting.register_aggregate_stage_path(stage_run_id, stage_path);
        }
    }
    let params = RunParams {
        defer_done: is_chat || is_native,
        output_corr_id: corr_id.clone(),
        usage_baseline: usage_baseline.clone(),
        prompt: prepared.user_prompt(),
        label: prepared.name.clone(),
        model: if gremlin.runtime_config.resolved_model_selection.is_some() {
            Some(client.model().to_string())
        } else {
            prepared
                .model
                .clone()
                .or_else(|| Some(client.model().to_string()))
        },
        on_timeout_prompt: None,
        max_retries: 3,
        cwd: Some(gremlin.cwd()),
        artifact_dir: Some(artifact_dir.clone()),
        idle_timeout: None,
        extra_env: Some(stage_env),
        expected_artifact_paths: Vec::new(),
        done: done_assessment,
        system_prompt: Some(system_prompt),
        gremlin_id: Some(gremlin.id.to_string()),
        base_env: Some(gremlin.env.clone()),
        allow_all: prepared.allow_all,
        task_models,
        cancel_token: gremlin.cancel_token.clone(),
        prepopulated_conversation,
        discovered_skills: gremlin.discovered_skills.clone(),
        extra_sandbox_roots: gremlin.extra_sandbox_roots.clone(),
        path_context: {
            let mut path_context = crate::clients::path_context::PathContext::new(&prepared.prompt);
            let cwd = prepared.cwd.clone();
            tokio::task::spawn_blocking(move || {
                path_context.resolve(std::path::Path::new(&cwd));
                path_context
            })
            .await
            .unwrap_or_default()
        },
    };

    let effective_model = params
        .model
        .clone()
        .unwrap_or_else(|| client.model().to_string());
    let route = EventRoute::new(
        corr_id.clone(),
        EventContext {
            model: Some(effective_model.clone()),
            task_kind: None,
        },
    );
    route.emit(EventKind::info("agent: preparing"));

    log::debug!(
        "agent stage '{}' (gremlin={}): invoking client.run (model={})",
        prepared.name,
        gremlin.id.as_str(),
        params.model.as_deref().unwrap_or("default")
    );

    let result = async {
        let run_result = run_with_usage_subscriber(
            client.run(params, interactive),
            usage_subscription,
            usage_subscriber,
        )
        .await;
        if !is_native {
            publish_cmd_aggregate(
                &run_result,
                &stage_usage,
                gremlin,
                &corr_id,
                CommandUsageBackend {
                    provider: client.provider(),
                    model: &effective_model,
                    agent_name: &agent.name,
                },
                is_chat,
            );
            #[cfg(test)]
            pipeline_accounting_tests::wait_before_command_flush(gremlin.id.as_str()).await;
        }
        accounting
            .flush()
            .await
            .map_err(|error| RunError::accounting_failed(&prepared.name, error))?;

        // Persist even when the backend failed after reporting partial requests.
        let native_session_chat_usage = if is_chat && is_native {
            let usage = session_chat_native_usage(gremlin)?;
            gremlin.state.patch(
                &[],
                serde_json::json!({"session_chat_outer_usage": usage})
                    .as_object()
                    .unwrap(),
            );
            Some(usage)
        } else {
            None
        };

        let completed = match run_result {
            Ok(c) => c,
            Err(error) => {
                // Earlier turns remain authoritative in their own artifacts. Persist
                // only this prompt so cancellation cannot replay the signed prefix.
                if matches!(&error, ClientError::Cancelled) && is_chat {
                    if let Some(turn_num) = chat_turn {
                        let messages = [Message::user(prepared.user_prompt())];
                        if let Err(e) = persist_chat_conversation_turn(
                            gremlin.state.store_ref(),
                            turn_num,
                            &messages,
                        )
                        .await
                        {
                            log::warn!("chat: failed to persist conversation on cancel: {e}");
                        }
                    }
                }
                if matches!(&error, ClientError::Bail { .. }) && !is_chat {
                    emit_corr_event(
                        &corr_id,
                        EventKind::Ended {
                            reason: "bailed".into(),
                        },
                    );
                }
                return Err(RunError::client_run(error, &prepared.name));
            }
        };

        route.emit(EventKind::info(format!(
            "agent: completed (turns={turns})",
            turns = completed.token_usage.as_ref().map(|u| u.turns).unwrap_or(0)
        )));

        if is_chat {
            if let Some(usage) =
                chat_done_usage(usage_baseline.as_ref(), completed.token_usage.as_ref())
                    .filter(|_| !is_native)
            {
                gremlin.state.patch(
                    &[],
                    serde_json::json!({"session_chat_outer_usage": usage})
                        .as_object()
                        .unwrap(),
                );
            }
            if let (Some(conversation), Some(turn_num)) = (&completed.conversation, chat_turn) {
                if conversation.compacted_prefix() {
                    // Compaction replaced the prefix — write the full compacted
                    // transcript as turn 0001 and clear all other per-turn
                    // artifacts so the next submission does not reload
                    // compacted-away messages or duplicate retained ones.
                    let messages = conversation.messages();
                    if let Err(e) = persist_compacted_conversation_with_context(
                        gremlin.state.store_ref(),
                        &messages,
                        conversation.request_context(),
                    )
                    .await
                    {
                        log::warn!("chat: failed to persist compacted conversation: {e}");
                    }
                } else {
                    let messages = conversation.messages();
                    let diff: Vec<Message> =
                        if canonical_prefix.is_empty() || messages.len() < canonical_prefix.len() {
                            messages.clone()
                        } else {
                            let cp = &messages[..canonical_prefix.len()];
                            let same = serde_json::to_string(cp).unwrap_or_default()
                                == serde_json::to_string(&canonical_prefix).unwrap_or_default();
                            if same {
                                messages[canonical_prefix.len()..].to_vec()
                            } else {
                                messages.clone()
                            }
                        };
                    if let Err(e) = persist_chat_conversation_turn_with_context(
                        gremlin.state.store_ref(),
                        turn_num,
                        &diff,
                        conversation.request_context(),
                    )
                    .await
                    {
                        log::warn!("chat: failed to persist conversation turn {turn_num}: {e}");
                    }
                }
            }
        }

        commit_agent(&prepared, local_registry.as_ref())
            .await
            .map_err(|error| agent_commit_err(error, &prepared.name))?;

        // Merge the localized registry back into the main registry.
        gremlin
            .state
            .join(local_registry.as_ref(), Collision::Ignore, None)
            .await
            .map_err(|error| stage_failed(&prepared.name, error))?;

        // Native completion (including attachment output) must follow durable
        // accounting, artifact commit, and registry merge, not just the model loop.
        if (is_chat || is_native) && completed.exit_code == 0 {
            emit_corr_event(
                &corr_id,
                EventKind::Done {
                    text: completed.text_result.unwrap_or_default(),
                    summary: completed.summary.unwrap_or_default(),
                    usage: native_session_chat_usage.or_else(|| {
                        chat_done_usage(usage_baseline.as_ref(), completed.token_usage.as_ref())
                    }),
                },
            );
        }

        Ok(())
    }
    .await;
    result
}

/// The environment of the author's `done_check`: the stage environment with
/// the command's substituted values layered on top.
pub(crate) fn done_check_env(
    stage_env: &HashMap<String, String>,
    command: &crate::executor::agent_runner::DoneCommand,
) -> HashMap<String, String> {
    stage_env
        .iter()
        .chain(&command.env)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

#[cfg(test)]
#[path = "run_agent/bail_tests.rs"]
mod bail_tests;

#[cfg(test)]
#[path = "run_agent/pipeline_accounting_tests.rs"]
mod pipeline_accounting_tests;

#[cfg(test)]
#[path = "run_agent/task_accounting_tests.rs"]
mod task_accounting_tests;

#[cfg(test)]
mod tests {
    #[path = "cache_lifetime_tests.rs"]
    mod cache_lifetime;
    #[path = "fixtures_tests.rs"]
    mod fixtures;
    use super::*;
    use crate::builders::agent::AgentBuilder;
    use crate::clients::agent::scripted::Scripted;
    use crate::clients::agent::task::TaskModel;
    use crate::clients::backend::Backend;
    use crate::clients::client::{install_test_backend, Client};
    use crate::clients::protocol::CompletedRun;
    use crate::clients::InteractiveSession;
    use crate::definition::{GremlinDefinition, ResolvedModelSelection, StaticDefinition};
    use crate::events::{CorrId, Recv};
    use crate::executor::stage_boundary::StageInvocation;
    use crate::executor::state::{self, StateData};
    use crate::executor::test_harness::{balance, usage_rows as recorded_rows, GremlinBuilder};
    use crate::test_support::{assert_contains, within, Sandbox, Subscription};
    use fixtures::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn cmd_usage_missing_execution_fails_at_barrier_without_panicking() {
        use crate::clients::protocol::UsageStats;

        let (_sandbox, gremlin) = GremlinBuilder::new([]).build();
        let collector = crate::executor::accounting::AccountingCollector::start(
            gremlin.id.as_str(),
            gremlin.state.store_handle(),
        )
        .unwrap();
        publish_cmd_aggregate(
            &Ok(crate::clients::protocol::CompletedRun {
                exit_code: 0,
                text_result: None,
                summary: None,
                cost_usd: None,
                token_usage: Some(UsageStats {
                    prompt_tokens: Some(17),
                    ..Default::default()
                }),
                conversation: None,
            }),
            &Mutex::new(None),
            &gremlin,
            &CorrId::new()
                .with_run(gremlin.id.as_str())
                .with_stage("command"),
            CommandUsageBackend {
                provider: "cmd",
                model: "test",
                agent_name: "command",
            },
            false,
        );
        assert!(collector
            .flush()
            .await
            .unwrap_err()
            .to_string()
            .contains("x:"));
        assert!(!gremlin.state.state_dir().join("log").exists());
    }

    #[tokio::test]
    async fn cmd_usage_commit_observes_persisted_totals() {
        use crate::clients::protocol::UsageStats;
        use crate::events::{init_bus, SubscriberRegistration};
        use std::sync::atomic::{AtomicUsize, Ordering};

        for is_chat in [false, true] {
            let (_sandbox, gremlin) = GremlinBuilder::new([]).build();
            let path = gremlin.state.state_dir();
            let invocation = StageInvocation::enter(gremlin.id.as_str(), "outer.command", "agent");
            let collector = crate::executor::accounting::AccountingCollector::start(
                gremlin.id.as_str(),
                gremlin.state.store_handle(),
            )
            .unwrap();
            let expected_corr = crate::events::CorrId::new().with_run(gremlin.id.as_str());
            let commits = Arc::new(AtomicUsize::new(0));
            let observed = commits.clone();
            let (_subscriber, _receiver) = init_bus()
                .subscribe_filtered(
                    SubscriberRegistration::lossless(expected_corr.clone()),
                    move |event| {
                        if event.corr_id() == &expected_corr
                            && matches!(event.kind(), EventKind::UsageCommitted { .. })
                        {
                            let totals: serde_json::Value = serde_json::from_slice(
                                &std::fs::read(path.join("state.json")).unwrap(),
                            )
                            .unwrap();
                            assert_eq!(totals["token_usage"]["prompt_tokens"], 17);
                            assert_eq!(totals["token_usage"]["turns"], 2);
                            assert!(path.join("usage_checkpoint.json").exists());
                            let journal = crate::executor::accounting_test_support::records(&path);
                            assert_eq!(journal.len(), 1);
                            assert_eq!(
                                journal[0].kind,
                                crate::executor::accounting::UsageRecordKind::ReportedAggregate
                            );
                            observed.fetch_add(1, Ordering::SeqCst);
                        }
                        true
                    },
                )
                .unwrap();
            publish_cmd_aggregate(
                &Ok(crate::clients::protocol::CompletedRun {
                    exit_code: 0,
                    text_result: None,
                    summary: None,
                    cost_usd: None,
                    token_usage: Some(UsageStats {
                        prompt_tokens: Some(17),
                        turns: 2,
                        ..Default::default()
                    }),
                    conversation: None,
                }),
                &Mutex::new(None),
                &gremlin,
                &invocation.corr_id(),
                CommandUsageBackend {
                    provider: "cmd",
                    model: "test",
                    agent_name: "command",
                },
                is_chat,
            );
            collector.flush().await.unwrap();
            assert_eq!(commits.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn usage_subscriber_drains_before_run_returns() {
        use crate::clients::protocol::UsageStats;
        use crate::events::subscribe_run;
        let id = "usage-subscriber-drain-regression";
        let (subscription, mut rx) = subscribe_run(id);
        let mut snapshot = None;
        let result = run_with_usage_subscriber(
            async {
                for prompt_tokens in [17, 42] {
                    emit_corr_event(
                        &CorrId::new().with_run(id),
                        EventKind::TokenUsage {
                            usage: UsageStats {
                                prompt_tokens: Some(prompt_tokens),
                                ..usage_baseline_from_state(None)
                            },
                            cost_usd: None,
                            last_prompt_tokens: None,
                            last_cached_input_tokens: None,
                        },
                    );
                }
                42
            },
            subscription,
            async {
                loop {
                    match rx.recv().await {
                        Recv::Event(event) => {
                            if let EventKind::TokenUsage { usage, .. } = event.kind() {
                                snapshot = Some(usage.clone());
                            }
                        }
                        Recv::Lagged(count) => panic!("usage receiver lost {count} events"),
                        Recv::Closed => break,
                    }
                }
            },
        )
        .await;
        assert_eq!(result, 42);
        assert_eq!(snapshot.unwrap().prompt_tokens, Some(42));
    }

    #[tokio::test]
    async fn usage_subscriber_is_dropped_before_aborted_run_is_joined() {
        struct NotifyDrop(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for NotifyDrop {
            fn drop(&mut self) {
                let _ = self.0.take().unwrap().send(());
            }
        }

        let id = "usage-subscriber-abort-regression";
        let (subscription, mut rx) = crate::events::subscribe_run(id);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, mut dropped_rx) = tokio::sync::oneshot::channel();
        let snapshot = Arc::new(Mutex::new(None));
        let subscriber_snapshot = snapshot.clone();
        let task = tokio::spawn(run_with_usage_subscriber(
            std::future::pending::<()>(),
            subscription,
            async move {
                let _subscriber = NotifyDrop(Some(dropped_tx));
                if let Recv::Event(event) = rx.recv().await {
                    if let EventKind::TokenUsage { usage, .. } = event.kind() {
                        *subscriber_snapshot.lock().unwrap() = Some(usage.clone());
                    }
                }
                let _ = started_tx.send(());
                std::future::pending::<()>().await;
            },
        ));
        emit_corr_event(
            &CorrId::new().with_run(id),
            EventKind::TokenUsage {
                usage: crate::clients::protocol::UsageStats {
                    prompt_tokens: Some(17),
                    ..usage_baseline_from_state(None)
                },
                cost_usd: None,
                last_prompt_tokens: None,
                last_cached_input_tokens: None,
            },
        );
        started_rx.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        // Joining the run must finish dropping its subscriber, without yielding
        // to a detached task before the caller can publish a terminal marker.
        assert_eq!(dropped_rx.try_recv(), Ok(()));
        assert_eq!(
            snapshot.lock().unwrap().as_ref().unwrap().prompt_tokens,
            Some(17)
        );
    }

    #[test]
    fn chat_done_usage_adds_delta_without_mutating_it() {
        let baseline = usage_baseline_from_state(Some(&json!({
            "turns": 3, "prompt_tokens": 17, "completion_tokens": 0
        })));
        let local = usage_baseline_from_state(Some(&json!({
            "turns": 1, "prompt_tokens": 5, "cached_input_tokens": 2
        })));
        assert_json_eq(
            chat_done_usage(Some(&baseline), Some(&local)).unwrap(),
            json!({"turns": 4, "prompt_tokens": 22, "completion_tokens": 0, "cached_input_tokens": 2}),
        );
        assert_eq!(local.turns, 1);
        assert_eq!(local.prompt_tokens, Some(5));
        assert!(chat_done_usage(None, None).is_none());
    }

    #[test]
    fn chat_usage_baseline_preserves_optional_counters() {
        let empty = usage_baseline_from_state(None);
        assert_eq!(empty.turns, 0);
        assert_eq!(empty.prompt_tokens, None);
        let value = json!({
            "turns": 4, "prompt_tokens": 123, "completion_tokens": 0,
            "cached_input_tokens": 12, "cache_creation_input_tokens": 8,
            "reasoning_tokens": 7
        });
        assert_eq!(json(usage_baseline_from_state(Some(&value))), value);
    }

    #[tokio::test]
    async fn chat_request_context_tracks_committed_history() {
        let (_sandbox, gremlin) = chat_gremlin();
        let context: ResolvedRequestContext = serde_json::from_value(json!({
            "usage_attribution": null, "provider": "anthropic", "model": "retained-model",
            "system": "resolved workspace and skills", "tools": [],
            "extra": {"thinking": {"type": "enabled", "budget_tokens": 2048}},
            "temperature": 0.25, "max_tokens": 4096
        }))
        .unwrap();
        let messages = vec![Message::user("committed"), Message::assistant("answer")];
        let store = gremlin.state.store_ref();
        for compact in [false, true] {
            let retained = Some(context.clone());
            if compact {
                persist_compacted_conversation_with_context(store, &messages, retained).await
            } else {
                persist_chat_conversation_turn_with_context(store, 1, &messages, retained)
                    .await
                    .map(|_| ())
            }
            .unwrap();
            let (restored, retained) = restored_chat(&gremlin).await;
            if !compact {
                assert_json_eq(restored, &messages);
            }
            assert_json_eq(retained, &context);
            let replacements = if compact {
                vec![(1, messages.clone(), false)]
            } else {
                vec![(2, vec![], true), (2, vec![Message::user("legacy")], false)]
            };
            for (turn, replacement, retains_context) in replacements {
                persist_chat_conversation_turn(store, turn, &replacement)
                    .await
                    .unwrap();
                assert_eq!(restored_chat(&gremlin).await.1.is_some(), retains_context);
            }
        }
    }

    async fn restored_chat(gremlin: &Gremlin) -> (Vec<Message>, Option<ResolvedRequestContext>) {
        read_chat_conversation_with_context(gremlin.state.store_ref(), None).await
    }

    fn seed_native_usage(gremlin: &Gremlin, stage: &str, kind: &str, tokens: u64) {
        let record: crate::executor::accounting::UsageRecord = serde_json::from_value(json!({
            "corr_id": format!("r:{}:s:{stage}:x:{stage}", gremlin.id),
            "stage_path": stage,
            "usage": {
                "request_id": stage, "provider": "test", "model": "test", "agent_id": "",
                "request_kind": kind, "reported": true, "completed": true, "raw": {},
                "usage": {"turns": 1, "prompt_tokens": tokens}
            }
        }))
        .unwrap();
        let dispatch = crate::events::DispatchEvent::new(
            record.corr_id.clone(),
            crate::events::EventKind::ModelCallUsage {
                usage: record.usage.clone(),
            },
        )
        .with_context(gremlins_magic_bus::EventContext {
            model: Some("test-model".into()),
            task_kind: Some("test-task".into()),
        });
        let bytes = crate::log_record::encode_usage_line(&dispatch, &record.stage_path)
            .unwrap()
            .into_bytes();
        let store = gremlin.state.store_ref();
        store.native_accounting_event(&record, &bytes).unwrap();
    }

    struct RunFixture {
        gremlin: Gremlin,
        rx: Subscription,
        _sandbox: Sandbox,
    }

    fn usage_backend(mode: UsageMode, outcome: CmdOutcome) -> Arc<UsageBackend> {
        Arc::new(UsageBackend::new(mode, outcome))
    }

    fn task_model(model: rig_core::driver::DynModel<rig_core::operation::Completion>) -> TaskModel {
        TaskModel {
            model,
            backend: None,
            temperature: None,
            max_tokens: None,
            extra: None,
            preserve_reasoning: None,
        }
    }

    fn patch_state(gremlin: &Gremlin, fields: serde_json::Value) {
        gremlin.state.patch(&[], fields.as_object().unwrap());
    }

    impl RunFixture {
        fn with_state(chat: bool, mut fields: serde_json::Value) -> Self {
            let fixture = Self::new(chat_gremlin());
            if chat {
                fields["kind"] = json!("chat");
            }
            fixture.state(fields);
            fixture
        }

        fn new((sandbox, gremlin): (Sandbox, Gremlin)) -> Self {
            let rx = Subscription::for_run(&gremlin);
            Self {
                gremlin,
                rx,
                _sandbox: sandbox,
            }
        }

        fn backend(&mut self, spec: &str, backend: Arc<dyn Backend>) {
            install_backend(spec, backend);
            select_model(&mut self.gremlin, spec);
        }

        async fn stage(&self, turn: usize, prompt: &str) -> (ExecutorStage, StageInvocation) {
            let mut node = chat_node(turn, prompt).await;
            let spec = self.gremlin.model_override.as_deref();
            if let Some(spec) = spec.filter(|s| s.starts_with("anthropic/")) {
                let ExecutorStage::Agent { model, .. } = &mut node else {
                    unreachable!()
                };
                *model = Some(ModelURI::parse(spec).unwrap());
            }
            let invocation = StageInvocation::enter(
                self.gremlin.id.as_str(),
                &crate::executor::stage_boundary::stage_path(&[], node.name()),
                "agent",
            );
            (node, invocation)
        }

        fn state(&self, fields: serde_json::Value) {
            self.gremlin.state.patch(&[], fields.as_object().unwrap());
        }

        fn reopen(&mut self) {
            self.gremlin.state = StateData::open(self.gremlin.id.as_str()).unwrap();
        }

        async fn run(&mut self, turn: usize) -> Result<(), RunError> {
            let (node, invocation) = self.stage(turn, CHAT_A).await;
            self.execute(&node, &invocation, "").await
        }

        async fn execute(
            &mut self,
            node: &ExecutorStage,
            invocation: &StageInvocation,
            usage_path: &str,
        ) -> Result<(), RunError> {
            let gremlin = &mut self.gremlin;
            run_agent(node, gremlin, invocation, "", usage_path, None, None).await
        }

        async fn cancel_chat(&mut self, backend: &ChatCancellationBackend) -> Result<(), RunError> {
            let (node, invocation) = self.stage(2, CHAT_B).await;
            let token = crate::clients::cancel::CancelToken::new();
            self.gremlin.cancel_token = Some(token.clone());
            let (result, ()) = within(10, "backend must start and observe cancellation", async {
                tokio::join!(self.execute(&node, &invocation, ""), async {
                    backend.started.notified().await;
                    token.cancel();
                })
            })
            .await;
            self.gremlin.cancel_token = None;
            result
        }
    }

    fn clear_model_selection(gremlin: &mut Gremlin) {
        gremlin.runtime_config.default_task_models = None;
        gremlin.runtime_config.resolved_model_selection = None;
    }

    fn assert_case_balance(name: &str, g: &Gremlin, field: &str, expected: &serde_json::Value) {
        assert_eq!(&balance(g, field), expected, "{name}: {field}");
    }

    #[track_caller]
    fn assert_prompt_tokens(name: &str, gremlin: &Gremlin, field: &str, expected: u64) {
        let actual = &balance(gremlin, field)["prompt_tokens"];
        assert_eq!(actual, expected, "{name}: {field}");
    }

    fn install_backend(spec: &str, backend: Arc<dyn Backend>) {
        install_test_backend(&ModelURI::parse(spec).unwrap().to_string(), backend);
    }

    fn select_model(gremlin: &mut Gremlin, spec: &str) {
        gremlin.model_override = Some(spec.into());
        gremlin.client = Client::parse(spec).unwrap();
    }

    fn assert_json_eq(actual: impl serde::Serialize, expected: impl serde::Serialize) {
        assert_eq!(json(actual), json(expected));
    }

    fn json(value: impl serde::Serialize) -> serde_json::Value {
        serde_json::to_value(value).unwrap()
    }

    fn native_prompt_tokens(gremlin: &Gremlin) -> Option<u64> {
        session_chat_native_usage(gremlin).unwrap().prompt_tokens
    }

    fn prompt_usage(tokens: u64) -> crate::clients::protocol::UsageStats {
        usage_baseline_from_state(Some(&json!({"turns": 1, "prompt_tokens": tokens})))
    }

    async fn conversation(gremlin: &Gremlin, turn: usize) -> String {
        gremlin
            .state
            .content(&conversation_uri(turn), None)
            .await
            .unwrap()
    }

    const CAPTURED: &str = "deliberate run_agent dispatch capture";

    fn assert_no_usage_ledger(name: &str, gremlin: &Gremlin) {
        let store = gremlin.state.store_ref();
        let ledger = store.open("token_usage.jsonl", state::BlobMode::Read);
        assert!(
            matches!(ledger, Err(state::StateError::Io(ref e))
            if e.kind() == std::io::ErrorKind::NotFound),
            "{name}: expected no usage ledger"
        );
    }

    #[tokio::test]
    async fn debug_agent_stages_persist_usage_without_dump_files() {
        struct RestoreLogLevel(Option<std::ffi::OsString>);
        impl Drop for RestoreLogLevel {
            fn drop(&mut self) {
                match self.0.take() {
                    Some(value) => std::env::set_var("GREMLINS_LOG_LEVEL", value),
                    None => std::env::remove_var("GREMLINS_LOG_LEVEL"),
                }
            }
        }

        fn assert_no_dumps(path: &std::path::Path) {
            for entry in std::fs::read_dir(path).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    assert_no_dumps(&path);
                    continue;
                }
                let name = path.file_name().unwrap().to_string_lossy();
                assert!(
                    !(name.starts_with("prompt_") && name.ends_with(".txt"))
                        && !(name.starts_with("stream-") && name.ends_with(".jsonl"))
                        && !(name.contains(".task.") && name.ends_with(".jsonl")),
                    "unexpected agent dump: {}",
                    path.display(),
                );
            }
        }

        for (mode, outcome, expected_tokens) in [
            (UsageMode::Native(None), CmdOutcome::Success, 180),
            (UsageMode::Reported, CmdOutcome::Failure, 106),
        ] {
            // Sandbox owns the environment lock until after the restore guard drops.
            let mut fixture = RunFixture::with_state(false, json!({}));
            let _restore = RestoreLogLevel(std::env::var_os("GREMLINS_LOG_LEVEL"));
            std::env::set_var("GREMLINS_LOG_LEVEL", "debug");
            fixture.backend(
                "anthropic/debug-no-agent-dumps",
                usage_backend(mode, outcome),
            );
            let result = fixture.run(1).await;
            assert_eq!(result.is_ok(), matches!(outcome, CmdOutcome::Success));
            fixture.reopen();
            assert_prompt_tokens(
                "debug stage durable usage",
                &fixture.gremlin,
                "token_usage",
                expected_tokens,
            );
            assert_no_dumps(fixture._sandbox.path());
        }
    }

    #[tokio::test]
    async fn command_aggregate_preserves_invocation_identity_with_different_usage_path() {
        use crate::executor::accounting_test_support::{records, usage_rows};

        for outcome in [CmdOutcome::Success, CmdOutcome::Failure] {
            let mut fixture = RunFixture::with_state(false, json!({}));
            fixture.backend(
                "cmd/aggregate-invocation-identity",
                usage_backend(UsageMode::Command(true), outcome),
            );
            let (node, _) = fixture.stage(1, CHAT_A).await;
            let invocation =
                StageInvocation::enter(fixture.gremlin.id.as_str(), "outer.inner.command", "agent");
            let expected = invocation.corr_id();
            let result = fixture.execute(&node, &invocation, "projection/path").await;
            assert_eq!(result.is_ok(), matches!(outcome, CmdOutcome::Success));
            let events = fixture.rx.drain();
            let aggregates: Vec<_> = events
                .iter()
                .filter(|event| matches!(event.kind(), EventKind::ReportedAggregate { .. }))
                .collect();
            assert_eq!(aggregates.len(), 1);
            assert_eq!(aggregates[0].corr_id(), &expected);

            let path = fixture.gremlin.state.state_dir();
            let journal = records(&path);
            assert_eq!(journal.len(), 1);
            assert_eq!(journal[0].corr_id, expected);
            assert_eq!(journal[0].stage_path, "projection/path/chat-0001");
            let rows = usage_rows(&path);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["stage"], "projection.path.chat-0001");
            assert_eq!(rows[0]["stage_run_id"], expected.stage_run_id().unwrap());
        }
    }

    #[tokio::test]
    async fn token_usage_on_another_run_corr_id_is_not_counted() {
        let mut fixture =
            RunFixture::with_state(true, json!({"token_usage": {"prompt_tokens": 7}}));
        fixture.backend(
            "cmd/foreign-run-usage",
            usage_backend(UsageMode::Foreign, CmdOutcome::Failure),
        );
        let (node, invocation) = fixture.stage(1, CHAT_A).await;
        assert!(
            within(15, "foreign usage", fixture.execute(&node, &invocation, ""))
                .await
                .is_err()
        );
        assert_prompt_tokens("foreign usage", &fixture.gremlin, "token_usage", 7);
        assert_no_usage_ledger("foreign usage", &fixture.gremlin);
    }

    #[tokio::test]
    async fn agent_lifecycle_logs_use_model_context_without_text_prefixes() {
        let mut fixture = RunFixture::with_state(true, json!({}));
        fixture.backend(
            "cmd/lifecycle-log-context",
            usage_backend(UsageMode::Command(true), CmdOutcome::Success),
        );
        let expected_model = fixture.gremlin.client.model().to_string();
        let (node, invocation) = fixture.stage(1, CHAT_A).await;
        within(
            15,
            "agent lifecycle logs",
            fixture.execute(&node, &invocation, ""),
        )
        .await
        .unwrap();

        let events = fixture.rx.drain();
        let logs: Vec<_> = events
            .iter()
            .filter_map(|event| match event.kind() {
                EventKind::LogLine { line, .. } => {
                    Some((line.as_str(), event.context().model.as_deref()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            logs,
            [
                ("agent: preparing", Some(expected_model.as_str())),
                ("agent: completed (turns=2)", Some(expected_model.as_str())),
            ]
        );
    }

    fn done_events(
        events: &[crate::events::DispatchEvent<EventKind>],
    ) -> Vec<(CorrId, serde_json::Value)> {
        events
            .iter()
            .filter_map(|event| match event.kind() {
                EventKind::Done {
                    usage,
                    text,
                    summary,
                } => Some((event.corr_id().clone(), json!([usage, text, summary]))),
                _ => None,
            })
            .collect()
    }

    #[derive(Default)]
    struct UsageEvents {
        terminal: Vec<u64>,
        live: Vec<u64>,
    }

    fn usage_events(events: &[crate::events::DispatchEvent<EventKind>]) -> UsageEvents {
        let mut usage = UsageEvents::default();
        for event in events {
            let (target, stats) = match event.kind() {
                EventKind::Done { usage: stats, .. } => {
                    (&mut usage.terminal, stats.as_ref().unwrap())
                }
                EventKind::TokenUsage { usage: stats, .. } => (&mut usage.live, stats),
                _ => continue,
            };
            target.push(stats.prompt_tokens.unwrap());
        }
        usage
    }

    #[tokio::test]
    async fn session_chat_real_loop_correction_and_next_turn_usage() {
        within(30, "real loop correction and next turn", async {
            let mut fixture =
                RunFixture::with_state(true, json!({"token_usage": {"prompt_tokens": 900}}));
            let backend = usage_backend(
                UsageMode::Native(Some(fixture.gremlin.execution_inputs.clone())),
                CmdOutcome::Success,
            );
            fixture.backend("anthropic/session_chat-real-loop-usage", backend.clone());
            for (turn, total, tokens) in [(1, 1050, 180), (2, 1070, 20)] {
                let name = format!("real loop turn {turn}");
                let (node, invocation) = fixture.stage(turn, CHAT_A).await;
                fixture.execute(&node, &invocation, "").await.unwrap();
                let gremlin = &fixture.gremlin;
                let rows = recorded_rows(gremlin);
                assert_eq!(rows.len(), turn, "{name}: stage rows");
                let current = rows
                    .iter()
                    .find(|row| row["stage_run_id"] == invocation.stage_run_id)
                    .unwrap_or_else(|| panic!("{name}: missing row for invocation"));
                assert_eq!(
                    current["prompt_tokens"], tokens,
                    "{name}: stage row balance"
                );
                let events = usage_events(&fixture.rx.drain());
                let inputs = &gremlin.execution_inputs;
                let id = gremlin.id.as_str();
                let pending = inputs.resolve(id, &invocation.stage_run_id, Some(node.name()));
                assert!(
                    pending.is_none(),
                    "completed invocation must reject corrections"
                );
                let (history, _) = restored_chat(gremlin).await;
                let history = serde_json::to_string(&history).unwrap();
                assert_eq!(history.matches(SESSION_CHAT_CORRECTION).count(), 1);
                assert_eq!(events.terminal, [total]);
                assert_eq!(events.live.last(), Some(&total));
                assert_prompt_tokens(&name, gremlin, "token_usage", total + 30);
                assert_prompt_tokens(&name, gremlin, "session_chat_outer_usage", total);
                if turn == 1 {
                    assert_eq!(native_prompt_tokens(gremlin), Some(1050));
                    // Reopen with the cached fallback deliberately absent.
                    patch_state(gremlin, json!({"session_chat_outer_usage": null}));
                    fixture.reopen();
                    assert_eq!(native_prompt_tokens(&fixture.gremlin), Some(1050));
                }
            }
            assert_eq!(*backend.baselines.lock().unwrap(), [900, 1050]);
            assert_eq!(*backend.locals.lock().unwrap(), [150, 20]);
        })
        .await;
    }

    #[tokio::test]
    async fn native_done_waits_for_commit_and_accounting() {
        within(30, "native_done_waits_for_commit_and_accounting", async {
            // A failed commit must not publish Done, even after usage is recorded.
            for (is_chat, missing_output) in [(false, false), (false, true), (true, true)] {
                let mut fixture = RunFixture::with_state(is_chat, json!({}));
                let backend = usage_backend(UsageMode::Native(None), CmdOutcome::Success);
                fixture.backend("anthropic/native-done-barrier", backend);
                let (mut node, invocation) = fixture.stage(1, CHAT_A).await;
                let ExecutorStage::Agent { stage, .. } = &mut node else {
                    unreachable!()
                };
                if missing_output {
                    stage
                        .outputs_map
                        .insert("missing".into(), "artifact://missing-output".into());
                }
                let result = fixture.execute(&node, &invocation, "").await;
                let gremlin = &fixture.gremlin;
                assert_eq!(result.is_err(), missing_output);
                assert_prompt_tokens(
                    &format!("chat={is_chat}, missing_output={missing_output}"),
                    gremlin,
                    "token_usage",
                    180,
                );
                let done = done_events(&fixture.rx.drain());
                for (corr, payload) in &done {
                    assert_eq!(corr, &invocation.corr_id());
                    assert_eq!(payload[0]["prompt_tokens"], 150);
                }
                assert_eq!(done.len(), usize::from(!missing_output));
            }
        })
        .await;
    }

    #[tokio::test]
    async fn session_chat_native_failure_flushes_corrected_and_task_usage_before_error() {
        within(30, "native failure accounting", async {
            let mut fixture = RunFixture::with_state(true, json!({}));
            for (outcome, turns) in [(CmdOutcome::Failure, 1), (CmdOutcome::Success, 2)] {
                let backend = usage_backend(UsageMode::Reported, outcome);
                fixture.backend("anthropic/session_chat-failed-usage", backend.clone());
                let result = fixture.run(1).await;
                let gremlin = &fixture.gremlin;
                assert_prompt_tokens(
                    &format!("native failure accounting turn {turns}"),
                    gremlin,
                    "session_chat_outer_usage",
                    6 * turns,
                );
                assert_prompt_tokens(
                    &format!("native failure accounting turn {turns}"),
                    gremlin,
                    "token_usage",
                    106 * turns,
                );
                if matches!(outcome, CmdOutcome::Failure) {
                    let error = result.unwrap_err();
                    assert_contains(error, CAPTURED);
                    assert_eq!(native_prompt_tokens(gremlin), Some(6));
                    assert!(usage_events(&fixture.rx.drain()).terminal.is_empty());
                    // Reopening must recover the failed attempt without trusting the cache.
                    patch_state(
                        gremlin,
                        json!({"session_chat_outer_usage": {"prompt_tokens": 999}}),
                    );
                    fixture.reopen();
                } else {
                    result.unwrap();
                    assert_eq!(*backend.baselines.lock().unwrap(), [6]);
                    assert_eq!(usage_events(&fixture.rx.drain()).terminal, [12]);
                }
            }
        })
        .await;
    }

    fn chat_gremlin() -> (Sandbox, Gremlin) {
        GremlinBuilder::new([AgentBuilder::new("chat-0001")
            .prompt(CHAT_A)
            .build()
            .unwrap()])
        .model("cmd/run-agent-old-default")
        .build()
    }

    const CHAT_A: &str = "A: remember the cobalt lighthouse";
    const CHAT_B: &str = "B: investigate the interrupted amber bridge";
    const CHAT_C: &str = "C: continue with the violet observatory";

    pub(super) async fn chat_node(turn: usize, prompt: &str) -> ExecutorStage {
        let builder = AgentBuilder::new(format!("chat-{turn:04}")).prompt(prompt);
        StaticDefinition::stub().convert_stage(builder.build().unwrap())
    }

    #[tokio::test]
    async fn session_chat_balance_cases() {
        within(30, "session_chat_balance_cases", async {
            let ordinary = [
                ("outer_balance_precedes_run_total", "session_chat_outer_usage"),
                ("run_total_fallback", "token_usage"),
                ("renamed_home_outer_balance", "home_outer_usage"),
                ("persisted_starting_balance", "session_chat_starting_usage"),
                ("renamed_home_starting_balance", "home_starting_usage"),
            ]
            .map(|(name, field)| {
                let balances = json!({"token_usage": 900, field: 40});
                (name, balances, None, ([40, 57], 11, vec![46, 57, 63]))
            });
            let cases = ordinary.into_iter().chain([
                (
                    "session_chat_migrates_home_balances_with_existing_native_journal",
                    json!({"home_starting_usage": 40, "home_cmd_usage": 11, "home_outer_usage": 57, "token_usage": 900}),
                    Some(("chat-previous", "", 6)),
                    ([57, 74], 22, vec![63, 74, 80]),
                ),
                (
                    "session_chat_terminal_excludes_explicit_compaction_and_ledger_blocks_legacy_import",
                    json!({"session_chat_outer_usage": 900}),
                    Some(("compact", "compaction", 500)),
                    ([0, 0], 0, vec![6]),
                ),
            ]);
            for (name, balances, seed, (baselines, cmd_tokens, totals)) in cases {
                let mut fields = json!({});
                for (field, tokens) in balances.as_object().unwrap() {
                    fields[field] = json!({"prompt_tokens": tokens});
                }
                let mut fixture = RunFixture::with_state(true, fields);
                let compact = matches!(seed, Some((_, "compaction", _)));
                if let Some((stage, kind, tokens)) = seed {
                    seed_native_usage(&fixture.gremlin, stage, kind, tokens);
                    if !compact {
                        let gremlin = &fixture.gremlin;
                        assert!(gremlin.state.store_ref().exists("usage_checkpoint.json"), "{name}: native journal");
                        assert_eq!(native_prompt_tokens(gremlin), Some(57), "{name}: native balance");
                        assert_migrated_balances(name, gremlin, [40, 11, 57]);
                        fixture.reopen();
                        assert_eq!(native_prompt_tokens(&fixture.gremlin), Some(57), "{name}: reopened native balance");
                    }
                }
                let spec = "anthropic/session-chat-balance";
                let cmd = "cmd/session-chat-balance";
                let backend = usage_backend(UsageMode::Reported, CmdOutcome::Success);
                install_backend(spec, backend.clone());
                install_test_backend(cmd, usage_backend(UsageMode::Command(true), CmdOutcome::Success));
                for (index, model) in [spec, cmd, spec].into_iter().take(totals.len()).enumerate() {
                    let turn = index + 1;
                    select_model(&mut fixture.gremlin, model);
                    fixture.run(turn).await.unwrap();
                    if turn == 2 {
                        let store = fixture.gremlin.state.store_ref();
                        persist_chat_conversation_turn(store, turn, &[Message::user(CHAT_A)]).await.unwrap();
                    }
                }
                let gremlin = &fixture.gremlin;
                assert_eq!(usage_events(&fixture.rx.drain()).terminal, totals, "{name}: terminal usage");
                if compact {
                    assert_prompt_tokens(name, gremlin, "token_usage", 606);
                } else {
                    assert_eq!(*backend.baselines.lock().unwrap(), baselines, "{name}: baselines");
                    assert_prompt_tokens(name, gremlin, "session_chat_starting_usage", 40);
                    assert_prompt_tokens(name, gremlin, "session_chat_cmd_usage", cmd_tokens);
                    assert_eq!(native_prompt_tokens(gremlin), Some(totals[2]), "{name}: native balance");
                }
            }
        })
        .await;
    }

    #[test]
    fn session_chat_snapshots_legacy_balance_after_baseline_only_checkpoint() {
        for field in [
            "session_chat_outer_usage",
            "home_outer_usage",
            "token_usage",
        ] {
            let mut fixture = RunFixture::with_state(
                true,
                json!({"token_usage": {"prompt_tokens": 900}, field: {"prompt_tokens": 40}}),
            );
            let store = fixture.gremlin.state.store_ref();
            store.recover_native_accounting().unwrap();
            let checkpoint: serde_json::Value = serde_json::from_reader(
                store
                    .open(
                        "usage_checkpoint.json",
                        crate::executor::state::BlobMode::Read,
                    )
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(checkpoint["records"], json!([]));
            fixture.reopen();
            assert_eq!(native_prompt_tokens(&fixture.gremlin), Some(40), "{field}");
            assert_prompt_tokens(field, &fixture.gremlin, "session_chat_starting_usage", 40);

            seed_native_usage(&fixture.gremlin, "chat-previous", "", 6);
            fixture.state(json!({"session_chat_outer_usage": {"prompt_tokens": 999}}));
            fixture.reopen();
            assert_eq!(native_prompt_tokens(&fixture.gremlin), Some(46), "{field}");
            assert_prompt_tokens(field, &fixture.gremlin, "session_chat_starting_usage", 40);
        }
    }

    fn assert_migrated_balances(name: &str, gremlin: &Gremlin, tokens: [u64; 3]) {
        let suffixes = ["starting_usage", "cmd_usage", "outer_usage"];
        let legacy = suffixes.map(|s| gremlin.state.read_field(&format!("home_{s}")));
        let current = suffixes.map(|s| balance(gremlin, &format!("session_chat_{s}")));
        assert_eq!(legacy, [None, None, None], "{name}: legacy balances");
        let expected = tokens.map(|n| json!({"prompt_tokens": n}));
        assert_eq!(current, expected, "{name}: migrated balances");
    }

    #[test]
    fn session_chat_usage_migration_preserves_new_keys_and_is_idempotent() {
        let fixture = RunFixture::with_state(false, json!({}));
        let gremlin = &fixture.gremlin;
        for suffix in ["starting_usage", "cmd_usage", "outer_usage"] {
            let old = format!("home_{suffix}");
            let new = format!("session_chat_{suffix}");
            fixture.state(json!({old: {"prompt_tokens": 999}, new: {"prompt_tokens": 7}}));
        }
        migrate_session_chat_usage(gremlin);
        migrate_session_chat_usage(gremlin);
        assert_migrated_balances("idempotent migration", gremlin, [7, 7, 7]);
    }

    macro_rules! named_cases {
        ($helper:ident; $($name:ident: $($arg:expr),+;)*) => {$(
            #[tokio::test]
            async fn $name() {
                $helper(stringify!($name), $($arg),+).await;
            }
        )*};
    }

    named_cases! { assert_cmd_usage_outcome;
        cmd_completed_usage_records_one_stage_row_and_one_run_increment: CmdOutcome::Success, true;
        cmd_failure_accumulates_only_last_usage_snapshot_once: CmdOutcome::Failure, true;
        cmd_failure_without_usage_preserves_balances_and_has_no_row: CmdOutcome::Failure, false;
        cmd_cancellation_accumulates_only_last_usage_snapshot_once: CmdOutcome::Cancelled, true;
        cmd_cancellation_without_usage_preserves_balances_and_has_no_row: CmdOutcome::Cancelled, false;
    }

    async fn assert_cmd_usage_outcome(name: &str, outcome: CmdOutcome, snapshots: bool) {
        use CmdOutcome::*;
        let spec = format!("cmd/usage-{name}");
        let succeeds = matches!(outcome, Success);
        let prior = json!({"turns": 4, "prompt_tokens": 100, "completion_tokens": 20});
        let cmd = json!({"turns": 3, "prompt_tokens": 30, "completion_tokens": 9});
        let outer = if succeeds {
            prior.clone()
        } else {
            json!({"turns": 8, "prompt_tokens": 200, "completion_tokens": 40, "cached_input_tokens": 12})
        };
        let mut fields = json!({"token_usage": prior, "session_chat_outer_usage": outer});
        if !succeeds {
            fields["session_chat_cmd_usage"] = cmd.clone();
        }
        let mut fixture = RunFixture::with_state(true, fields);
        fixture.backend(&spec, usage_backend(UsageMode::Command(snapshots), outcome));
        let (node, invocation) = fixture.stage(1, CHAT_A).await;
        let result = within(15, name, fixture.execute(&node, &invocation, "nested")).await;
        let gremlin = &fixture.gremlin;
        match outcome {
            Success => result.unwrap_or_else(|error| panic!("{name}: {error}")),
            Cancelled => assert!(
                matches!(result, Err(RunError::Cancelled)),
                "{name}: {result:?}"
            ),
            Failure => assert_contains(
                result.expect_err(name),
                "command failed after partial usage",
            ),
        }
        let expected = if snapshots {
            json!({"turns": 6, "prompt_tokens": 111, "completion_tokens": 27, "cached_input_tokens": 0, "reasoning_tokens": 3})
        } else {
            prior
        };
        assert_case_balance(name, gremlin, "token_usage", &expected);
        if !succeeds {
            let expected_cmd = if snapshots {
                json!({"turns": 5, "prompt_tokens": 41, "completion_tokens": 16, "cached_input_tokens": 0, "reasoning_tokens": 3})
            } else {
                cmd
            };
            assert_case_balance(name, gremlin, "session_chat_cmd_usage", &expected_cmd);
            assert_case_balance(name, gremlin, "session_chat_outer_usage", &outer);
        }
        if snapshots {
            assert_eq!(
                recorded_rows(gremlin),
                [json!({
                    "stage": "nested.chat-0001", "run_id": gremlin.id.as_str(),
                    "stage_run_id": invocation.stage_run_id,
                    "turns": 2, "prompt_tokens": 11,
                    "completion_tokens": 7, "cached_input_tokens": 0, "reasoning_tokens": 3
                })],
                "{name}: stage usage row"
            );
        } else {
            assert_no_usage_ledger(name, gremlin);
        }
        let events = fixture.rx.drain();
        let mut done = done_events(&events);
        for (_, payload) in &mut done {
            payload.as_array_mut().unwrap().pop();
        }
        let expected = (invocation.corr_id(), json!([expected, "cmd usage reply"]));
        assert_eq!(
            done,
            vec![expected; usize::from(succeeds)],
            "{name}: Done events"
        );
        if !succeeds {
            let live = events
                .iter()
                .filter(|e| matches!(e.kind(), EventKind::TokenUsage { .. }))
                .count();
            let expected_live = usize::from(snapshots) * 2;
            assert_eq!(live, expected_live, "{name}: live usage events");
        }
    }

    named_cases! { assert_cmd_done_events;
        cmd_chat_success_emits_one_done_with_output_and_invocation: true, true;
        cmd_chat_failure_emits_no_done: true, false;
        cmd_pipeline_success_emits_no_done: false, true;
    }

    async fn assert_cmd_done_events(_name: &str, chat: bool, succeeds: bool) {
        let outer = json!({"turns": 3, "prompt_tokens": 17, "completion_tokens": 0});
        let fields = if chat {
            json!({"session_chat_outer_usage": outer})
        } else {
            json!({})
        };
        let mut fixture = RunFixture::with_state(chat, fields);
        clear_model_selection(&mut fixture.gremlin);
        let spec = if succeeds {
            "cmd/sh -c 'cat >/dev/null; printf actual\\ command\\ reply'"
        } else {
            "cmd/sh -c 'cat >/dev/null; printf failed-command-output; exit 7'"
        };
        select_model(&mut fixture.gremlin, spec);
        let backend = fixture.gremlin.client.get_or_build_backend().unwrap();
        assert_eq!(backend.name(), "cmd");
        let (node, invocation) = fixture.stage(1, CHAT_A).await;
        let run = fixture.execute(&node, &invocation, "");
        let result = within(15, "command stage timed out", run).await;
        if succeeds {
            result.unwrap();
        } else {
            assert_contains(result.unwrap_err(), "exited 7");
        }
        let gremlin = &fixture.gremlin;
        for field in ["token_usage", "session_chat_cmd_usage"] {
            assert!(gremlin.state.read_field(field).is_none());
        }
        if chat {
            assert_eq!(balance(gremlin, "session_chat_outer_usage"), outer);
        }
        assert_no_usage_ledger("assert_cmd_done_events", gremlin);
        let done = done_events(&fixture.rx.drain());
        let payload = json!([outer, "actual command reply", ""]);
        let expected = (invocation.corr_id(), payload);
        assert_eq!(done, vec![expected; usize::from(chat && succeeds)]);
    }

    async fn assert_cancelled_chat_recovery(_name: &str, retry: bool) {
        let mut fixture = RunFixture::with_state(true, json!({}));
        clear_model_selection(&mut fixture.gremlin);
        let backend = Arc::new(ChatCancellationBackend::default());
        fixture.backend("cmd/chat-cancel", backend.clone());
        fixture.run(1).await.unwrap();
        let gremlin = &mut fixture.gremlin;
        let a_json = conversation(gremlin, 1).await;
        let a_messages = messages_from_conversation(&a_json).unwrap();
        assert_eq!(a_messages.len(), 2);
        let a_prompt = backend.requests.lock().unwrap()[0].0.clone();
        assert_json_eq(&a_messages[0], Message::user(&a_prompt));
        assert!(a_prompt.ends_with(CHAT_A));
        assert!(a_json.contains("A-signed-reasoning-do-not-change"));
        assert!(a_json.contains("A: the cobalt lighthouse is recorded"));

        let result = fixture.cancel_chat(&backend).await;
        let gremlin = &fixture.gremlin;
        assert!(matches!(result, Err(RunError::Cancelled)), "{result:?}");
        let b_prompt = backend.requests.lock().unwrap()[1].0.clone();
        assert!(b_prompt.ends_with(CHAT_B));
        let b_json = conversation(gremlin, 2).await;
        assert_eq!(conversation(gremlin, 1).await, a_json);
        let b_messages: serde_json::Value = serde_json::from_str(&b_json).unwrap();
        assert_json_eq(b_messages, [Message::user(&b_prompt)]);

        let (turn, prompt) = if retry { (2, CHAT_B) } else { (3, CHAT_C) };
        let (next, invocation) = fixture.stage(turn, prompt).await;
        let error = fixture.execute(&next, &invocation, "").await.unwrap_err();
        let gremlin = &fixture.gremlin;
        assert_contains(error, CAPTURED);
        let requests = backend.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 3);
        assert!(requests[2].0.ends_with(prompt));
        let mut expected = a_messages;
        expected.push(Message::user(&b_prompt));
        expected.push(Message::user(&requests[2].0));
        assert_json_eq(&requests[2].1, expected);
        assert_eq!(conversation(gremlin, 1).await, a_json);
        assert_eq!(conversation(gremlin, 2).await, b_json);
    }

    named_cases! { assert_cancelled_chat_recovery;
        cancelled_chat_next_turn_replays_each_message_once: false;
        cancelled_chat_retry_preserves_signed_history_and_turn_local_artifact: true;
    }

    async fn capture_dispatch(name: &str, stage: &str, replacement: Option<&str>) {
        let stage = AgentBuilder::new(stage)
            .prompt("hi")
            .option("model", "old-prepared-model")
            .build()
            .unwrap();
        let mut fixture = RunFixture::new(
            GremlinBuilder::new([stage])
                .model("cmd/run-agent-old-default")
                .build(),
        );
        let gremlin = &mut fixture.gremlin;
        gremlin.runtime_config.default_task_models = None;
        gremlin.runtime_config.resolved_model_selection =
            replacement.map(|_| ResolvedModelSelection {
                requested: "profile/replacement".into(),
                default_model: "cmd/run-agent-new-default".into(),
                stage_models_exact: [("review-exact".into(), "cmd/run-agent-new-exact".into())]
                    .into(),
                stage_models_prefix: [("review-".into(), "cmd/run-agent-new-prefix".into())].into(),
                task_models: None,
            });
        let backend = usage_backend(UsageMode::Capture, CmdOutcome::Success);
        let spec = format!("cmd/{}", replacement.unwrap_or("run-agent-old-default"));
        install_test_backend(&spec, backend.clone());
        let node = gremlin.definition.next_stage().await.unwrap();
        let invocation = StageInvocation::enter(
            gremlin.id.as_str(),
            &crate::executor::stage_boundary::stage_path(&[], node.name()),
            "agent",
        );
        let error = fixture.execute(&node, &invocation, "").await.unwrap_err();
        assert!(error.to_string().contains(CAPTURED), "case {name}: {error}");
        let params = backend.captured.lock().unwrap().take().unwrap();
        let expected = replacement.unwrap_or("old-prepared-model");
        assert_eq!(params.model.as_deref(), Some(expected), "case {name}");
        if replacement.is_some() {
            let selector = params.task_models.expect("replacement installs a selector");
            let parent = task_model(Scripted::new([]).erase("replacement-parent"));
            // A cmd fallback's error exposes the selected full spec.
            let selected = selector.model_for(TaskKind::Implement, &parent).await;
            let error = selected.unwrap_err();
            assert!(error.contains(&spec), "case {name}: {error}");
        } else {
            assert!(
                params.task_models.is_none(),
                "case {name}: unexpected task models"
            );
        }
    }

    named_cases! { capture_dispatch;
        replacement_default_overrides_prepared_model_at_dispatch: "writer", Some("run-agent-new-default");
        replacement_exact_overrides_prepared_model_at_dispatch: "review-exact", Some("run-agent-new-exact");
        replacement_prefix_overrides_prepared_model_at_dispatch: "review-leaf", Some("run-agent-new-prefix");
        no_replacement_preserves_prepared_model_at_dispatch: "writer", None;
    }
}
