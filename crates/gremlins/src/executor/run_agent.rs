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
#[cfg(test)]
use crate::clients::client::ModelURI;
#[cfg(test)]
use crate::clients::compaction::ResolvedRequestContext;
use crate::clients::protocol::UsageStats;
use crate::config;
use crate::definition::ExecutorStage;
use crate::events::{emit_corr_event, EventContext, EventKind, EventRoute};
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
use crate::executor::state::contracts::Checkout;
use crate::executor::{stage_failed, RunError};
use crate::task_kind::TaskKind;
use indexmap::IndexMap;
use rig_core::completion::Message;

// ---------------------------------------------------------------------------
// Agent
// ---------------------------------------------------------------------------

pub(super) fn pipeline_conversation_uri(loop_iter: &str, stage_path: &str) -> String {
    let key = serde_json::to_vec(&(loop_iter, stage_path)).expect("string tuple serializes");
    // Preserve existing recoverable checkpoint names; hash only names that
    // would exceed the filesystem component limit (including `.json`).
    let key: String = if key.len() <= (255 - ".json".len()) / 2 {
        key.iter().map(|byte| format!("{byte:02x}")).collect()
    } else {
        use sha2::{Digest, Sha256};
        format!("sha256-{:x}", Sha256::digest(key))
    };
    format!("artifact://agent-conversation/{key}.json")
}

async fn pipeline_history(
    store: &dyn crate::executor::state::contracts::StateStore,
    uri: &str,
) -> Result<Option<Vec<Message>>, RunError> {
    match store.content(uri, None).await {
        Ok(json) => {
            let messages = messages_from_conversation(&json).map_err(|error| {
                RunError::Message(format!("conversation artifact {uri} unparseable: {error}"))
            })?;
            Ok((!messages.is_empty()).then_some(messages))
        }
        Err(error)
            if error
                .downcast_ref::<crate::executor::state::contracts::MissingArtifact>()
                .is_some() =>
        {
            Ok(None)
        }
        Err(error) => Err(RunError::Message(format!(
            "failed to read conversation artifact {uri}: {error}"
        ))),
    }
}

struct CommandUsageBackend<'a> {
    provider: &'a str,
    model: &'a str,
    agent_name: &'a str,
}

fn publish_cmd_aggregate(
    result: &Result<crate::clients::protocol::CompletedRun, ClientError>,
    corr_id: &crate::events::CorrId,
    backend: CommandUsageBackend<'_>,
) {
    let (usage, cost_usd) = match result {
        Ok(completed) => (completed.token_usage.as_ref(), completed.cost_usd),
        Err(_) => (None, None),
    };
    let stage_run_id = corr_id.stage_run_id().unwrap_or("unknown");
    let aggregate = crate::events::ModelCallUsage::stage_aggregate(
        stage_run_id,
        backend.provider,
        backend.model,
        backend.agent_name,
        result.is_ok(),
        usage.unwrap_or(&UsageStats::default()),
        cost_usd,
    );
    if let Some(usage) = aggregate {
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

#[cfg(test)]
pub(crate) async fn run_agent(
    node: &ExecutorStage,
    gremlin: &mut Gremlin,
    invocation: &crate::executor::stage_boundary::StageInvocation,
    enclosing_model: Option<&ModelURI>,
    enclosing_task_models: Option<&IndexMap<String, String>>,
) -> Result<(), RunError> {
    let client = gremlin.resolve_agent_client(node, enclosing_model).await;
    run_agent_with_client(node, gremlin, invocation, client, enclosing_task_models).await
}

pub(crate) async fn run_agent_with_client(
    node: &ExecutorStage,
    gremlin: &mut Gremlin,
    invocation: &crate::executor::stage_boundary::StageInvocation,
    client: Result<super::model_resolution::AgentClient, RunError>,
    enclosing_task_models: Option<&IndexMap<String, String>>,
) -> Result<(), RunError> {
    let ExecutorStage::Agent {
        stage: agent,
        model: _stage_model,
        task_models: stage_task_models,
        ..
    } = node
    else {
        unreachable!("run_agent is only called for agent stages")
    };

    // Chat turns publish their stage run identity before TurnStarted. If setup
    // fails before we take that prepared session, revoke it rather than leaving
    // the announced execution live. Pipeline sessions are not published yet.
    let is_chat = gremlin.state.read_str("kind") == "chat";
    let stage_path = gremlin.state.read_str("model_stage_path");
    let pipeline_uri = (!is_chat && !stage_path.is_empty())
        .then(|| pipeline_conversation_uri(&gremlin.loop_iter, &stage_path));
    if gremlin.resume_cursor.is_none() {
        if let Some(uri) = &pipeline_uri {
            // A fresh execution owns this structural slot even if setup or the
            // backend stops before it can save a replacement checkpoint.
            let uri = crate::artifacts::uri::Uri::parse(uri)
                .map_err(|error| stage_failed(&agent.name, error))?;
            gremlin
                .state
                .write_into_registry(&uri, "[]")
                .await
                .map_err(|error| stage_failed(&agent.name, error))?;
        }
    }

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

    let client = match client {
        Ok(client) => client,
        Err(error) => {
            if is_chat {
                gremlin.discard_prepared_interactive_session();
            }
            return Err(error);
        }
    };
    let super::model_resolution::AgentClient {
        client,
        preparation,
    } = client;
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
    let loop_iter = gremlin.loop_iter.clone();

    let (
        mut prepared,
        Checkout {
            store: local_registry,
            artifact_dir,
        },
    ) = match preparation {
        Some(preparation) => preparation,
        None => {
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

            let prepared = prepare_agent(
                agent,
                gremlin.state.store_ref(),
                local_registry.as_ref(),
                &loop_iter,
                &framework_subs,
            )
            .await
            .map_err(|e| agent_prepare_err(e, &agent.name))?;
            (
                prepared,
                Checkout {
                    store: local_registry,
                    artifact_dir,
                },
            )
        }
    };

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
                if e.downcast_ref::<crate::executor::state::contracts::MissingArtifact>()
                    .is_some() => {}
            Err(e) => {
                return Err(RunError::Message(format!(
                    "failed to read current-turn conversation artifact {cur_uri}: {e}"
                )));
            }
        }

        (!all_msgs.is_empty()).then_some(all_msgs)
    } else if gremlin.resume_cursor.is_some() {
        // The dispatcher consumes pending frames; the structural key, not the
        // remaining cursor or a retry attempt, identifies this leaf's history.
        match &pipeline_uri {
            Some(uri) => pipeline_history(gremlin.state.store_ref(), uri).await?,
            None => None,
        }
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
    let usage_history = if is_chat && is_native {
        gremlin
            .usage_ledger()
            .map_err(|error| RunError::Message(format!("session_chat usage journal: {error}")))?
            .conversational_records(gremlin.id.as_str())
    } else {
        Vec::new()
    };
    let accounting = crate::executor::accounting::AccountingCollector::start(
        gremlin.id.as_str(),
        gremlin.state.store_handle(),
    )
    .map_err(|error| stage_failed(&agent.name, error))?;
    let params = RunParams {
        defer_done: is_chat || is_native,
        event_model: None,
        output_corr_id: corr_id.clone(),
        usage_history,
        prompt: prepared.user_prompt(),
        label: prepared.name.clone(),
        model: Some(client.model().to_string()),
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
            model: Some(client.to_string()),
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
        let run_result = client.run(params, interactive).await;
        if !is_native {
            publish_cmd_aggregate(
                &run_result,
                &corr_id,
                CommandUsageBackend {
                    provider: client.provider(),
                    model: &effective_model,
                    agent_name: &agent.name,
                },
            );
        }
        accounting
            .flush()
            .await
            .map_err(|error| RunError::accounting_failed(&prepared.name, error))?;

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

        if let Some(pipeline_uri) = &pipeline_uri {
            if let Some(conversation) = &completed.conversation {
                let json = serde_json::to_string(&conversation.messages())
                    .map_err(|error| stage_failed(&prepared.name, error))?;
                let uri = crate::artifacts::uri::Uri::parse(pipeline_uri)
                    .map_err(|error| stage_failed(&prepared.name, error))?;
                gremlin
                    .state
                    .write_into_registry(&uri, &json)
                    .await
                    .map_err(|error| stage_failed(&prepared.name, error))?;
            }
        }

        if gremlin
            .cancel_token
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return Err(RunError::Cancelled);
        }

        // Backends normally report failure as ClientError (including Bail).
        // A completed nonzero result is still failure, not permission to publish;
        // return a stage error so the enclosing sequence retains its retry policy.
        if completed.exit_code != 0 {
            return Err(RunError::stage_failed(
                &prepared.name,
                format!("agent exited with status {}", completed.exit_code),
            ));
        }
        let produced_keys = commit_agent(&prepared, local_registry.as_ref())
            .await
            .map_err(|error| agent_commit_err(error, &prepared.name))?;

        if gremlin
            .cancel_token
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return Err(RunError::Cancelled);
        }
        // Publish outputs and progress in one durable snapshot.
        gremlin
            .state
            .store_ref()
            .publish_stage_outputs_cancellable(
                local_registry.as_ref(),
                &produced_keys,
                &crate::executor::state::progress::primitive_cursor_path(gremlin.state.store_ref()),
                gremlin.cancel_token.clone(),
            )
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
#[path = "agent_resume_tests.rs"]
mod agent_resume_tests;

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
    use crate::events::CorrId;
    use crate::executor::stage_boundary::StageInvocation;
    use crate::executor::state::StateData;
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
            &CorrId::new()
                .with_run(gremlin.id.as_str())
                .with_stage("command"),
            CommandUsageBackend {
                provider: "cmd",
                model: "test",
                agent_name: "command",
            },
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

        {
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
                &invocation.corr_id(),
                CommandUsageBackend {
                    provider: "cmd",
                    model: "test",
                    agent_name: "command",
                },
            );
            collector.flush().await.unwrap();
            assert_eq!(commits.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn chat_usage_adds_delta_without_mutating_it() {
        let baseline: UsageStats = serde_json::from_value(json!({
            "turns": 3, "prompt_tokens": 17, "completion_tokens": 0
        }))
        .unwrap();
        let local: UsageStats = serde_json::from_value(json!({
            "turns": 1, "prompt_tokens": 5, "cached_input_tokens": 2
        }))
        .unwrap();
        assert_json_eq(
            UsageStats::combine(Some(&baseline), Some(&local)).unwrap(),
            json!({"turns": 4, "prompt_tokens": 22, "completion_tokens": 0, "cached_input_tokens": 2}),
        );
        assert_eq!(local.turns, 1);
        assert_eq!(local.prompt_tokens, Some(5));
        assert!(UsageStats::combine(None, None).is_none());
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
            event_model: None,
            backend: None,
            temperature: None,
            max_tokens: None,
            extra: None,
            preserve_reasoning: None,
        }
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
            self.execute(&node, &invocation).await
        }

        async fn execute(
            &mut self,
            node: &ExecutorStage,
            invocation: &StageInvocation,
        ) -> Result<(), RunError> {
            let gremlin = &mut self.gremlin;
            run_agent(node, gremlin, invocation, None, None).await
        }

        async fn cancel_chat(&mut self, backend: &ChatCancellationBackend) -> Result<(), RunError> {
            let (node, invocation) = self.stage(2, CHAT_B).await;
            let token = crate::clients::cancel::CancelToken::new();
            self.gremlin.cancel_token = Some(token.clone());
            let (result, ()) = within(10, "backend must start and observe cancellation", async {
                tokio::join!(self.execute(&node, &invocation), async {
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

    fn assert_no_chat_balances(gremlin: &Gremlin) {
        for component in ["starting", "cmd", "outer"] {
            let field = ["session", "chat", component, "usage"].join("_");
            assert!(
                gremlin.state.read_field(&field).is_none(),
                "unexpected {field}"
            );
        }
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
        let records = gremlin
            .usage_ledger()
            .unwrap()
            .conversational_records(gremlin.id.as_str());
        records
            .iter()
            .filter_map(|record| record.usage.prompt_tokens)
            .reduce(|a, b| a + b)
    }

    fn prompt_usage(tokens: u64) -> crate::clients::protocol::UsageStats {
        UsageStats {
            turns: 1,
            prompt_tokens: Some(tokens),
            ..Default::default()
        }
    }

    async fn conversation(gremlin: &Gremlin, turn: usize) -> String {
        gremlin
            .state
            .content(&conversation_uri(turn), None)
            .await
            .unwrap()
    }

    const CAPTURED: &str = "deliberate run_agent dispatch capture";

    fn assert_failed_cmd_ledger(gremlin: &Gremlin) {
        let records = crate::executor::accounting_test_support::records(&gremlin.state.state_dir());
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(
            record.kind,
            crate::executor::accounting::UsageRecordKind::ReportedAggregate
        );
        assert!(!record.usage.reported);
        assert!(!record.usage.completed);
        assert_eq!(
            serde_json::to_value(&record.usage.usage).unwrap(),
            json!({"turns": 0})
        );
        assert_eq!(recorded_rows(gremlin).len(), 1);
        assert_eq!(recorded_rows(gremlin)[0]["turns"], 0);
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
            (UsageMode::Reported, CmdOutcome::Failure, 306),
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
            let result = fixture.execute(&node, &invocation).await;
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
            let rows = usage_rows(&path);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["stage_run_id"], expected.stage_run_id().unwrap());
        }
    }

    #[tokio::test]
    async fn failed_cmd_preserves_request_accounting_without_snapshot_aggregate() {
        let mut fixture = RunFixture::with_state(false, json!({}));
        fixture.backend(
            "cmd/failed-request-accounting",
            usage_backend(UsageMode::Reported, CmdOutcome::Failure),
        );
        let (node, invocation) = fixture.stage(1, CHAT_A).await;
        assert!(fixture.execute(&node, &invocation).await.is_err());
        assert_prompt_tokens("failed cmd requests", &fixture.gremlin, "token_usage", 306);
        let records =
            crate::executor::accounting_test_support::records(&fixture.gremlin.state.state_dir());
        assert_eq!(records.len(), 4);
        let aggregate = records
            .iter()
            .find(|record| record.usage.request_kind == "stage_aggregate")
            .unwrap();
        assert!(!aggregate.usage.reported);
        assert!(!aggregate.usage.completed);
        assert_eq!(aggregate.usage.usage.turns, 0);
        let events = fixture.rx.drain();
        assert!(done_events(&events).is_empty());
        assert!(events
            .iter()
            .any(|event| matches!(event.kind(), EventKind::ReportedAggregate { .. })));
    }

    #[tokio::test]
    async fn token_usage_on_another_run_corr_id_is_not_counted() {
        let mut fixture = RunFixture::with_state(true, json!({}));
        fixture.backend(
            "cmd/foreign-run-usage",
            usage_backend(UsageMode::Foreign, CmdOutcome::Failure),
        );
        let (node, invocation) = fixture.stage(1, CHAT_A).await;
        assert!(
            within(15, "foreign usage", fixture.execute(&node, &invocation))
                .await
                .is_err()
        );
        assert_failed_cmd_ledger(&fixture.gremlin);
    }

    #[tokio::test]
    async fn agent_lifecycle_logs_use_model_context_without_text_prefixes() {
        let mut fixture = RunFixture::with_state(true, json!({}));
        fixture.backend(
            "cmd/lifecycle-log-context",
            usage_backend(UsageMode::Command(true), CmdOutcome::Success),
        );
        let expected_model = fixture.gremlin.client.to_string();
        let (node, invocation) = fixture.stage(1, CHAT_A).await;
        within(
            15,
            "agent lifecycle logs",
            fixture.execute(&node, &invocation),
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

    #[tokio::test]
    async fn agent_lifecycle_context_uses_resolved_stage_uri_with_params() {
        for selection in ["default", "stage", "profile", "replacement"] {
            let spec = format!("cmd/lifecycle-{selection}?temperature=0.2,reasoning_effort=high");
            let stage = AgentBuilder::new("review-exact")
                .prompt("hi")
                .build()
                .unwrap();
            let default_spec = if selection == "default" {
                spec.as_str()
            } else {
                "cmd/unselected-default"
            };
            let mut fixture =
                RunFixture::new(GremlinBuilder::new([stage]).model(default_spec).build());
            clear_model_selection(&mut fixture.gremlin);
            let backend = usage_backend(UsageMode::Command(true), CmdOutcome::Success);
            install_backend(&spec, backend);
            let mut node = fixture.gremlin.definition.next_stage().await.unwrap();
            match selection {
                "stage" => {
                    let ExecutorStage::Agent { model, .. } = &mut node else {
                        unreachable!()
                    };
                    *model = Some(ModelURI::parse(&spec).unwrap());
                }
                "profile" => {
                    fixture.gremlin.runtime_config.profile_stage_models_exact =
                        [(node.name().into(), spec.clone())].into();
                }
                "replacement" => {
                    let ExecutorStage::Agent { model, .. } = &mut node else {
                        unreachable!()
                    };
                    *model = Some(ModelURI::parse("cmd/unselected-declared-pin").unwrap());
                    fixture.gremlin.runtime_config.resolved_model_selection =
                        Some(ResolvedModelSelection {
                            requested: "profile/lifecycle".into(),
                            default_model: "cmd/unselected-replacement".into(),
                            stage_models_exact: [(node.name().into(), spec.clone())].into(),
                            stage_models_prefix: Default::default(),
                            task_models: None,
                        });
                }
                _ => {}
            }
            let run_id = fixture.gremlin.id.to_string();
            crate::events::set_run_log_level(&run_id, crate::events::RunLogLevel::Off);
            let result = crate::executor::run::run_stage(&node, &mut fixture.gremlin).await;
            crate::events::remove_run_log_level(&run_id);
            result.unwrap();
            let expected = ModelURI::parse(&spec).unwrap().to_string();
            let events = fixture.rx.drain();
            assert!(!events
                .iter()
                .any(|event| matches!(event.kind(), EventKind::LogLine { .. })));
            let boundaries: Vec<_> = events
                .iter()
                .filter(|event| matches!(event.kind(), EventKind::StageBoundary { .. }))
                .collect();
            assert_eq!(boundaries.len(), 2, "{selection}");
            assert_eq!(boundaries[0].corr_id(), boundaries[1].corr_id());
            for (event, expected_active) in boundaries.into_iter().zip([true, false]) {
                assert_eq!(
                    event.context().model.as_deref(),
                    Some(expected.as_str()),
                    "{selection}"
                );
                let EventKind::StageBoundary {
                    active,
                    stage,
                    stage_run_id,
                    ..
                } = event.kind()
                else {
                    unreachable!()
                };
                assert_eq!(*active, expected_active);
                assert_eq!(stage, node.name());
                assert_eq!(event.corr_id().stage_run_id(), Some(stage_run_id.as_str()));
            }
        }
    }

    #[tokio::test]
    async fn review_interpolated_model_preserves_provider_params_and_event_identity() {
        for case in ["interpolated", "empty", "replacement"] {
            let base =
                format!("anthropic/review-{case}-base?temperature=0.2,reasoning_effort=high");
            let expected_spec = if case == "interpolated" {
                "anthropic/review-effective?temperature=0.2,reasoning_effort=high".to_string()
            } else {
                base.clone()
            };
            let stage = AgentBuilder::new("review")
                .prompt("review {variant}")
                .option("variant", json!("review-effective"))
                .option(
                    "model",
                    json!(if case == "empty" { "" } else { "{variant}" }),
                )
                .build()
                .unwrap();
            let mut fixture = RunFixture::new(GremlinBuilder::new([stage]).model(&base).build());
            clear_model_selection(&mut fixture.gremlin);
            if case == "replacement" {
                fixture.gremlin.runtime_config.resolved_model_selection =
                    Some(ResolvedModelSelection {
                        requested: "profile/review".into(),
                        default_model: base.clone(),
                        stage_models_exact: Default::default(),
                        stage_models_prefix: Default::default(),
                        task_models: None,
                    });
            }
            install_backend(
                &expected_spec,
                usage_backend(UsageMode::Reported, CmdOutcome::Success),
            );
            let node = fixture.gremlin.definition.next_stage().await.unwrap();
            crate::executor::run::run_stage(&node, &mut fixture.gremlin)
                .await
                .unwrap();
            let expected = ModelURI::parse(&expected_spec).unwrap().to_string();
            let events = fixture.rx.drain();
            let boundaries: Vec<_> = events
                .iter()
                .filter(|event| matches!(event.kind(), EventKind::StageBoundary { .. }))
                .collect();
            assert_eq!(boundaries.len(), 2, "{case}");
            assert_eq!(boundaries[0].corr_id(), boundaries[1].corr_id(), "{case}");
            let logs: Vec<_> = events.iter().filter(|event| matches!(event.kind(), EventKind::LogLine { line, .. } if line.starts_with("agent:"))).collect();
            assert_eq!(logs.len(), 2, "{case}");
            for event in boundaries.iter().chain(logs.iter()) {
                assert_eq!(
                    event.context().model.as_deref(),
                    Some(expected.as_str()),
                    "{case}"
                );
                assert_eq!(
                    event.corr_id().stage_run_id(),
                    boundaries[0].corr_id().stage_run_id(),
                    "{case}"
                );
            }
        }
    }

    #[tokio::test]
    async fn review_preparation_is_captured_once_before_dispatch() {
        let base = "anthropic/review-capture-base?temperature=0.3,reasoning_effort=high";
        let effective = "anthropic/review-captured?temperature=0.3,reasoning_effort=high";
        let stage = AgentBuilder::new("review-capture")
            .prompt("review {variant}")
            .option("variant", json!("review-captured"))
            .option("model", json!("{variant}"))
            .build()
            .unwrap();
        let mut fixture = RunFixture::new(GremlinBuilder::new([stage]).model(base).build());
        clear_model_selection(&mut fixture.gremlin);
        let backend = usage_backend(UsageMode::Capture, CmdOutcome::Success);
        install_backend(effective, backend.clone());
        let mut node = fixture.gremlin.definition.next_stage().await.unwrap();
        let resolved = fixture
            .gremlin
            .resolve_agent_client(&node, None)
            .await
            .unwrap();
        assert_eq!(
            resolved.client.to_string(),
            ModelURI::parse(effective).unwrap().to_string()
        );
        let prepared = &resolved
            .preparation
            .as_ref()
            .expect("override prepared before boundary")
            .0;
        assert_eq!(prepared.model.as_deref(), Some("review-captured"));
        let invocation = StageInvocation::new_with_model(
            fixture.gremlin.id.as_str(),
            node.name(),
            &node,
            None,
            fixture.gremlin.state.store_handle(),
            Some(resolved.client.to_string()),
        );
        let ExecutorStage::Agent { stage, .. } = &mut node else {
            unreachable!()
        };
        stage
            .options
            .insert("variant".into(), json!("changed-after-boundary"));
        stage.prompts = vec!["changed prompt".into()];
        fixture.gremlin.runtime_config.profile_stage_models_exact =
            [(node.name().into(), "anthropic/not-announced".into())].into();
        assert!(run_agent_with_client(
            &node,
            &mut fixture.gremlin,
            &invocation,
            Ok(resolved),
            None
        )
        .await
        .is_err());
        let captured = backend.captured.lock().unwrap();
        let params = captured.as_ref().expect("installed backend dispatched");
        assert_eq!(params.model.as_deref(), Some("review-captured"));
        assert_eq!(
            params.event_model.as_deref(),
            Some(ModelURI::parse(effective).unwrap().to_string().as_str())
        );
        assert!(params.prompt.contains("review review-captured"));
        assert!(!params.prompt.contains("changed"));
    }

    #[tokio::test]
    async fn announced_client_survives_selection_changes_before_dispatch() {
        let spec = "cmd/announced-client?temperature=0.2";
        let stage = AgentBuilder::new("announced").prompt("hi").build().unwrap();
        let mut fixture = RunFixture::new(GremlinBuilder::new([stage]).model(spec).build());
        clear_model_selection(&mut fixture.gremlin);
        install_backend(
            spec,
            usage_backend(UsageMode::Command(true), CmdOutcome::Success),
        );
        let node = fixture.gremlin.definition.next_stage().await.unwrap();
        let client = fixture.gremlin.resolve_agent_client(&node, None).await;
        let expected = client.as_ref().unwrap().client.to_string();
        let invocation = crate::executor::stage_boundary::StageInvocation::new_with_model(
            fixture.gremlin.id.as_str(),
            node.name(),
            &node,
            None,
            fixture.gremlin.state.store_handle(),
            Some(expected.clone()),
        );
        // No backend exists for this new selection. Re-resolving at dispatch
        // would fail instead of running the client announced by the boundary.
        fixture.gremlin.runtime_config.profile_stage_models_exact =
            [(node.name().into(), "cmd/not-the-announced-client".into())].into();
        crate::executor::run::run_chat_stage_with_client(
            &node,
            &mut fixture.gremlin,
            invocation,
            Some(client),
        )
        .await
        .unwrap();
        let events = fixture.rx.drain();
        let boundaries: Vec<_> = events
            .iter()
            .filter(|event| matches!(event.kind(), EventKind::StageBoundary { .. }))
            .collect();
        assert_eq!(boundaries.len(), 2);
        for event in boundaries {
            assert_eq!(event.context().model.as_deref(), Some(expected.as_str()));
        }
    }

    fn done_events(
        events: &[crate::events::DispatchEvent<EventKind>],
    ) -> Vec<(CorrId, serde_json::Value)> {
        events
            .iter()
            .filter_map(|event| match event.kind() {
                EventKind::Done { .. } => {
                    let payload = serde_json::to_value(event.kind()).unwrap();
                    assert!(payload.get("usage").is_none(), "{payload}");
                    Some((event.corr_id().clone(), payload))
                }
                _ => None,
            })
            .collect()
    }

    #[derive(Default)]
    struct UsageEvents {
        terminal: usize,
        live: Vec<u64>,
    }

    fn usage_events(events: &[crate::events::DispatchEvent<EventKind>]) -> UsageEvents {
        let mut usage = UsageEvents::default();
        for event in events {
            match event.kind() {
                EventKind::Done { .. } => {
                    usage.terminal += 1;
                    continue;
                }
                EventKind::TokenUsage {
                    last_prompt_tokens, ..
                } => {
                    usage.live.push(last_prompt_tokens.unwrap());
                    continue;
                }
                _ => continue,
            }
        }
        usage
    }

    #[tokio::test]
    async fn chat_real_loop_correction_and_next_turn_usage() {
        within(30, "real loop correction and next turn", async {
            let mut fixture =
                RunFixture::with_state(true, json!({"token_usage": {"prompt_tokens": 900}}));
            let backend = usage_backend(
                UsageMode::Native(Some(fixture.gremlin.execution_inputs.clone())),
                CmdOutcome::Success,
            );
            fixture.backend("anthropic/session_chat-real-loop-usage", backend.clone());
            for (turn, tokens, native_tokens) in [(1, 180, 150), (2, 20, 170)] {
                let name = format!("real loop turn {turn}");
                let (node, invocation) = fixture.stage(turn, CHAT_A).await;
                fixture.execute(&node, &invocation).await.unwrap();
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
                assert_eq!(events.terminal, 1);
                assert_eq!(events.live.last(), Some(&if turn == 1 { 50 } else { 20 }));
                assert_eq!(native_prompt_tokens(gremlin), Some(native_tokens));
                assert_no_chat_balances(gremlin);
                fixture.reopen();
                assert_eq!(native_prompt_tokens(&fixture.gremlin), Some(native_tokens));
            }
            assert_eq!(*backend.locals.lock().unwrap(), [150, 20]);
            assert_eq!(*backend.baselines.lock().unwrap(), [0, 150]);
        })
        .await;
    }

    #[tokio::test]
    async fn native_done_waits_for_commit_and_accounting() {
        within(30, "native_done_waits_for_commit_and_accounting", async {
            // A failed commit must not publish Done, even after usage is recorded.
            for (is_chat, missing_output) in
                [(false, false), (true, false), (false, true), (true, true)]
            {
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
                let result = fixture.execute(&node, &invocation).await;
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
                    assert!(payload.get("usage").is_none());
                    assert!(payload["text"].is_string());
                    assert!(payload["summary"].is_string());
                }
                assert_eq!(done.len(), usize::from(!missing_output));
            }
        })
        .await;
    }

    #[tokio::test]
    async fn chat_corrupt_usage_history_fails_before_backend_request() {
        let mut fixture = RunFixture::with_state(true, json!({}));
        let backend = usage_backend(UsageMode::Capture, CmdOutcome::Success);
        fixture.backend("anthropic/session-chat-corrupt-history", backend.clone());
        std::fs::write(
            fixture
                .gremlin
                .state
                .state_dir()
                .join("usage_checkpoint.json"),
            b"not json",
        )
        .unwrap();
        let error = fixture.run(1).await.unwrap_err();
        assert_contains(error, "session_chat usage journal");
        assert!(backend.captured.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn chat_native_failure_flushes_corrected_and_task_usage_before_error() {
        within(30, "native failure accounting", async {
            let mut fixture = RunFixture::with_state(true, json!({}));
            for (outcome, turns) in [(CmdOutcome::Failure, 1), (CmdOutcome::Success, 2)] {
                let backend = usage_backend(UsageMode::Reported, outcome);
                fixture.backend("anthropic/session_chat-failed-usage", backend.clone());
                let result = fixture.run(1).await;
                let gremlin = &fixture.gremlin;
                assert_eq!(native_prompt_tokens(gremlin), Some(6 * turns));
                assert_no_chat_balances(gremlin);
                assert_prompt_tokens(
                    &format!("native failure accounting turn {turns}"),
                    gremlin,
                    "token_usage",
                    306 * turns,
                );
                if matches!(outcome, CmdOutcome::Failure) {
                    let error = result.unwrap_err();
                    assert_contains(error, CAPTURED);
                    assert_eq!(native_prompt_tokens(gremlin), Some(6));
                    assert_eq!(usage_events(&fixture.rx.drain()).terminal, 0);
                    // Reopening recovers the failed attempt from the ledger.
                    fixture.reopen();
                } else {
                    result.unwrap();
                    assert_eq!(*backend.baselines.lock().unwrap(), [6]);
                    assert_eq!(usage_events(&fixture.rx.drain()).terminal, 1);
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
            let name = "ledger native command native";
            {
                let mut fixture = RunFixture::with_state(true, json!({}));
                let totals = [6, 17, 23];
                let baselines = [0, 17];
                let spec = "anthropic/session-chat-balance";
                let cmd = "cmd/session-chat-balance";
                let backend = usage_backend(UsageMode::Reported, CmdOutcome::Success);
                install_backend(spec, backend.clone());
                let command = usage_backend(UsageMode::Command(true), CmdOutcome::Success);
                install_test_backend(cmd, command.clone());
                for (index, model) in [spec, cmd, spec].into_iter().enumerate() {
                    let turn = index + 1;
                    select_model(&mut fixture.gremlin, model);
                    fixture.run(turn).await.unwrap();
                    if turn == 2 {
                        persist_chat_conversation_turn(
                            fixture.gremlin.state.store_ref(),
                            turn,
                            &[Message::user(CHAT_A)],
                        )
                        .await
                        .unwrap();
                    }
                    assert_eq!(native_prompt_tokens(&fixture.gremlin), Some(totals[index]));
                    assert_no_chat_balances(&fixture.gremlin);
                    fixture.reopen();
                    assert_eq!(native_prompt_tokens(&fixture.gremlin), Some(totals[index]));
                }
                let gremlin = &fixture.gremlin;
                // Command backends intentionally receive no native chat history;
                // a zero baseline does not mean persisted records are missing.
                assert_eq!(*command.baselines.lock().unwrap(), [0]);
                assert_eq!(
                    usage_events(&fixture.rx.drain()).terminal,
                    totals.len(),
                    "{name}: Done count"
                );
                assert_eq!(
                    *backend.baselines.lock().unwrap(),
                    baselines,
                    "{name}: baselines"
                );
                assert_no_chat_balances(gremlin);
                assert_eq!(
                    native_prompt_tokens(gremlin),
                    Some(totals[2]),
                    "{name}: native balance"
                );
            }
        })
        .await;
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
        cmd_failure_ignores_live_usage_snapshots: CmdOutcome::Failure, true;
        cmd_failure_without_usage_preserves_balances_and_has_zero_row: CmdOutcome::Failure, false;
        cmd_cancellation_ignores_live_usage_snapshots: CmdOutcome::Cancelled, true;
        cmd_cancellation_without_usage_preserves_balances_and_has_zero_row: CmdOutcome::Cancelled, false;
    }

    async fn assert_cmd_usage_outcome(name: &str, outcome: CmdOutcome, snapshots: bool) {
        use CmdOutcome::*;
        let spec = format!("cmd/usage-{name}");
        let succeeds = matches!(outcome, Success);
        let mut fixture = RunFixture::with_state(true, json!({}));
        fixture.backend(&spec, usage_backend(UsageMode::Command(snapshots), outcome));
        let (node, invocation) = fixture.stage(1, CHAT_A).await;
        let result = within(15, name, fixture.execute(&node, &invocation)).await;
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
        assert_no_chat_balances(gremlin);
        if succeeds && snapshots {
            assert_eq!(
                recorded_rows(gremlin),
                [json!({
                    "stage": "chat-0001", "run_id": gremlin.id.as_str(),
                    "stage_run_id": invocation.stage_run_id,
                    "turns": 2, "prompt_tokens": 11,
                    "completion_tokens": 7, "cached_input_tokens": 0, "reasoning_tokens": 3
                })],
                "{name}: stage usage row"
            );
        } else if !succeeds {
            assert_failed_cmd_ledger(gremlin);
        }
        let events = fixture.rx.drain();
        let done = done_events(&events);
        let expected = (
            invocation.corr_id(),
            json!({"type": "done", "text": "cmd usage reply", "summary": ""}),
        );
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
        let mut fixture = RunFixture::with_state(chat, json!({}));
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
        let run = fixture.execute(&node, &invocation);
        let result = within(15, "command stage timed out", run).await;
        if succeeds {
            result.unwrap();
        } else {
            assert_contains(result.unwrap_err(), "exited 7");
        }
        let gremlin = &fixture.gremlin;
        assert_no_chat_balances(gremlin);
        if !succeeds {
            assert_eq!(balance(gremlin, "token_usage"), json!({"turns": 0}));
            assert_failed_cmd_ledger(gremlin);
        }
        let done = done_events(&fixture.rx.drain());
        let payload = json!({"type": "done", "text": "actual command reply", "summary": ""});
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
        let error = fixture.execute(&next, &invocation).await.unwrap_err();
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
        let spec = format!("cmd/{}", replacement.unwrap_or("old-prepared-model"));
        install_test_backend(&spec, backend.clone());
        let node = gremlin.definition.next_stage().await.unwrap();
        let invocation = StageInvocation::enter(
            gremlin.id.as_str(),
            &crate::executor::stage_boundary::stage_path(&[], node.name()),
            "agent",
        );
        let error = fixture.execute(&node, &invocation).await.unwrap_err();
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
