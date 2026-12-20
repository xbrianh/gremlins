//! Scratchpads are private disposable storage available through ordinary agent tools.
#![allow(clippy::await_holding_lock)]

use super::{
    gremlin::Gremlin, run_agent::run_agent, stage_boundary::StageInvocation,
    test_harness::GremlinBuilder,
};
use crate::{
    builders::AgentBuilder,
    clients::{
        agent::scripted::{
            bash_call, reply_turn, request_tool_results, scripted_turn, write_call,
            ScriptedBackend, ScriptedModel,
        },
        cancel::CancelToken,
        client::install_test_backend,
    },
    definition::StaticDefinition,
    model_uri::ModelURI,
};
use serde_json::json;
use std::{fs, sync::Arc};

struct InterruptedBackend {
    script: ScriptedModel,
    first: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl crate::clients::backend::Backend for InterruptedBackend {
    async fn run(
        &self,
        params: crate::clients::backend::RunParams,
        interactive: crate::clients::InteractiveSession,
    ) -> Result<crate::clients::protocol::CompletedRun, crate::clients::backend::ClientError> {
        let cancel = params.cancel_token.clone().unwrap();
        let completed = ScriptedBackend(self.script.clone())
            .run(params, interactive)
            .await?;
        if self.first.swap(false, std::sync::atomic::Ordering::SeqCst) {
            cancel.cancel();
        }
        Ok(completed)
    }

    fn model(&self) -> &str {
        "scratchpad-interrupted"
    }
}

fn install(script: &ScriptedModel) -> String {
    let spec = format!("openai/scratchpad-{}", super::state::token_hex(8));
    install_test_backend(
        &ModelURI::parse(&spec).unwrap().to_string(),
        Arc::new(ScriptedBackend(script.clone())),
    );
    spec
}

async fn stage(run: &mut Gremlin, name: &str) -> Result<(), super::RunError> {
    run.cancel_token = Some(CancelToken::new());
    run.state.patch(
        &[],
        json!({"cursor": {"name": name, "type": "agent", "done": false}})
            .as_object()
            .unwrap(),
    );
    let node = StaticDefinition::stub().convert_stage(
        AgentBuilder::new(name)
            .prompt("Use the provided temporary storage and finish.")
            .build()
            .unwrap(),
    );
    let invocation = StageInvocation::enter(run.id.as_str(), name, "agent");
    run_agent(&node, run, &invocation, None, None).await
}

#[tokio::test]
async fn scratchpad_tools_and_cleanup_for_pipeline_and_chat() {
    for chat in [false, true] {
        let builder = GremlinBuilder::new([]).random_id();
        let (sandbox, mut run) = if chat {
            builder.build()
        } else {
            builder.worktree().build()
        };
        run.project_root = sandbox.join("project");
        fs::create_dir_all(&run.project_root).unwrap();
        fs::create_dir_all(sandbox.join("config")).unwrap();
        fs::write(
            sandbox.join("config/settings.yaml"),
            "scratchpad:\n  clear-after-chat-turn: false\n  clear-after-pipeline-stage: false\n",
        )
        .unwrap();
        let settings = crate::config::Config::load().unwrap();
        run.runtime_config.clear_scratchpad = if chat {
            settings.clear_scratchpad_after_chat_turn()
        } else {
            settings.clear_scratchpad_after_pipeline_stage()
        };
        if chat {
            run.state
                .patch(&[], json!({"kind": "chat"}).as_object().unwrap());
        }
        let path = run.ensure_scratchpad().unwrap();
        assert!(!path.starts_with(run.cwd()));
        let script = ScriptedModel::from_turns(
            "scratchpad-tools",
            [
                scripted_turn([bash_call(
                    "shell-write",
                    "printf shell > \"$GREMLINS_SCRATCHPAD/shell.txt\"",
                )]),
                scripted_turn([write_call("tool-write", path.join("tool.txt"), "tool")]),
                reply_turn("Temporary files are ready.", "done"),
            ],
        );
        let spec = install(&script);
        run.runtime_config.resolved_model_selection = None;
        run.runtime_config.stage_models_prefix = [(String::new(), spec)].into_iter().collect();
        stage(&mut run, if chat { "chat-0001" } else { "work" })
            .await
            .unwrap();
        assert_eq!(fs::read_to_string(path.join("shell.txt")).unwrap(), "shell");
        assert_eq!(fs::read_to_string(path.join("tool.txt")).unwrap(), "tool");
        let requests = script.requests();
        assert!(format!("{:?}", requests[0]).contains(path.to_str().unwrap()));
        run.clean(true).await;
        assert!(!path.exists());
    }
}

#[tokio::test]
async fn scratchpad_clearing_between_pipeline_stages_and_chat_turns() {
    for (chat, settings_yaml, fail_first, same_stage, expected) in [
        (false, "{}", false, false, false),
        (false, "{}", true, true, true),
        (false, "{}", true, false, false),
        (
            false,
            "scratchpad: {clear-after-pipeline-stage: false}",
            false,
            false,
            true,
        ),
        (true, "{}", false, false, true),
        (
            true,
            "scratchpad: {clear-after-chat-turn: true}",
            false,
            false,
            false,
        ),
    ] {
        let (sandbox, mut run) = GremlinBuilder::new([]).random_id().build();
        run.project_root = sandbox.join("project");
        fs::create_dir_all(&run.project_root).unwrap();
        fs::create_dir_all(sandbox.join("config")).unwrap();
        fs::write(sandbox.join("config/settings.yaml"), settings_yaml).unwrap();
        let settings = Arc::new(crate::config::Config::load().unwrap());
        run.runtime_config = super::gremlin::RuntimeConfig::snapshot(settings.clone(), None);
        if chat {
            run.runtime_config.clear_scratchpad = settings.clear_scratchpad_after_chat_turn();
        }
        if chat {
            run.state
                .patch(&[], json!({"kind": "chat"}).as_object().unwrap());
        }
        let script = ScriptedModel::from_turns(
            "scratchpad-clearing",
            [
                scripted_turn([bash_call(
                    "write",
                    "printf remembered > \"$GREMLINS_SCRATCHPAD/note\"",
                )]),
                reply_turn("Stored the temporary note.", "done"),
                scripted_turn([bash_call(
                    "inspect",
                    "if test -f \"$GREMLINS_SCRATCHPAD/note\"; then echo present; else echo absent; fi",
                )]),
                reply_turn("Checked temporary storage.", "done"),
            ],
        );
        let spec = install(&script);
        run.runtime_config.resolved_model_selection = None;
        run.runtime_config.stage_models_prefix = [(String::new(), spec)].into_iter().collect();
        if fail_first {
            install_test_backend(
                &ModelURI::parse(run.runtime_config.stage_models_prefix.get("").unwrap())
                    .unwrap()
                    .to_string(),
                Arc::new(InterruptedBackend {
                    script: script.clone(),
                    first: true.into(),
                }),
            );
        }
        let first = stage(&mut run, if chat { "chat-0001" } else { "first" }).await;
        assert_eq!(first.is_err(), fail_first, "{first:?}");
        if fail_first {
            // Reopen the persisted conversation, just as a resumed run does.
            run.state = super::state::StateData::open(run.id.as_str()).unwrap();
            run.resume_cursor = Some(json!([]));
        }
        // The OS may clear disposable directories between requests. A turn
        // must restore the directory before tools run again.
        if !expected && !fail_first {
            fs::remove_dir(run.ensure_scratchpad().unwrap()).unwrap();
        }
        stage(
            &mut run,
            if chat {
                "chat-0002"
            } else if same_stage {
                "first"
            } else {
                "second"
            },
        )
        .await
        .unwrap();
        let requests = script.requests();
        let results = request_tool_results(&requests[3]).join("\n");
        assert!(
            results.contains(if expected { "present" } else { "absent" }),
            "{results}"
        );
        run.clean(true).await;
    }
}
