# agent — Agent loop subsystem

The core turn-by-turn agent orchestration: stream a model completion, execute any tool calls, fold the result into conversation history, and either loop for another turn or signal completion via the `Done` tool. This is the heart of every agent stage, every Task child, and every Fork clone.

## Module map

```
agent_loop.rs       Main orchestrator: run_agent_loop / run_agent_loop_core
                    + LoopState, StreamTurnOutcome, ToolJob, retry/backoff
stream_consume.rs   Drive the SSE/JSON-lines stream to completion
                    (consume_stream_events)
turn_flow.rs        Post-turn resolution: handle_done_decision,
                    handle_empty_turn, commit_turn_to_history,
                    fold_turn_usage, emit_turn_artifacts
done_helpers.rs     Build the Done action-ledger + tool_result user message
interactive.rs      Pause / interactive-session state machine
                    (interactive_loop, await_interactive_turn)
system_prompts.rs   Agent/task/fork system prompts + chat preamble helpers.
task.rs             Task runner factory: make_task_runner, task id chains
task_models.rs      Per-TaskKind model overrides (task-models config)
```

## Architecture

`run_agent_loop_core` (agent_loop.rs) is the main while-loop:

```
LoopState::run_agent_loop_core
  ├─ LoopState::stream_turn               // one model completion turn
  │   ├─ prepare_stream_request            // build messages
  │   ├─ launch_model_stream               // error-handling + retry
  │   └─ consume_stream_events             // return stream output, interrupt, or retry
  ├─ LoopState::pause_interrupted_turn    // accept commands after recording partial history
  └─ LoopState::execute_tools             // batch tool execution
      ├─ collect_tool_jobs                 // validate + build ToolJob list
      ├─ dispatch_tool_jobs                // live starts/results with cancel
      └─ record_tool_results               // ordered history + prompt roll-forward
```

Dispatch publishes an empty `ToolOutputChunk` after each admitted call acquires a permit, then one `ToolResult` on its individual completion. Queued and over-cap calls never announce a start. Cancellation or execution retirement interrupts execution and event delivery. Outcomes remain in request order for full-fidelity history and accounting; live completion order does not change durable recording. `ToolResult` carries the
handler-owned display unchanged, independently of the full model-facing text
recorded in conversation history. Displays retain line breaks and select which
end matters, with an optional outcome note; the loop does not interpret them.

After each tool batch, `turn_flow.rs` functions handle turn resolution:
- `handle_done_decision` — inspect tool calls for a `Done` signal
- `handle_empty_turn` — act on a turn with no tool calls
- `commit_turn_to_history` — append assistant turn to conversation

## Key types

- **`LoopState`** — mutable state carried through each turn: conversation handle, usage accumulators, turn counter, timeout backoff schedule, and the `event_payload_id` used in structured event payloads. A nonempty payload id also enables live output; `route.corr_id` independently controls routing.
- **`LoopOpts`** — immutable per-run options: `tool_filter`, `temperature`, `max_tokens`, `extra`, `tool_mode`, `preserve_reasoning_in_history`.
- **`RunContext`** — everything the caller (backend/executor) wires in: `RunParams`, sandbox roots, prefix, timeout, and artifact expectation budget.
- **`ToolJob`** — a single tool call queued for execution: `ToolCall` + `CallId` + `ToolName`. Dispatched concurrently with cancellation racing.
- **`StreamTurnOutcome`** — distinguishes a completed `StreamTurnOutput` from an interruption, retry, or terminal error. An interruption carries only partial text and sealed reasoning; the loop records it before entering interactive mode.

## Task subsystem

`task.rs` builds the `TaskFn` closure wired into `AgentLoopRuntime.task_fn` before the turn loop starts. Each Task invocation:

1. Checks depth vs `MAX_DEPTH` (3)
2. Optionally swaps the model via `TaskModelSelector` (per-kind overrides from `task-models` config)
3. Builds a child loop via `run_agent_loop_nested`
4. Returns the child's text result as a `ToolOutcome`

Task id chains (`[task.a3f1.b72e]`) are monotonic 16-bit hex segments. Siblings share one depth level — only genuine nesting increments the bound.

## Conventions

- **Free functions over methods.** `stream_consume.rs` and `turn_flow.rs` are free functions that accept `&mut LoopState`. They access `LoopState` fields through `pub(super)` visibility. This keeps concerns in separate files without splitting `LoopState` methods across them.
- **Cancellation awareness.** Every async point races against `CancelToken`. `send_stream_event_checked` propagates cancellation via `?` so callers unwind cleanly.
- **Retry.** `retry_backoff` sleeps with cancellation awareness. The inner loop retries 429s/transients at the turn boundary before exhausting.
- **No stderr for agent talk.** Assistant prose and reasoning travel through structured `StreamChunk` and `ReasoningChunk` events, never raw stderr. The log hook carries tool, result, and lifecycle lines.