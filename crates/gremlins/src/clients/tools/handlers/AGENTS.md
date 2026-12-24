# clients/tools/handlers/ — concrete tool implementations

Each tool is a struct that implements the `ToolHandler` trait (defined in
`clients/tools/registry.rs`). The runtime layer in `clients/tools/` owns
gate/validate/audit/dispatch; these handlers own only the tool's actual
behavior. Every handler is a zero-sized struct (no state), registered in
`default_registry()`.

When adding a tool: create the handler file, implement `ToolHandler`
(at minimum `invoke`), register it in `mod.rs::default_registry`, and add
its `ToolSpec` to `tool_specs.rs::TOOL_SPECS`. The schema, validation, and
model-facing definition are all derived from the `ToolSpec` table — the
handler itself only needs to implement the trait methods that differ from
the defaults.

## File map

| File | Tool | Notes |
|---|---|---|
| `mod.rs` | — | Module declarations and `default_registry()` — the single place all 12 handlers are wired into a `ToolRegistry`. |
| `bash.rs` | Bash | Shell command execution. Owns process groups and timeout enforcement, stdout/stderr live streaming with `LineScanner`, and environment injection via `apply_env_to_command`. Persists command output through the runtime's command-stream handle and returns capped previews with `bash://<id>` references; keeps dispatch capping disabled and returns structured `Succeeded`, `Failed`, `TimedOut`, or `Running` status independently of the preview text. |
| `done.rs` | Done | Completion signal. Returns its `summary` argument as prose. The only handler with `completion() == true` — the loop consults this to detect turn-end. |
| `edit.rs` | Edit | Batched file editing. `parse_edits` normalizes input formats, `apply_edits` applies chained search-and-replace with scope disambiguation, `render_success` produces context windows around changes, `edit_not_found_diagnostic` generates divergence reports for failed matches. The only handler with `repair_args()`. |
| `glob.rs` | Glob | File globbing. Wraps the `glob` crate with sandbox-aware path resolution. |
| `grep.rs` | Grep | Regex search over files or `bash://<id>` command output. Walks directories, skips binaries, collects matches with configurable context lines, merges overlapping blocks, and separates non-contiguous results. Command results retain the literal URI path. |
| `landscape.rs` | Landscape | File/directory structural outline. Delegates to `gremlins-landscape` for the tree-formatted output. |
| `mischief.rs` | Mischief | Gremlin Markdown definition reference. Session-only (catalog policy). Returns the full DSL reference document. |
| `read.rs` | Read | File or `bash://<id>` command-output reading with 1-based line number prefixes. Supports offset/limit pagination and continuation hints for both sources. Has a larger `display_truncation` (500) because its body is a focal artifact. |
| `skills.rs` | LoadSkill | Chat-only skill loading. Returns the shared rendered body, directory, and bundled files with a keyed retained-content item; the agent loop records retention in request order for the next request and across compaction. Duplicate loads acknowledge briefly and re-retain the full item. Explicit `recall: true` returns the conversation-owned original rendering without catalog lookup, execution, re-retention, or recency changes. |
| `task.rs` | Task | Fan-out worker delegation. Dispatches `Fork`/`Scout`/`Implement` tasks via the `task_fn` callback, which spawns nested agent loops. Implements `max_per_message()` to return `TASK_MAX_PER_TURN` (8). |
| `websearch.rs` | WebSearch | Web page fetching via curl. Chat-only. Formats truncated page text. |
| `write.rs` | Write | File writing. Creates or overwrites files, creating parent directories as needed. Sandbox-checked via `sandbox_check()`. |

## Trait method defaults vs per-tool overrides

Most trait methods keep their defaults. Here's what each handler overrides:

| Handler | Overrides |
|---|---|
| `BashTool` | `title_detail`, `secondary_args`, `sandbox_check`, `output_cap`, `invoke` |
| `DoneTool` | `completion`, `title_detail`, `invoke` |
| `EditTool` | `title_detail`, `sandbox_check`, `repair_args`, `invoke` |
| `GlobTool` | `title_detail`, `secondary_args`, `sandbox_check`, `output_cap`, `output_marker`, `invoke` |
| `GrepTool` | `title_detail`, `secondary_args`, `sandbox_check`, `output_cap`, `output_marker`, `invoke` |
| `LandscapeTool` | `title_detail`, `sandbox_check`, `output_cap`, `invoke` |
| `MischiefTool` | `invoke` |
| `ReadTool` | `title_detail`, `secondary_args`, `display_truncation`, `sandbox_check`, `output_cap`, `invoke` |
| `LoadSkillTool` | `invoke` |
| `TaskTool` | `title_detail`, `max_per_message`, `invoke` |
| `WebSearchTool` | `title_detail`, `secondary_args`, `output_cap`, `invoke` |
| `WriteTool` | `title_detail`, `sandbox_check`, `invoke` |

## Presentation

`title_detail` supplies the primary `key=value` detail. `secondary_args`
supplies full, ordered secondary args. Together they form the shared call
string used by titles, logs, and tool-event matching. String values are always
fully debug quoted; handlers do not apply per-string secondary truncation. `str_detail`, `push_str_arg`, and
`push_u64_arg` in `registry.rs` provide the shared formatting helpers.
Done's primary summary detail is truncated to 200 characters.

## Key invariants

- **Handlers are stateless.** Every handler struct is a unit struct. All
  context (cwd, env, sandbox roots, telemetry channels) comes from
  `AgentLoopRuntime`, passed in at invoke time.
- **Handlers don't audit.** Audit logging happens in `dispatch.rs` after
  invoke returns. Handlers just return a `ToolOutcome` with exactly `text` and
  `status`. Fallible text helpers return `Result<String, String>` and convert
  through `ToolOutcome::from`; never classify failures by inspecting prose.
- **Sandbox policy lives in the handler.** Each handler's `sandbox_check()`
  receives the runtime context and parsed args, and returns `None` (allowed)
  or `Some(error)` (denied). The sandbox module (`sandbox.rs`) provides the
  building blocks (`bash_check`, `within_worktree`, etc.) but the per-tool
  policy of which args to check stays with the handler.
- **Command references are not paths.** Read and Grep accept `bash://<id>` before sandbox/path resolution and use `AgentLoopRuntime.command_context.command_streams` for synchronous full-range reads on the blocking pool. Invalid or unknown IDs cannot fall back to filesystem access; errors name the ID. Ordinary filesystem containment is unchanged.
- **Bash owns its pump.** Stdout and stderr share one pipe; `LineScanner`
  emits live lines while bytes go to a run-store stream opened before spawn.
  Timeouts kill the process group, reap the shell, and drain queued bytes without
  waiting for EOF in runtimes without background ownership. `RunningCommand`
  owns a persistent pump: foreground cancellation drops the writer and kills the
  process group; it does not reap or drain the command. Session chat's optional
  `BackgroundCommands` table takes ownership at the foreground timeout,
  preserving the same pump and stream
  across turns. Background output is persisted without live tool-line emission.
  `run_in_background` is an optional boolean advertised only with a table;
  nested Task runtimes clear the table but keep command-output reads. Results
  read stream ranges for capped head/tail previews; storage failures are reported
  as incomplete output while the pipe continues draining. Session discard/stop
  signals every command before joining pumps and draining store writers.
- **Edit is the second most complex.** Batched edits with scope
  disambiguation, chained application, divergence diagnostics, diff
  rendering, and argument repair (a JSON-string `edits` or a single edit object). It's also the only handler with
  `repair_args()`.
- **Task delegates to the agent loop.** The handler itself only validates
  args and calls `task_fn`; the actual nested loop logic lives in
  `clients/agent/agent_loop.rs`. Adding the Task result header preserves the
  child runner's status unchanged.

## Where to look for…

| You want to … | Look at |
|---|---|
| Add a new tool handler | Any simple handler as a template (e.g. `done.rs` or `glob.rs`), then register in `mod.rs::default_registry` |
| Change Bash sandbox policy | `bash.rs::sandbox_check` and `sandbox.rs::bash_check` |
| Change how Edit matches/disambiguates | `edit.rs` — `find_all_matches`, `apply_edits`, `edit_not_found_diagnostic` |
| Understand live Bash output streaming | `bash.rs` — `LineScanner`, `output_pipe`, `run_bash`, `emit_live_lines` |
| Change Bash output storage or previews | `bash.rs` and `clients/tools/command_streams.rs` |
| Change how ProcessGroupGuard works | `bash.rs` — `ProcessGroupGuard`, `Drop` impl |
| Change Grep context behavior | `grep.rs` — `GrepCollector::append_file_matches`, `scan_file` |
| Understand Task fan-out | `task.rs::invoke` and `clients/agent/agent_loop.rs` |