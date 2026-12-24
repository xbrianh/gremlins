# clients/tools/ — agent tool invocation framework

The tools module is the dispatch and containment layer for every agent-side
tool call. It owns gate/validate/dispatch, the `ToolHandler` trait,
the handler registry, and the per-tool sandbox enforcement. The module is
structured so that the runtime (AgentLoopRuntime, ToolOutcome, sandbox
mode) is cleanly separated from dispatch policy (filtering, capping) and
from individual tool implementations (in `handlers/`).

## File map

| File | Role |
|---|---|
| `mod.rs` | Module declarations and crate-internal re-exports. Centralizes the public surface the agent loop and executor consume. |
| `command_context.rs` | `CommandContext`: working directory, base and extra environment, command streams, background table, and output byte limit. Allows shell execution without an agent runtime. |
| `shell_command.rs` | `run_shell_command` is the only way to run a shell command for a tool. Owns starting, waiting, background handoff, timeout stopping, and final text/status. |
| `skill_renderer.rs` | Async `tools::render_skill`: prepares skill fragments, executes commands sequentially without live events, and assembles literal output. Shared by operator loading and LoadSkill. |
| `running_command.rs` | Private process, output storage, and optional live-output pumping. Live targets carry only an event route, prefixed call ID, and call text. |
| `command_streams.rs` | Run-store-backed command output handles. Allocates opaque IDs and reads byte ranges without exposing store paths. |
| `defaults.rs` | Global `ToolRegistry` singleton (`OnceLock`), plus forwarding helpers (`max_per_message`, `display_truncation`, `is_completion`, `title_detail`, `secondary_args`) that look up a tool by name and delegate to its trait method. |
| `definitions.rs` | Produces model-facing `ToolDefinition` JSON schemas from `ToolSpec` tables. Handles tool filtering, chat-only omission, and the `{TASK_MAX_PER_TURN}` / `{MAX_CONCURRENT_TOOLS}` placeholder substitution. |
| `dispatch.rs` | The main tool-call pipeline: `invoke_with_conversation` is the single entry point. Sequence: chat-only gate → tool-filter gate → JSON parse → handler auto-repair → schema validation → sandbox check → handler invoke → output cap. |
| `registry.rs` | `ToolHandler` trait (the interface every handler implements) and `ToolRegistry` (name→handler map). Also contains presentation helpers (`str_detail`, `push_u64_arg`, `push_str_arg`) shared by handlers and the agent loop. |
| `runtime.rs` | `ToolOutcome` (model-facing text + `ToolStatus`), `SandboxMode` (Roots vs AllowAll), `AgentLoopRuntime` (the per-stage context: command context, sandbox, tool filter, task callback, event route, skills, and id prefix), `AgentLoopTelemetry` (stream events + live tool-output sender), `ToolOutputLine` (one live-display chunk), and `TaskFn` (the callback type for spawning nested agent loops). |
| `sandbox.rs` | Path containment enforcement. `check_tool` delegates per-tool sandbox checks to each handler via `sandbox_check()`. `bash_check` does pre-flight static analysis of shell commands — it splits on `;`/`&&`/`||`, tracks simulated `cd` state, strips heredocs and subshells, and validates every path-looking token against canonical containment roots. Also contains the `check_ln_symlink` defense-in-depth check. |
| `schema.rs` | Argument validation. `validate_tool_args` checks required fields and types against each tool's `ToolSpec` parameter schema, plus Edit-nested constraints (non-empty edits array, required `old_string`/`new_string`, integer scope fields). |
| `tool_specs.rs` | `ToolSpec` and `FieldSpec` tables — the single source of truth for every tool's name, description, parameter names/types/descriptions/requiredness, and per-field validation flags. Also `ToolMode` (Full vs NoTools), `MAX_CONCURRENT_TOOLS` (8), `TASK_MAX_PER_TURN` (8), and `always_available()` (Task + Done). |
| `util.rs` | Small helpers: `preview_str` (display escaping), `blocking_result` (spawn_blocking wrapper carrying `Result<String, String>`), `parse_args` (JSON parse with error message), `req_str` (required string field extraction), `truncate_to_bytes` (UTF-8-safe truncation). |
| `tests.rs` | Integration tests covering the full dispatch pipeline: tool filtering, sandbox enforcement, output capping, argument validation, Bash streaming/timeout/sandbox, Grep/Glob context behavior, and the Edit batched-edit machinery. |

## Architecture

### Dispatch pipeline

Every tool call flows through `dispatch::invoke_with_conversation`:

Preflight returns a `Result` for tool lookup, gates, and argument checks;
dispatch converts all pre-handler errors to `Rejected` in one place. Handler results preserve their
status through output capping. Cached Landscape outlines are `Succeeded`.

1. **Availability policy** — one predicate over the catalog spec handles both
   advertisement and admission. NoTools denies everything. Chat-only tools require
   the admission-granted session capability (even with an empty catalog) and bypass
   the ordinary allowlist. Other tools require no filter, an explicit listing, or
   the Task/Done exemption. Hidden tools return "unknown tool" before parsing.
3. **JSON parse** — parse args; invalid JSON returns an error.
4. **Auto-repair** — handlers with `repair_args()` get a chance to fix common
   argument malformations before validation (only Edit implements this).
5. **Schema validation** — `validate_tool_args` checks required fields and
   types against the `ToolSpec` parameter schema.
6. **Sandbox check** — `check_tool` delegates to each handler's
   `sandbox_check()`. For Bash, this runs the full `bash_check` static
   analysis pipeline (heredoc stripping, subshell stripping, command
   splitting, cd tracking, path-token validation).
7. **Handler invoke** — the handler's `invoke()` runs the tool. Fan-out tools
   (Task) receive the parent conversation for seeding child loops.
8. **Output cap** — for tools with `output_cap() == true` (Grep,
   Glob, Landscape, WebSearch), dispatch truncates output to
   `max_tool_output_bytes()` with a per-tool marker suffix if it exceeds the
   budget. Read owns its cap in its handler. Bash also owns its cap, preserving process status and returning a head/tail preview with total size and a `bash://<id>` reference to complete run-store output. Its shared stdout/stderr pipe preserves write order; timeouts kill the process group and retain output so far. The run-store handle survives stage checkouts and is cloned into nested tasks and later chat turns.

### Shell commands

`CommandContext` contains only command execution resources; it has no conversation,
sandbox, hooks, skills, or event route. Nested tasks share its narrow command-stream
authority but clear their own background table. Only Gremlin constructs that authority
from its exact worker backing; clones retain the backing, not a worker or general store
access. State owns physical stream addresses. Tools generate UUID v4 identifiers and
validate external IDs as exactly 32 lowercase ASCII hex digits before decoding.
Writers open before spawn and stay owned by the running command through live flush,
background handoff, draining and close. Readers use a fixed visible-length snapshot.
The Bash handler validates arguments and sandbox policy,
then calls `shell_command::run_shell_command`. An optional live target is separate
from the context; omitting it suppresses live events without losing stored output.
Hooks retain their separate process runner.

Skill rendering uses the same private runner and `CommandContext::default_timeout_secs()` default.
`CommandResult.exit_code` preserves the actual optional process code independently
of Bash's display text/status: signals must not become an allowed exit 1.
`render_skill` accepts running handoffs, exit 0, and the skills API's explicitly
allowed exit-1 commands. Other failures return command text and prevent retention.
Commands run on every load; only successful complete rendering reaches duplicate
retention detection. Output is literal and is never expanded or run again.

### ToolHandler trait

Every handler implements `ToolHandler` (in `registry.rs`). The trait
provides hooks for dispatch policy, presentation, and containment — keeping
tool-specific logic out of the dispatch layer:

- `invoke` — the tool's actual logic, returning text and a structured status
- `evidence_target` — optional observed target; successful nonempty results are retained
  by the loop as worker evidence, independently of conversation compaction
- `max_per_message` — concurrency budget for fan-out tools (only Task)
- `display_truncation` — TUI preview length
- `sandbox_check` — per-tool path containment
- `output_cap` / `output_marker` — output truncation policy
- `completion` — whether this tool ends the turn (only Done)
- `title_detail` / `secondary_args` — parts of the shared call string:
  primary detail plus full, ordered secondary `key=value` args. String values
  are debug quoted without per-string truncation. Done's primary summary
  detail is truncated to 200 characters.
- `repair_args` — pre-validation argument repair (only Edit)

`ToolStatus` is shared with events and the TUI: `Succeeded`, `Failed`,
`TimedOut`, `Running`, or `Rejected`. Fallible text handlers convert one
`Result<String, String>` at invocation; errors preserve their model-facing text.
Bash and WebSearch report their process outcomes, and Task preserves its runner
status when adding its heading. Unsuccessful completed tool titles and their
markers are red; output and live titles keep their normal styling.

### Sandbox containment

Two layers, both in `sandbox.rs`:

- **`bash_check`** — static pre-flight analysis for shell commands. Splits
  compound commands on `;`/`&&`/`||`, tracks simulated `cd` state, strips
  heredoc bodies and subshell placeholder regions, and validates every
  path-looking token against canonical containment roots using
  `within_worktree_lexical` (leaf-symlink-tolerant). `cd` after `||` is not
  tracked (conservative). This is a heuristic — Bash subprocess I/O is not
  constrained by `io_enforce`, which only covers the file-tool handlers.

- **Command references** — Read and Grep recognize `bash://<id>` before path resolution and containment checks. They read through `AgentLoopRuntime.command_context.command_streams`, never through a filesystem path. Missing, invalid, and unavailable IDs produce errors naming the ID. Read retains line pagination and continuation hints; Grep retains context, match limits, and the literal URI as its result path.

- **`io_enforce`** — application-level path containment function in
  `core/paths.rs`. Each file-tool handler (Read, Write, Edit, Glob, Grep,
  Landscape) calls it during `invoke()` to canonicalize the target path and
  check it against containment roots. `AllowAll` mode (no roots) causes each
  handler to skip the check. Not an OS sandbox, and not called from
  `Gremlin::init_runtime`.

### ToolSpec as single source of truth

`tool_specs.rs` contains the `TOOL_SPECS` constant — a table of every tool's
name, description, and parameter fields. Both `tool_definitions()` (model
schemas) and `validate_tool_args()` (dispatch validation) consume this table,
so a parameter added to one place is available to both. Some fields carry
`validated: false` (Read's `limit`/`offset`, Bash's `timeout`, Grep's
`path`/`glob`/`max_matches`, Glob's `path`): they appear in the model schema
but `validate_tool_args()` doesn't check them.

## Key invariants

- **Dispatch never names a tool for gate decisions.** Chat-only gate,
  completion detection, fan-out capping, display truncation, and filter
  bypass all use trait hooks, not name comparisons. When a tool is filtered
  out, the model sees "unknown tool", not a mode-revealing message.
- **Sandbox roots are canonicalized once per check.** `bash_check` resolves
  roots once at the top and reuses them for every token.
- **Output capping is per-tool.** `Edit`, `Write`, `Done`, `Task`,
  `Mischief`, and `LoadSkill` are uncapped. Dispatch caps `Grep`,
  `Glob`, `Landscape`, and `WebSearch`; Read caps inside its handler, and Bash owns its cap and
  stored command-output previews.
- **The global registry is a `OnceLock`.** It initializes once and is shared
  across all agent loops in the process.

## Where to look for…

| You want to … | Look at |
|---|---|
| Add a new tool | `handlers/` — add a new file + struct implementing `ToolHandler`, register in `handlers/mod.rs::default_registry`, and add its `ToolSpec` to `tool_specs.rs::TOOL_SPECS` |
| Change dispatch policy | `dispatch.rs::invoke_with_conversation` |
| Change tool filtering | `dispatch.rs` (tool-filter gate), `definitions.rs::tool_definitions`, `tool_specs.rs::always_available` |
| Change sandbox enforcement | `sandbox.rs` — `bash_check`, `check_path_tokens`, `check_tool` |
| Change argument validation | `schema.rs::validate_tool_args` and `tool_specs.rs` field tables |
| Change model-facing tool schemas | `definitions.rs::tool_parameters` and `tool_specs.rs::TOOL_SPECS` |
| Change per-tool presentation (TUI titles, labels) | The `title_detail` and `secondary_args` methods on each handler |
| Understand the runtime context available to handlers | `runtime.rs::AgentLoopRuntime` |
| Understand the ToolHandler contract | `registry.rs::ToolHandler` trait |
| Find tests | `tests.rs` (integration), plus per-handler test modules in `edit.rs`, `grep.rs`, `landscape.rs` |