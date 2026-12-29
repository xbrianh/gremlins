# clients/tools/ — agent tool invocation framework

This module owns tool admission, validation, hooks, dispatch, the handler
registry, and per-tool containment. `runtime.rs` supplies invocation context;
`handlers/` owns individual tool behavior. Catalog metadata lives outside this
module in `crate::tool_catalog`.

## File map

| File | Role |
|---|---|
| `mod.rs` | Module declarations and crate-internal re-exports. |
| `jobs/` | `JobTable`: takes ownership of jobs, reports output and completion notices, and stops background work. |
| `command_context.rs` | `CommandContext`: cwd, environment, command streams, optional background table, and output byte limit, independent of an agent runtime. |
| `command_output.rs` | `stored_result` renders stored output or bounded head/tail excerpts; `cap_plain` caps metadata and error text. |
| `command_streams.rs` | `CommandStreams` allocates opaque run-store output handles and reads byte ranges. `CommandSnapshot` implements a buffered, fixed-visible-length reader. |
| `defaults.rs` | Global `ToolRegistry` singleton and registry forwarders: `evidence_target`, `max_per_message`, `is_completion`, `title_detail`, and `secondary_args`. |
| `definitions.rs` | `definitions_for_policy` builds model-facing definitions; `tool_parameters` derives schemas from catalog fields, with nested Edit fields, Task kinds, and conditional Bash background support. Substitutes concurrency placeholders in descriptions. |
| `dispatch.rs` | `invoke_with_conversation`, shared `guarded_operation` boundary, preflight, Landscape path-context cache, and handler-directed output capping. |
| `handlers/` | Stateless concrete handlers and their registry construction; see `handlers/AGENTS.md`. |
| `hooks.rs` | Pre/post-tool hooks and `run_stop_hooks`; hook input, blocking reasons, and configured failure handling. Uses the separate hook process runner. |
| `registry.rs` | `ToolHandler`, `ToolRegistry`, and presentation helpers `str_detail`, `push_u64_arg`, `push_str_arg`. |
| `running_command.rs` | `RunningCommand`, `ProcessGroupGuard`, persistent `Pump`, `LineScanner`, shared output pipe, environment injection, process stopping, and run-store writes. |
| `runtime.rs` | `ToolOutcome` (model text, display, structured status, optional retained content), `ToolResult`, `TaskLaunch`, `TaskFn`, `SandboxMode`, `SessionAccess`, `ToolPolicy`, `AgentLoopRuntime`, and `LiveOutputTarget`. |
| `sandbox.rs` | `check_tool` delegates to handlers. `bash_check` performs static shell-path checks, including simulated cd, heredoc/subshell handling, and symlink checks. |
| `schema.rs` | `validate_tool_args`: catalog-derived required/type checks and nested Edit validation. |
| `shell_command.rs` | `run_shell_command` and `run_bound_shell_command`: start/wait, timeout stopping, background handoff, and `CommandResult` text/status/exit code. |
| `skill_renderer.rs` | `render_skill` and `render_model_skill`: prepare fragments, execute commands sequentially, and assemble literal rendered output. |
| `tool_specs.rs` | `ToolMode`, concurrency constants, `always_available` (Task and Done), and catalog-derived `tool_param_schema`. |
| `util.rs` | Display escaping, blocking-pool wrapper, argument parsing, required-string extraction, and UTF-8-safe byte truncation. |
| `file_tool_tests.rs` | Cross-tool integration coverage of file decoding and Read page byte budgets. |
| `tests.rs` | Integration coverage of dispatch, policy, sandboxing, output budgets, commands, and file tools. |

`crate::tool_catalog` (`crates/gremlins/src/tool_catalog.rs`) owns `ToolSpec`,
`FieldSpec`, and `TOOL_SPECS`: names, descriptions, field schemas, validation
flags, and chat-only metadata. Definitions and validation consume that table;
fields marked `validated: false` are advertised but left to the handler to parse.

## Dispatch pipeline

Every model tool call enters `dispatch::invoke_with_conversation`:

1. **Availability and lookup.** Preflight finds the registry handler and catalog
   spec. `ToolPolicy::allows` is shared by admission and definition generation.
   NoTools denies all tools. Chat-only tools require `SessionAccess::Session`
   (an empty skill catalog still grants this capability) and bypass the ordinary
   allowlist. Other tools require no allowlist, an explicit listing, or the
   Task/Done exemption. Unavailable tools return “unknown tool” before parsing.
2. **Parse and repair.** Parse JSON, then let the handler's `repair_args` normalize
   it. Edit implements repair. Repaired JSON is used for hooks and invocation.
3. **Validate and contain.** Run `validate_tool_args`, then `check_tool`, which
   delegates to the handler's `sandbox_check`.
4. **Pre-tool hooks.** `guarded_operation` runs hooks. A blocking reason rejects
   the call before either cache access or handler execution.
5. **Cache or invoke.** A Landscape call may use a matching pre-resolved outline
   in `path_context`, returned as Succeeded with a `[pre-resolved]` prefix.
   Otherwise invoke the handler with the parent conversation and cap its text
   according to `output_cap` and `output_marker`. The cache branch skips this
   generic output-cap step.
6. **Post-tool hooks.** Hooks see the resulting text and status, including cached
   results. A blocking reason is appended to the text without changing status;
   this happens after generic capping.
7. **Return.** Preflight and pre-hook rejections become Rejected outcomes.
   Client errors propagate; handler outcomes retain their structured status.

Hook execution errors follow the configured failure policy. `hooks.rs` skips
tool-use hooks for Done; stop hooks are invoked separately by the loop.

### Narrow dispatch invariants

Admission uses catalog metadata and `ToolPolicy::allows`, not tool-name branches
in `dispatch.rs`. Handler hooks own repair, sandbox checks, and generic output
capping; registry forwarders expose completion, fan-out limits, evidence, and
presentation to callers. Dispatch does directly name **Landscape** for its
path-context cache and reads its `file_path` argument. Related explicit cases
outside dispatch are **Done**'s hook exemption, **Task/Done**'s allowlist exemption,
**Edit**'s nested schema validation, and **Edit/Task/Bash**'s bespoke model schemas.
Do not infer a blanket “dispatch never names a tool” rule from these interfaces.

Generic capping applies to Grep, Glob, Landscape, and WebSearch. Read enforces
its own range budgets; Bash delegates to command-output rendering. Edit, Write,
Done, Task, Mischief, and LoadSkill are uncapped. A zero byte cap disables byte
limiting. `ToolStatus` comes from `crate::events`; unsuccessful completed outcomes
are not inferred from their prose.

## Shell commands

`CommandContext` contains command resources, not conversation, sandbox, hooks,
skills, or event routes. The Bash handler parses arguments, provides a live
output target, and delegates to `shell_command::run_shell_command`. Skill
rendering uses `run_bound_shell_command` through the same private runner. Hooks
use their separate process runner.

`running_command.rs` owns process groups, the shared stdout/stderr pipe,
`LineScanner`, and the persistent pump. Bytes go to the run-store stream while
live lines are emitted. Foreground cancellation drops ownership and kills the
process group. Without background ownership, timeout stops the group and drains
queued output. With a background table, timeout or explicit background launch
hands over the same running command and stream. Background output remains stored
without live tool-line emission. `JobTable` owns later stopping,
joining, and completion notices.

`command_output.rs` reads requested store ranges for previews, reserving room
for status metadata, total size, and `bash://<id>` references. Storage failures
are reported as incomplete output while the pump keeps draining. Structured
process status is independent of preview text. `CommandResult.exit_code` keeps
the actual optional exit code: signals are not an allowed exit 1. Skill rendering
accepts running handoffs, exit 0, and explicitly permitted exit-1 commands; other
failures prevent retention. Output is literal, never expanded or executed again.

## File and command-output reads

Read and Grep recognize `bash://<id>` before filesystem resolution and
containment. They use `command_context.command_streams`, not a filesystem path;
invalid, unavailable, or unknown IDs produce errors naming the ID. IDs are
exactly 32 lowercase ASCII hex digits. Only Gremlin constructs the narrow
run-store authority; clones retain that backing across stages and nested tasks,
not a general store or worker handle. State owns physical stream addresses.

`CommandSnapshot` captures the visible length at open and refills in bounded
64 KiB chunks, never following later appends. It supplies bytes, not decoded
text. The handlers own lossy decoding and paging: buffered files and command
snapshots feed the same per-handler decoding path without first loading the
entire source. Grep decodes lines, preserves the URI in results, and applies
context and match limits. Its glob filter applies only to files. Read decodes
incrementally, preserves true line numbers, skips offsets without retaining
skipped lines, and budgets numbered output plus any continuation hint.

File handlers enforce containment again during I/O via `core::paths::io_enforce`.
`SandboxMode::AllowAll` supplies no roots and disables containment; empty Roots
deny access. This is application-level containment, not an OS sandbox. Bash's
static checks do not constrain subprocess I/O. `bash_check` canonicalizes roots
once per check and reuses them for path tokens.

## ToolHandler contract

Handlers implement `registry::ToolHandler`:

- `invoke` returns `ToolOutcome` through `ToolResult`.
- `evidence_target` identifies an observed target; the loop retains successful,
  nonempty results as worker evidence independently of conversation compaction.
- `max_per_message` exposes fan-out limits; `completion` marks the turn-end tool.
- `title_detail` and `secondary_args` control call presentation.
  Strings are debug quoted without per-string secondary truncation; Done's
  primary summary is clipped to 200 characters.
- `sandbox_check`, `repair_args`, `output_cap`, and `output_marker` supply the
  handler-owned policies used by dispatch.

The global registry is initialized once with `OnceLock`. Handlers are stateless;
invocation state comes from `AgentLoopRuntime`, including command context,
limits, policy, hooks, task callback, event route, ID prefix, and path context.
`ToolOutcome.retained_content` supports conversation-owned retained instructions.
`ToolOutcome.display` is the independently chosen human-facing result: newlines
are retained, `DisplayEnd` chooses which end matters, and an optional note
summarizes the outcome. `ToolDisplay::new` bounds it to 4 KiB at a character
boundary. The default display keeps the start of the model text. The agent loop
passes this display unchanged in `ToolResult`; it does not trim model results
for presentation. Bash displays output tails (or whole-output JSON descriptions)
and Task displays child answers without model-facing headings or evidence.

## Where to look for…

| You want to … | Look at |
|---|---|
| Add a tool | `handlers/mod.rs::default_registry` and `crate::tool_catalog::TOOL_SPECS` |
| Change admission/filtering | `runtime.rs::ToolPolicy::allows`, `definitions.rs::definitions_for_policy`, `tool_specs.rs::always_available` |
| Change dispatch or hooks | `dispatch.rs::invoke_with_conversation`, `dispatch.rs::guarded_operation`, `hooks.rs` |
| Change argument validation | `schema.rs::validate_tool_args`, catalog fields, `definitions.rs::tool_parameters` |
| Change containment | `sandbox.rs` and each handler's `sandbox_check` / I/O path |
| Change shell lifecycle or previews | `shell_command.rs`, `running_command.rs`, `jobs/`, `command_output.rs` |
| Understand handler context | `runtime.rs::AgentLoopRuntime` and `registry.rs::ToolHandler` |
| Find tests | `tests.rs` and handler-local test modules |
