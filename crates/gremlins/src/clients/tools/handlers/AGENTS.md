# clients/tools/handlers/ — concrete tool implementations

Each tool is a stateless unit struct implementing `ToolHandler` from
`clients/tools/registry.rs`. The surrounding tools framework owns admission,
validation, hooks, and dispatch; handlers own tool behavior and per-tool policy.

To add a tool, create a handler implementing at least `invoke`, register it in
`mod.rs::default_registry`, and add its `ToolSpec` to
`crate::tool_catalog::TOOL_SPECS` (`crates/gremlins/src/tool_catalog.rs`). That
catalog owns `ToolSpec`, `FieldSpec`, and the shared field tables. Override only
trait methods that differ from their defaults.

## File map

| File | Tool | Notes |
|---|---|---|
| `mod.rs` | — | Module declarations and `default_registry`: wires all 12 handlers into `ToolRegistry`. |
| `bash.rs` | Bash | Parses command, timeout, and background arguments, supplies a live-output target, and calls `clients/tools/shell_command.rs::run_shell_command`. Returns structured process status independently of capped preview text; disables dispatch capping. |
| `bash_running_tests.rs` | — | Bash lifecycle, background ownership, streaming, and preview-budget tests, included by `bash.rs`. |
| `done.rs` | Done | Returns its summary; the only handler with `completion() == true`. |
| `edit.rs` | Edit | Batched replacements, scope disambiguation, chained edits, divergence diagnostics, and success context windows. |
| `edit/repair.rs` | — | Edit argument repair, including quoted JSON and malformed-JSON diagnostics. |
| `glob.rs` | Glob | File globbing with containment-aware resolution. |
| `grep.rs` | Grep | Regex search over files, directory walks, or command snapshots. Skips binary files, handles match limits and context windows, and merges touching blocks. Glob filters apply only to files. |
| `landscape.rs` | Landscape | File/directory structural outlines through `gremlins-landscape`. Dispatch can serve a pre-resolved path-context outline before invoking this handler. |
| `mischief.rs` | Mischief | Session-only Markdown DSL reference. |
| `read.rs` | Read | File or command-snapshot reading, true 1-based line numbers, offset/limit paging, lossy decoding, range budgets, and continuation hints. |
| `skills.rs` | LoadSkill | Session-only skill loading through shared rendering. Returns optional retained content; recall reads the conversation-owned rendering without executing commands again. |
| `task.rs` | Task | Seeds Fork from the parent conversation or Scout/Implement from a fresh child, then invokes the runtime's `task_fn` callback. Adds a model-facing heading while preserving child status and its answer-only display. |
| `websearch.rs` | WebSearch | Session-only curl fetching and response formatting. |
| `write.rs` | Write | Creates or overwrites files and creates missing parent directories. |

## Trait method defaults vs per-tool overrides

| Handler | Overrides |
|---|---|
| `BashTool` | `title_detail`, `secondary_args`, `sandbox_check`, `output_cap`, `invoke` |
| `DoneTool` | `completion`, `title_detail`, `invoke` |
| `EditTool` | `title_detail`, `sandbox_check`, `repair_args`, `invoke` |
| `GlobTool` | `title_detail`, `secondary_args`, `sandbox_check`, `output_cap`, `output_marker`, `invoke` |
| `GrepTool` | `evidence_target`, `title_detail`, `secondary_args`, `sandbox_check`, `output_cap`, `output_marker`, `invoke` |
| `LandscapeTool` | `title_detail`, `sandbox_check`, `output_cap`, `invoke` |
| `MischiefTool` | `invoke` |
| `ReadTool` | `evidence_target`, `title_detail`, `secondary_args`, `sandbox_check`, `output_cap`, `invoke` |
| `LoadSkillTool` | `invoke` |
| `TaskTool` | `title_detail`, `max_per_message`, `invoke` |
| `WebSearchTool` | `title_detail`, `secondary_args`, `output_cap`, `invoke` |
| `WriteTool` | `title_detail`, `sandbox_check`, `invoke` |

`title_detail` and `secondary_args` supply the shared call string used by titles,
logs, and tool-event matching. String values are fully debug quoted without
per-string secondary clipping. `str_detail`, `push_str_arg`, and `push_u64_arg`
in `clients/tools/registry.rs` provide shared formatting. Done clips its primary
summary to 200 characters. Result presentation comes from `ToolOutcome.display`,
not a handler-specific preview length.

## Boundaries and invariants

- **Handlers are stateless.** Cwd, environment, limits, policy, hooks, task
  callback, event attribution, and path context come from `AgentLoopRuntime`.
- **Outcomes are structured.** `ToolOutcome` contains model text, a bounded human-facing display,
  `ToolStatus`, and optional retained content. Fallible text helpers convert through
  `ToolOutcome::from`; do not classify failures by reading prose. The framework
  runs pre/post-tool hooks; handlers do not duplicate that boundary.
- **Containment policy belongs to handlers.** `sandbox_check` receives parsed
  arguments and returns an optional denial. File I/O also uses
  `core::paths::io_enforce`. `SandboxMode::AllowAll` supplies no roots; empty
  Roots deny access. Bash calls `clients/tools/sandbox.rs::bash_check` for
  static shell-path checks, not OS-enforced subprocess containment.
- **Command references are not paths.** Read and Grep recognize `bash://<id>`
  before filesystem resolution and use `command_context.command_streams`.
  Invalid or unavailable IDs cannot fall back to filesystem access.
  `clients/tools/command_streams.rs::CommandSnapshot` exposes only the length
  visible at open, refilling in bounded 64 KiB chunks without following appends.
- **Handlers own decoding and paging.** Buffered files and command snapshots
  feed the same per-handler lossy decoding path on the blocking pool, not a
  whole-source UTF-8 conversion. Grep decodes each line and preserves the
  literal URI path in command results. Read decodes incrementally, skips offsets
  without retaining skipped lines, and counts its continuation hint inside the
  byte cap. Oversized ranges are refused rather than partially returned.
- **Shell machinery lives outside Bash.** `bash.rs` parses arguments and adapts
  outcomes. `clients/tools/shell_command.rs` owns waiting, timeout stopping,
  and background handoff. `clients/tools/running_command.rs` owns
  `ProcessGroupGuard`, `RunningCommand`, the persistent pump, shared pipe,
  environment injection, and `LineScanner`. `clients/tools/command_output.rs`
  owns stored head/tail previews and metadata capping.
- **Background ownership preserves the pump.** Stdout and stderr share one pipe
  and are written to the run store. Foreground cancellation kills the group;
  timeout without a background table stops it and drains queued output. With a
  table, explicit launch or foreground timeout hands the same command to
  `clients/tools/jobs::JobTable`. Background output
  is persisted without live tool-line emission. Nested tasks have no background
  table but retain command-output read access. Storage failures are reported as
  incomplete output while the pipe keeps draining.
- **Task delegates through its callback.** The handler owns argument validation
  and conversation seeding, not nested-loop execution. `TASK_MAX_PER_TURN` in
  `clients/tools/tool_specs.rs` supplies its per-message cap. The Task heading
  does not replace the child runner's status or enter the human-facing display.

## Where to look for…

| You want to … | Look at |
|---|---|
| Add a handler | `done.rs` or `glob.rs`, then `mod.rs::default_registry` and `crate::tool_catalog::TOOL_SPECS` |
| Change Bash sandbox policy | `bash.rs`'s `sandbox_check` and `clients/tools/sandbox.rs::bash_check` |
| Change Edit matching | `edit.rs`: `find_all_matches`, `apply_edits`, `edit_not_found_diagnostic` |
| Change Edit argument repair | `edit/repair.rs::repair_args` |
| Understand live Bash streaming or process cleanup | `clients/tools/running_command.rs`: `LineScanner`, `output_pipe`, `ProcessGroupGuard`, `Pump` |
| Change Bash lifecycle or previews | `clients/tools/shell_command.rs`, `clients/tools/command_output.rs` |
| Change command-output reads | `clients/tools/command_streams.rs`, `read.rs`, `grep.rs` |
| Change Grep context behavior | `grep.rs`: `append_file_matches`, `GrepCollector`, `scan_file` |
| Understand Task fan-out | `task.rs` and the runtime's `TaskFn` contract in `clients/tools/runtime.rs` |
