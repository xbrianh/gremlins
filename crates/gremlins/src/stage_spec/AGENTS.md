# stage_spec/ — typed stage definitions

Markdown `.gremlin.md` definitions are parsed and expanded in
`definition/static/markdown/`, then converted by
`definition/static/expanded.rs` into the `StageSpec` typed tree. This directory
owns stage data, tree accessors, validation helpers, and expanded-JSON
serialization—not Markdown parsing or execution.

Paths below are relative to `crates/gremlins/src/` unless explicitly local.

## Definition flow

1. `StaticDefinition::from_source_file` in `definition/static/expanded.rs`
   routes Markdown definitions through `markdown::parse_with_sources`.
2. `definition/static/markdown/mod.rs` reads front matter and body content.
   `blocks.rs` parses body blocks; `settings.rs` parses settings;
   `translate.rs` translates the document; `expansion.rs` expands calls.
   The result is expanded JSON plus source locations, not a typed stage tree.
3. `from_expanded_value` in `definition/static/expanded.rs` builds the
   definition. Its `stage_from_json` dispatches `agent`, `exec`, `sequence`,
   and `parallel` to `agent_from_json`, `exec_from_json`,
   `sequence_from_json`, and `parallel_from_json`. `json_children` recursively
   parses composite bodies. These helpers use `AgentBuilder`, `ExecBuilder`,
   `SequenceBuilder`, and `ParallelBuilder` to produce `StageSpec` nodes.
4. `DefinitionBuilder::build_with_context` in `builders/definition.rs` runs
   `fill_builder_names`, builds `StageNode` snapshots, and validates artifact
   producers and consumers before constructing `StaticDefinition`.
   `fill_builder_names` uses `StageSpec::to_stage_entry`,
   `definition/static/loader.rs::fill_names`, and `StageSpec::set_name`,
   recursing through composite bodies.
5. The Markdown entry point attaches source-aware build errors and runs
   `definition/static/markdown/diagnostics.rs::check` for warnings.

## Local file map

| File | Responsibility |
|---|---|
| `node.rs` | `StageSpec` enum: `Agent`, `Exec`, `Sequence`, and `Parallel` variants; accessors; recursive JSON serialization; name-filling and artifact-validation snapshots. Also defines the tree's `StageError`. |
| `agent.rs` | `Agent`: prompts, options, interpolation and output maps, tool availability, and optional native completion check. |
| `exec.rs` | `Exec`: name, command options, interpolation and output maps. |
| `composite.rs` | `StageAttrs`: shared composite name, type, path, explicit-model flag, and artifact guard. |
| `sequence.rs` | `Sequence`: composite data with a raw JSON body, model, iteration limit, and interval. The typed recursive body lives in `StageSpec::Sequence`. |
| `parallel.rs` | `ParallelGroup`: composite data with a raw JSON body. Also `ErrorPolicy`, `ForkSpec`, `JoinSpec`, `is_valid_child_id`, and `validate_child_names`. The typed recursive body lives in `StageSpec::Parallel`. |
| `done_check.rs` | `DoneCheck`, `DoneContext`, and `DoneVerdict` for native asynchronous completion checks; `require_answer_text` supplies a reusable text check. |
| `constants.rs` | `FRAMEWORK_KEYS` reserves `name`, `model`, and `cwd` for framework substitution. `DSL_STAGE_KEY` and `DONE_CHECK_KEY` identify DSL-related stage options. |
| `mod.rs` | Module declarations. |

## Tree invariants

- Composite bodies in `StageSpec` contain fully parsed child nodes. Leaves
  return an empty slice from `body()`.
- Every variant carries an optional model and optional task-model overrides,
  exposed by `model()` and `task_models()`.
- `skip_if_exists()` exposes the artifact guard for every stage kind. Guarded
  stages are conditional artifact producers.
- `ParallelBuilder::build` in `builders/composite.rs` rejects direct parallel
  children and zero concurrency, fills child names, and validates group and
  child identifiers with `validate_child_names`.
- `StageSpec::to_json` recursively emits expanded JSON.
  `options_to_json` in `node.rs` filters the runtime-injected `cwd` option;
  it does not filter every framework key.
- `StageSpec::to_stage_node` produces a recursive `StageNode` snapshot with
  resolved names, output maps, interpolation maps, guards, and loop status.
- Native `Agent::done_check` callbacks are not serialized.
  `StageSpec::native_check_stage` locates them; `graft_done_checks` restores
  them onto a matching tree and rejects structural mismatches.

## Editing guide

| Change | Files to inspect |
|---|---|
| Markdown syntax or source diagnostics | `definition/static/markdown/blocks.rs`, `settings.rs`, `translate.rs`, `expansion.rs`, and `diagnostics.rs` in that directory |
| Expanded JSON ingestion | `definition/static/expanded.rs` |
| Leaf validation and construction | `builders/agent.rs` (`AgentBuilder`), `builders/exec.rs` (`ExecBuilder`) |
| Composite validation and construction | `builders/composite.rs` (`SequenceBuilder`, `ParallelBuilder`) |
| Definition-wide naming and artifact validation | `builders/definition.rs` (`DefinitionBuilder`, `fill_builder_names`), `definition/static/loader.rs` |
| Tree shape, accessors, or serialization | Local `node.rs` and the corresponding local data module |

When extending a stage, keep the Markdown translator, expanded-JSON ingestion,
builder validation, typed tree, accessors, and serialization consistent.
Test parsing and expansion in `definition/static/markdown/tests.rs` and
`recipe_tests.rs` in that directory; test expanded JSON in
`definition/static/expanded.rs`; test builders and local tree behavior in their
respective test modules.
