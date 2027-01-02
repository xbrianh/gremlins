# gremlins — top-level AGENTS

Background orchestration for coding agents: a gremlin is a detached process that runs a Markdown-defined pipeline (plan → implement → review → address → open-PR …) against a goal or GitHub issue, writing artifacts to a per-user state directory.

Gremlins is an **unopinionated agentic workflow language**: the Markdown pipeline definition is the program, and the harness is only its runtime. The harness keeps injected opinion to a minimum — a thin system prompt carries tool definitions, directory layout, and (for now) some pragmatic guidance like delegation policy. Major behavioral opinions (what to re-check, how to communicate, when to bail) belong in the pipeline's own prompt files, never in harness code or a bundled default.

Model-specific guidance belongs in the harness system prompt. Keep everything else there (such as the `<important>` delegation block) to the pragmatic minimum.

This file is the entry-point orientation for an agent working on this codebase. The user-facing project doc is `README.md`. The system design lives in `DESIGN.md`.

## Repository layout

```
Cargo.toml                   Rust workspace root
crates/
  gremlins/                 Runtime library
    src/
      lib.rs                Crate root
      artifacts/            Artifact registry + URI model
      builders/             Rust API for constructing definitions and stages
      clients/              Client backends + agent loop (agent/agent_loop.rs)
      config.rs             Settings loading (`settings.yaml`; clients/config.rs owns `providers.yaml`)
      conversation/         Conversation state and compaction
      core/                 Utilities: clock, discovery, durable writes, entropy, env_file, hook_process, paths, proc, text
      definition/           Definition interface + static and chat definitions
      events/               Event payloads, accounting stats and bus helpers
      executor/             Run lifecycle, stage execution and supervisor
      interpolation.rs      Placeholder parsing and resolution
      log_record.rs         Structured run log records (helpers in log_record/)
      model_uri.rs          Model identifiers
      prelude.rs            Shared API re-exports
      run_identity.rs       Run identity relationships
      schemas/              Bootstrap schema and schema errors
      skills/               Operator-defined chat skills
      stage_spec/           Agent, exec, sequence and parallel stage specifications
      task_kind.rs          Task kinds
      tool_catalog.rs       Tool names and descriptions
      usage.rs              Shared run usage snapshots
      usage_record.rs       Usage accounting records
      test_support.rs       Internal test helpers (with test_support/)
      store_test_support.rs Feature-gated storage test helpers
  gremlins-cli/             `gremlins` CLI + TUI
  gremlins-state/            Physical storage contracts, namespace and filesystem backend
  gremlins-magic-bus/        Correlated event bus
  gremlins-landscape/        Heuristic file-structure discovery
  drag/                     `gremlins-drag` source-module scoring CLI
.gremlins/                   Project-overlay Markdown pipeline definitions (`*.gremlin.md`, project-scoped)
  bin/                      Shell scripts used by pipelines
  prompts/                  Bundled prompt templates
  stages/                   Reusable Markdown recipes (`*.gremlin.md`)
DESIGN.md                    System design
README.md                   Dev install + CLI usage
```

## Dev workflow

```sh
make build              # debug build
make check              # fmt-check + clippy + cargo check
make test               # full workspace nextest (--all-features) + bats overlay tests
```

`make test` requires `cargo-nextest` and `bats` on PATH.

The `Makefile` sets `MAKEFLAGS += -j$(shell sysctl -n hw.ncpu 2>/dev/null || nproc)` automatically.

## Project-wide conventions

- **Unopinionated workflow language.** The harness supplies mechanics (sequencing, worktrees, artifacts, bail bookkeeping, client plumbing) and keeps injected opinion to a minimum. A thin harness system prompt carries tool definitions, directory layout, and pragmatic guidance (e.g. delegation policy). Major behavioral instructions belong in the pipeline's own prompt files, where the pipeline author owns them. Model-specific guidance belongs in the harness system prompt.
- **No inheritance.** Composition only. Single inheritance is almost always the wrong tool; multiple inheritance is never acceptable.
- **Short functions.** If it doesn't fit on a screen, split it.
- **Few comments.** Names carry meaning. Comment only when *why* is non-obvious.
- **Errors surface.** Only agent behavior is forgiven. Storage and infrastructure errors fail the run, and status displays show them on the affected run. Log and continue only when the recovery is obvious.
- **`StateStore` is the storage seam.** The filesystem store is its only backend, but an S3 store is planned. Outside `gremlins-state`, never depend on paths, directories, renames, locks or file modes behind it; extend the trait with an operation an object store could implement instead. Only `executor::gremlin` uses `Namespace` and `CreateError` to list, open, create or delete storage, enforced by Clippy. See "Storage seam" in `crates/gremlins-state/AGENTS.md`.
- **Run-ID exclusion only.** Mutating a run requires a writable `Gremlin`, opened or created only under the run registry's per-run-ID lock. Never add claim, lease, ticket, reservation or "authority" types or other finer-grained locking around runs. See "Run-ID exclusion" in `crates/gremlins/src/executor/AGENTS.md`.
- **Detached worktrees.** Gremlin worktrees run on detached HEAD throughout the run; commits accumulate on detached HEAD, and the PR-opening step pushes a remote branch directly.

## Byte-stable strings — DO NOT change

These values are persisted in run state and bail records and read by other writers (the fleet manager, the launcher). Renaming any of them silently breaks cross-process consumers.

- **Bail classes** (`bail_{attempt}.json`'s `class`): `reviewer_requested_changes`, `security`, `secrets`, `other`. For pipeline agent stages, `executor/run_agent.rs` reads `BAIL: <class>: <detail>` from the first nonblank line of the successful client's final answer (`text_result`, the Done `answer`), before committing artifacts. Matching is case-sensitive after trimming the line; an unknown class becomes `other` and its token is kept in the detail. Chat turns do not parse the marker. Operator and missing-artifact bails use `other` (see `crates/gremlins/src/executor/AGENTS.md`).
- **Stage names** (`state.json.stage`): `gremlins validate <name>` prints the current expanded stage tree, including recipe expansion and collision suffixes. For an existing run, its `definition.json` snapshot records the concrete names used by that run.

## Where to look for…

| You want to … | Look at |
|---|---|
| Understand the run-time architecture | `DESIGN.md` |
| Understand passive watch and exact execution input | `crates/gremlins/src/executor/supervisor/AGENTS.md` (`watch` displays bus events; `input` controls an exact execution; TUI selection is Watch → Up/Down → Enter, without pausing) |
| Add a new stage | `crates/gremlins/src/stage_spec/AGENTS.md`, `crates/gremlins/src/builders/`, and `crates/gremlins/src/executor/` |
| Add a new client provider | `crates/gremlins/src/clients/` |
| Add a new pipeline | Markdown `.gremlin.md` definitions in `.gremlins/` |
| Find open work | GitHub issues, `gh issue list --repo xbrianh/gremlins` |

## Recipe composition

Recipes in `.gremlins/stages/` provide compile-time composition: `# @use name`
inserts their stages in place. Recipe headers declare typed options. See
`crates/gremlins/src/clients/mischief_dsl.md` for the full rules.

## State and bail bookkeeping

Run identity and lifecycle metadata belong to the checkpoint: launches record
`project`, children inherit it, terminal publication atomically writes
`finished: true` with terminal fields, and teardown first writes `closed: true`.
Resume and relaunch remove `finished` in their checkpoint edit; new attempts
start without `finished` or `closed`. Existing attempts never clear `closed`.
Gremlin copies these fields into opaque checkpoint summaries so `ls`, `rm --all`
and the TUI fleet view can filter summaries alone after selecting latest keys.
Unreadable summaries remain visible as per-run errors regardless of project.

Stage info in `state.json` is projected from the execution cursor.
Gremlin owns stage-error record policy in private `gremlin/stage_errors.rs`; state supplies physical storage operations only. Records keep the `bail_{attempt}.json` convention and first-writer-wins publication of `class`, `detail` and `ts`. Recording errors fail the executing run, combined with its original error; a bail whose record cannot be written becomes a failure, not a bail completion. Other runs keep going, and terminal publication is still attempted.
Current-attempt selection reads a fresh checkpoint: a literal nonempty string or any JSON number (including `0`) is a suffix; missing, null or empty strings select nothing. Recording propagates checkpoint read and decode errors, invalid attempt types and publication errors; an empty class records nothing. Per-run status displays surface storage and decode errors on the affected run; listings show these errors on the affected run without failing other runs. Run decisions propagate checkpoint read and decode errors. Resume uses strict reads with the explicit suffix from its planning snapshot: absence is allowed, but storage and decode errors propagate.
Only a confirmed reused-attempt transition authorizes clearing that exact bail; state does not select attempts or own bail policy.