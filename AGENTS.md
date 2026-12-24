# gremlins — top-level AGENTS

Background orchestration for coding agents: a gremlin is a detached process that runs a Markdown-defined pipeline (plan → implement → review → address → open-PR …) against a goal or GitHub issue, writing artifacts to a per-user state directory.

Gremlins is an **unopinionated agentic workflow language**: the Markdown pipeline definition is the program, and the harness is only its runtime. The harness keeps injected opinion to a minimum — a thin system prompt carries tool definitions, directory layout, and (for now) some pragmatic guidance like delegation policy. Major behavioral opinions (what to re-check, how to communicate, when to bail) belong in the pipeline's own prompt files, never in harness code or a bundled default.

> **Note:** model-specific guidance will need to live in the harness system prompt in the future. The current opinionated bits (e.g. `<important>` delegation block) are a temporary compromise; the boundary will firm up as we learn what each model needs.

This file is the entry-point orientation for an agent working on this codebase. The user-facing project doc is `README.md`. Design notes live in `DESIGN.md` and `plans/`.

## Repository layout

```
Cargo.toml                   Rust workspace root
crates/
  gremlins/                  The main crate — executor, stages, clients, artifacts, CLI
    src/
      lib.rs              Crate root
      config.rs              Configuration loading (owns `settings.yaml`; `clients/config.rs` owns `providers.yaml`)
      clients/              Client backends + agent loop — see src/clients/
      stages/                Stage types: agent, exec, loop, composite, parallel, sequence
      artifacts/            Artifact registry + URI model
      core/                 Core utilities: git, proc, discovery, yaml_io, env_file
      schemas/              Pipeline schema types
.gremlins/                   Project-overlay Markdown pipeline definitions (`*.gremlin.md`, project-scoped)
  bin/                      Shell scripts used by pipelines
  prompts/                  Bundled prompt templates
  stages/                   Reusable Markdown recipes (`*.gremlin.md`)
plans/                       Design notes, in-flights plan documents, per-feature sketches
DESIGN.md                    System design
README.md                   Dev install + CLI usage
```

## Dev workflow

```sh
cargo build              # debug build
cargo test -p gremlins   # run Rust tests
makecheck               # fmt-check + clippy + cargo check
maketest                # cargo test -q -p gremlins --lib
```

The `Makefile` sets `MAKEFLAGS += -j$(shell sysctl -n hw.ncpu 2>/dev/null || nproc)` automatically.

## Project-wide conventions

- **Unopinionated workflow language.** The harness supplies mechanics (sequencing, worktrees, artifacts, bail bookkeeping, client plumbing) and keeps injected opinion to a minimum. A thin harness system prompt carries tool definitions, directory layout, and pragmatic guidance (e.g. delegation policy). Major behavioral instructions still belong in the pipeline's own prompt files where the pipeline author owns them. Model-specific guidances will live in the harness system prompt as a long-term necessity; for now, some opinionated bits are in the harness as a temporary compromise.
- **No inheritance.** Composition only. Single inheritance is almost always the wrong tool; multiple inheritance is never acceptable.
- **Short functions.** If it doesn't fit on a screen, split it.
- **Few comments.** Names carry meaning. Comment only when *why* is non-obious.
- **`StateStore` is the storage seam.** The filesystem store is its only backend, but an S3 store is planned. Outside `executor/state/`, never depend on paths, directories, renames, locks or file modes behind it; extend the trait with an operation an object store could implement instead. See "Storage seam" in `crates/gremlins/src/executor/AGENTS.md`.
- **Run-ID exclusion only.** Mutating a run requires a writable `Gremlin`, opened or created only under the run registry's per-run-ID lock. Never add claim, lease, ticket, reservation or "authority" types or other finer-grained locking around runs. See "Run-ID exclusion" in `crates/gremlins/src/executor/AGENTS.md`.
- **Worktree invariant (in-progress, see #395):** gremlin worktrees should operate on detached HEAD throughout the run; commits accumulate on detached HEAD; the PR-opening primitive pushes a remote branch directly. Existing code is mid-retrofit.

## Byte-stable strings — DO NOT change

These values are persisted to `state.json` and read by other writers (the fleet manager, the launcher). Renaming any of them silently breaks cross-process consumers.

- **Bail classes** (`state.json.bail_class`): `reviewer_requested_changes`, `security`, `secrets`, `other`. These are convention tokens parsed by the agent stage from the `BAIL: <class>: <detail>` marker (see `crates/gremlins/src/executor/AGENTS.md`).
- **Stage names** (`state.json.stage`): `gremlins validate <name>` prints the current expanded stage tree, including recipe expansion and collision suffixes. For an existing run, its `definition.json` snapshot records the concrete names used by that run.

## Where to look for…

| You want to … | Look at |
|---|---|
| Understand the run-time architecture | `DESIGN.md` |
| Understand passive watch and exact execution input | `crates/gremlins/src/executor/supervisor/AGENTS.md` (`watch` displays bus events; `input` controls an exact execution; wire `attach` is retired; TUI selection is Watch → Up/Down → Enter only, without pausing); replay background in `docs/actor-removal.md` / `docs/attachment-protocol.md` |
| Add a new stage | `crates/gremlins/src/stage_spec/AGENTS.md`, `crates/gremlins/src/builders/`, and `crates/gremlins/src/executor/` |
| Add a new client provider | `crates/gremlins/src/clients/` |
| Add a new pipeline | Markdown `.gremlin.md` definitions in `.gremlins/` |
| Find the design backlog | `plans/` (rough notes, not authoritative) |
| Find open work | GitHub issues, `gh issue list --repo xbrianh/gremlins` |

## Recipe composition

Recipes in `.gremlins/stages/` provide compile-time composition: `# @use name`
inserts their stages in place. Recipe headers declare typed options. See
`crates/gremlins/src/clients/mischief_dsl.md` for the full rules.

## State and bail bookkeeping

Stage info in `state.json` is projected from the execution cursor rather than written through a separate stage setter.
Gremlin owns stage-error record policy in private `gremlin/stage_errors.rs`; state supplies physical storage operations only. Records keep the `bail_{attempt}.json` convention and first-writer-wins publication of `class`, `detail` and `ts`. The returned error controls dispatch; recording does not halt execution.
Current-attempt selection checks `state.json` presence, then reads a fresh checkpoint: a literal nonempty string or any JSON number (including `0`) is a suffix; other values select nothing. Recording and status reads are best-effort and must not crash a running gremlin. Resume uses strict reads with the explicit suffix from its planning snapshot: absence is allowed, but storage and decode errors propagate.
Only a confirmed reused-attempt transition authorizes clearing that exact bail; state does not select attempts or own bail policy.