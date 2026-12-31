# executor/ — the gremlin runtime layer

The executor is the harness that turns a loaded definition tree into a
running gremlin. It owns the gremlin handle (`Gremlin`), the persisted
`state.json` + key-addressed artifact payloads (`StateStore`), the stage
dispatch loop (`run`), bootstrap/agent/exec execution, parallel fan-out,
and the single-instance daemon (`supervisor`).

The module is deliberately layered: `run` sequences stages but does not
know how a shell command runs; `exec_runner`/`agent_runner` know how a
leaf runs but not how it was selected; `state` knows storage but not what
the fields mean; `supervisor` knows process lifecycle but not stage
semantics. Keep those seams intact. Gremlin owns worker decisions and backing
access: runtime preparation and guards, model/client selection, primitive checkout
preparation, bootstrap output import, and conversation scope/restore/persistence.
Runners orchestrate execution through those operations; they do not accept a store
to reconstruct worker policy. Leaf helpers retain narrow `ArtifactRead`/checkout
inputs for interpolation and output verification.

`gremlin` and `state` live inside a private `ownership` module and are re-exported
at their existing executor paths. `state::Namespace` is restricted to that ownership
module: executor siblings cannot name or acquire it, and Gremlin exposes no namespace
handles. `state::contracts::StateStore` remains the selected-backing interface. Namespace supplies
opaque-key entry listing, observation, opening, creation and deletion; StateStore
supplies physical operations on an exact selected backing. Gremlin owns logical
run identity, backing-key selection and the retained store. Storage never selects
a run or interprets checkpoint fields. Catalogue and summary observations remain
read-only.

Executor callers mutate a run only through a writable `Gremlin`, never raw backend
acquisition, and open, create or delete a run only through Gremlin while holding
that run's ID lock (see
[Run-ID exclusion](#run-id-exclusion)). Views and projections are read-only and
take no lock.

## File map

| File | Role |
|---|---|
| `mod.rs` | Module declarations and `RunError` — the coarse failure vocabulary the run loop returns. |
| `gremlin.rs` | Writable `Gremlin` worker, read-only `DirectRunResult`, non-cloneable `TerminalOwner`, and opaque terminal `ChildResult`. Scratchpad location, creation, clearing, and deletion. Identity validation (`GremlinId`), environment assembly (`resolve_env`/`system_env`), and the `init`/`init_chat`/`open`/`fork_with_context` constructors. Also `GremlinConfig` (ephemeral vs persistent backing), runtime configuration, and private checkpoint scalar interpretation. Deferred runtime operations live in `gremlin/runtime.rs`. |
| `gremlin/checkpoint_edit.rs` | `edit_checkpoint`: read the checkpoint, apply an edit, replace it conditionally (optionally with a history append), and reapply the edit after a version conflict. Every Gremlin checkpoint edit goes through it. |
| `gremlin/invocations.rs` | Private active-invocation edits, opaque non-cloneable registrations, consuming retirement and named stale resets on exact worker/terminal backing. |
| `gremlin/launch.rs` | Shared standalone/daemon pipeline validation, candidate generation, exclusive creation and worker assembly; opaque paired pipeline preparation and options readiness; `Gremlin::init_chat` creates a chat worker for a reserved ID without a worktree or serialized definition. Both own initial state and progress. |
| `gremlin/runtime.rs` | `prepare_run`, deferred resume position, definition/environment loading and runtime installation; worker-owned bootstrap eligibility and skip guards. |
| `gremlin/primitives.rs` | Worker-owned model/client selection and agent/exec checkout preparation on the exact retained backing. |
| `gremlin/conversations.rs` | Worker-owned chat/pipeline conversation scope, fresh-slot reset, restore, delta/replacement persistence and cancellation policy. |
| `gremlin/bootstrap_outputs.rs` | Private bootstrap output checkout preparation, substitution aliases, regular-file validation and import on the worker's backing. |
| `gremlin/resume.rs` | `Gremlin::prepare_resume`: resume planning, ordinary resume publication, and protected successor publication. |
| `gremlin/snapshot.rs` | The run's definition snapshot: written at creation, replaced only when a retried fork recreates its child, read by workers, views and export. |
| `gremlin/fork.rs` | Child construction for a destination ID whose lock the caller holds, model/client selection, inherited state and missing-field defaults, and definition snapshot. |
| `gremlin/workspace.rs` | Workspace copying, fork and clean commands, and workspace removal. |
| `gremlin/stage_errors.rs` | Private Gremlin-owned stage-error selection, checked first-writer recording, checked current status, strict explicit-suffix resume reads, and authorized bail retirement over physical storage primitives. |
| `gremlin/projection.rs` | Pure private cursor interpretation from borrowed checkpoint objects: display-copy projection, root-stage and optional model-path facts. Never reads storage or writes checkpoints. |
| `gremlin/progress.rs` | Private frame/path builders, compact history entries, occurrence admission, cursor transition, ordered output selection and checkpoint candidate updates in combined publication planning, checked worker publication and exact-path completion predicate. |
| `state.rs` | Storage module and Namespace interface. Namespace supplies opaque-key physical operations; private Gremlin discovery owns logical identity and backing-key selection. Published artifact keys belong to Gremlin in the checkpoint’s sorted `artifacts` list; state owns only key-addressed payload storage. Gremlin privately retains the selected backing. |
| `gremlin/history.rs` | Private progress entry encoding, boundary interpretation, checked planning, observer reconstruction with errors surfaced on the affected run and occurrence folding. Ordinary reads release their read-only observation before folding; protected rewind retains its separate namespace through publication. |
| `state/` | Storage behind `state.rs`: `contracts` (the `StateStore` trait and its types), `namespace` (opaque-key namespace operations and scoped test registration), `backend` (physical storage implementation), `filesystem` (`FileSystemStateStore`), private `contracts/writers` (shared blocking-job registration and drain), `durable` (atomic writes and the filesystem's internal write locks), `artifacts` (key-addressed payload I/O), `blob_names` (checkpoint name and blob-name validation). Owners name their blobs; `HISTORY_STREAM` and the checkpoint are reserved from generic writes. Companions are named by the caller. Provides exact-version conditional checkpoint replacement, same-backing namespace copies, ordered durability and registered writer drain. |
| `gremlin/artifact_reads.rs` | Private retained-backing reader and owner of the checkpoint’s `artifacts` field; implements narrow `ArtifactRead` without write authority. |
| `checkout.rs` | Executor-private, non-`StateStore` artifact workspace. Owns temporary files, key admission, private slots and a key → local path map for interpolation; implements `ArtifactRead`. |
| `run_log.rs` | Cloneable `RunLog`: lazy, batching single owner of the run log append stream for nonusage bus display events and acknowledged durable accounting bytes. |
| `accounting.rs` | `AccountingError` owns native request conflicts, diagnostics, direct JSON errors and retained storage causes. `AccountingCollector`: lossless usage collection, collector-owned lazy journal cache, durable log appends, projections, checkpoint barriers, and sticky accounting failures. |
| `accounting/` | `journal` owns checkpoint format and inclusion, validation, deduplication, replay, complete state encoding, RunUsage and guarded conflict retries over generic storage; `projection` owns counter and correlation-path folding rules; `ledger` provides immutable validated usage queries. |
| `run.rs` | The sequential stage loop. `Gremlin::run` walks `next_stage()` in declaration order, drives each through `run_stage_scoped`, and owns announcement, dispatch and `loop_iter` bookkeeping. Gremlin owns stage attempt setup and bail retirement. `run_stage` dispatches by `ExecutorStage` variant. |
| `parallel.rs` | Parallel fan-out/fan-in. Forks one child gremlin per child stage, launches via supervisor, awaits `LaunchResult::wait`, applies `ErrorPolicy`, publishes child outputs through the parent, and consumes terminal results for workspace cleanup. |
| `supervisor/` | Single-instance daemon. `mod.rs` owns the accept loop and op dispatch; `run_registry.rs` owns `RunHandle`/`RunState` and the live run registry. See `supervisor/AGENTS.md` for the full sub-module map. |
| `agent_runner.rs` | Agent leaf execution: `prepare_agent` (resolve everything without touching the client) and `commit_agent` (verify outputs were produced). |
| `run_agent.rs` | Agent orchestration: consumes the worker-resolved client/preparation, merges task models, runs the client, accounts usage, and invokes worker conversation/publication operations. |
| `chat_conversation.rs` | Chat turn serialization and history reads through `ArtifactRead`; persistence/compaction writes through `StateStore`. |
| `model_resolution.rs` | Cached-client coordination through `Gremlin::resolve_agent_client`, `AgentClient` with optional retained preparation, and `stage_event_model` display over that same resolved result. Delegates worker selection and preparation without storage access. |
| `run_exec.rs` | Exec orchestration: worker-owned preparation/log writer, `run_shell`, checkout verification and worker-owned output publication. |
| `stage_boundary.rs` | Worker-bound `StageInvocation` guard: assigns exact execution identity, attempts registration before the active boundary and synchronously consumes opaque retirement before the inactive boundary, including cancellation. It retains no writable storage. `stage_type` is descriptive, not input authority. |
| `socket.rs` | Unix-domain socket + daemon lock helpers. Lives in `executor::socket`. The socket lives at `$state_root/executor.sock`. |
| `exec_runner.rs` | Exec leaf execution: `prepare_exec`, `run_shell`, and `commit_exec`. Owns `ExecPrepared` and `ExecError`. |
| `bootstrap.rs` | Worktree bootstrap: `bootstrap.bind` source bindings, `bootstrap.launch_cmds`, per-worktree `bootstrap.cmds`, and launch-only `bootstrap.outputs` registration. |
| `vars.rs` | `{var}` substitution. `substitute_vars` is the shared resolver used by bootstrap, exec, and agent paths; `substitute_vars_to_env` exports to environment. |


## Chat prefetch summaries

`gremlin::ChatPrefetchReader` captures the configured state root once and
summarizes one chat ID at a time. It selects the attempt with Gremlin's winner
rule, rereads only that attempt's checkpoint, and returns a detached
`ChatAttemptSummary` of optional string facts. A nonempty string or numeric
`attempt` selects the bail diagnostic to read. Missing identities return no
summary; storage and decode errors surface on the affected run. It never opens a
writable store, locks or writes. The TUI owns matching and presentation.

## Gremlin

### Identity, workspace and construction

`Gremlin` owns its validated `GremlinId`, its backing store, its optional
workspace and its scratchpad, including their temporary-directory lifetimes.
Nothing else constructs, replaces or transfers these owners. `workdir()` lends
the workspace path; `cwd()` chooses a command directory with fallbacks;
`status_view()` is an owned snapshot.

Gremlin owns logical ID syntax: nonempty dot-separated segments of ASCII
letters, digits, underscores or hyphens. Syntax proves nothing about ownership.
State separately validates physical keys.

Constructors, all called under the run's ID lock (see
[Run-ID exclusion](#run-id-exclusion)):

- `Gremlin::init`: standalone fresh pipeline. Gremlin generates candidate IDs
  and retries `AlreadyExists` from Namespace creation.
- `Gremlin::prepare_daemon`: daemon fresh pipeline. Each candidate is locked with
  `lock_inactive` before creation. `PreparedPipeline` pairs the worker with its
  lock; only `save_options` yields `ReadyPipeline`. On failure, control awaits
  `cleanup_failed_options()`, which purges before releasing the lock.
- `Gremlin::init_chat`: a chat worker for an ID reserved by
  `RunRegistry::reserve_chat_id`. No worktree or definition snapshot.
- `Gremlin::open(id)`: reopen a persisted run.
- `fork_with_context`: a parallel child. The child inherits artifacts and
  environment and gets a fresh workspace. `admit_fresh_child` then records
  bootstrap admission and the model prefix in one conditional replacement.

Construction is cheap: it only sets identity and paths. Definition loading,
input registration and environment resolution happen in `Gremlin::prepare_run`
(`gremlin/runtime.rs`). Reading metadata or cleaning never pays for the runtime.

Read-only access goes through `GremlinView::from(id)`, which takes no lock.
`status_view` is an open-time snapshot; log, marker, exit,
tries, definition, active-invocation and usage reads are live. Per-run reads
propagate presence-probe failures instead of reporting a running or absent run.
Display locations are rendered by the backing for people; never parse or probe them.

### Discovery

Private `gremlin/discovery.rs` owns which attempt of a run is used. Namespace
supplies opaque entry keys and exact backing observations; Gremlin reads and
interprets each attempt's checkpoint. Gremlin keeps only attempts whose checkpoint `id` is exactly the
requested ID, and picks the greatest key. Attempt fields, timestamps and markers
don't affect the choice. If the winner can't be opened, discovery fails; it
never falls back to a runner-up.

The catalogue (`gremlins ls`/status) groups attempts by recorded ID, else the
key's base, else the key. It keeps the greatest key per run and omits closed or
empty runs. It opens no store and does no writes.

Purge confirms each attempt's checkpoint names the run before removing it.
Ambiguous, foreign or unreadable attempts are retained with a warning.

### Resume and definition publication

`RunRegistry::resume_run` takes the ID lock, rejects live runs, calls
`Gremlin::prepare_resume` and hands the worker and lock to `launch_locked`.

Gremlin plans resume from one checked snapshot of the checkpoint and its
committed history:

- Running runs are rejected. `done` requires an explicit stage. Otherwise the
  run must be stopped or have a recorded bail.
- The saved cursor is validated, even for rewinds.

Resume never changes the definition snapshot. `definition.json` is written at
creation and replaced only when a retried fork recreates its child.

Ordinary resume publishes on the same worker and backing: it rereads the
checkpoint, fails if it no longer matches the planned snapshot, deletes the
finished marker and then conditionally replaces the checkpoint. An explicit-stage
rewind instead publishes a successor attempt through `publish_rewind`: Gremlin
rereads the source, checks it still matches the planned snapshot and selects
which artifact keys to carry. `publish_successor` stages the successor fully and
promotes it atomically only if the source checkpoint still has the version
Gremlin read. A mismatch returns `Conflict`, which Gremlin reports as a resume
conflict; nothing replans or retries. The successor
carries the run log, token usage and definition snapshot, and no completion
marker.

Parallel child restoration reopens each recorded child and only after runtime
initialization calls `Gremlin::admit_relaunch`, which deletes the finished
marker. Any failure blocks the launch.

Rewind seeds for parallel children are parsed by Gremlin before scheduling;
parallel carries them without interpreting them. Importing retained inputs into
a successor stops at the first error with no rollback.

### Stage dispatch

`run.rs::run_stage_scoped` dispatches by `ExecutorStage`: `Agent` →
`run_agent`, `Exec` → `run_exec`, `Sequence` → `run_sequence`, `Parallel` →
`run_parallel`, `Done` → no-op. Scope (`a/b`, `loop~2`) is a sequence-level
concern.

Every stage can have a `skip_if_exists` guard. Once-only stages are admitted
durably before work, and resumed admitted stages don't recheck their guard.
Repeating sequences check the guard before and after each pass.
`Gremlin::skip_guard_exists` tries the loop-expanded key, then with
`artifact://` prepended; a lookup error fails the stage.

Launch resolves models (`StaticDefinition::resolve_models`, with the settings
rules from `Config::stage_models`) and writes them into the definition snapshot.
Each agent gets the first of: its own `model:`, the nearest enclosing
composite's `model:`, the selected profile's `model-by-stage`, settings
`model-by-stage` (each exact, then longest prefix), and the definition
`default_model`. Its task models layer the default task models, its own, then
its enclosing composites'. Composites keep no model afterwards. Dispatch
(`Gremlin::resolve_agent_client` in `model_resolution.rs`) reads only the
stage's model, falling back to the definition default, and the stage's task
models; it never consults settings. The cursor is the only source of
`model_stage_path` and display-stage fields; dispatch doesn't save or restore
them separately.

### Checkpoint edits

`edit_checkpoint` applies an edit to a fresh read and publishes it
conditionally; a version conflict rereads and applies the edit again. Edits don't
compare against an earlier observation: run-ID exclusion leaves only this run's
own writers, and an edit stays correct when reapplied to whatever they wrote.
Terminal publication runs after those writers drain and refuses a run that
already has a finished marker.

### Worker metadata and stage attempts

Private `gremlin/worker_mutations.rs` owns metadata edits:
`save_launch_options` (escaped command and optional log level),
`save_model_label` (the final resolved label), and `prepare_stage_attempt`. All
go through `edit_checkpoint` and propagate storage errors to fail the run.

Each top-level stage turn asks Gremlin once to prepare its attempt. A saved
attempt is reused verbatim only if it is `<stage>-<eight hex characters>`,
optionally followed by one or more `-resume-<four hex characters>` suffixes.
Otherwise Gremlin allocates `<stage>-<eight hex characters>`. Only after a
successful replacement does reuse clear that attempt's bail record. Attempt
setup and bail-clear failures fail the run before the stage is dispatched.
Runtime installation persists the resolved model label before committing the
in-memory runtime; a failed write leaves initialization retryable.

### Stage-error records

For pipeline agent stages, `run_agent.rs` checks the first nonblank line of
`CompletedRun.text_result` (the Done `answer`) after the client returns
successfully and before artifacts are committed. A case-sensitive
`BAIL: <class>: <detail>` marker on that trimmed line returns
`RunError::Bail` without committing artifacts. The typed `BailClass` in
`mod.rs` has four byte-stable tokens: `reviewer_requested_changes`, `security`,
`secrets`, `other`. Unknown class tokens map to `other` and remain in the
detail. Chat turns do not parse the marker; the client agent loop does not
interpret bail classes. Operator and missing-artifact bails use `other`.
The stage loop records the returned class and reason.

Private `gremlin/stage_errors.rs` owns record policy; state supplies only
physical reads, publish-if-absent and deletion. Selection reads a fresh checkpoint;
a literal nonempty string or any JSON number in `attempt` selects the suffix.
Missing, null or empty attempts select nothing; other attempt types are errors.
Records are first-writer-wins `bail_{attempt}.json` with `class`, `detail` and `ts`;
an empty class records nothing. Recording propagates checkpoint read, decode and
publication errors. During execution these fail the run, combined with its original
error; a bail then becomes a failure rather than a bail completion. Losing to an
earlier writer remains successful recording. Other runs keep going, and terminal
publication is still attempted. Already-ending callers log recording failures on
the run's correlation ID. Per-run status displays surface storage and decode errors
on the affected run, including in listings. Resume reads strictly
with the suffix from its planning snapshot.

### Active invocations

`StageInvocation` (`stage_boundary.rs`) owns execution identity and boundary
order. `gremlin/invocations.rs` owns the `active_invocations` checkpoint entries:
registration, retirement and stale reset, all through `edit_checkpoint`.
Registration never overwrites an occupied execution ID; retirement removes only
its exact entry. Drop synchronously enqueues retirement and its inactive-event
callback; cleanup retires the entry before publishing inactive, including on abort
and unwind. Direct-run cancellation starts a cleanup driver on the captured
runtime after suspended stage guards enqueue; registered completion awaits its
own cleanup barrier. Failures warn and never fail the stage.
`clear_stale_active_invocations` runs before accounting recovery and fresh chat
registration.

### Session chat operations

The session owner chooses the parked key. Gremlin resolves the effective model:
a nonempty recorded label on the parked worker wins; otherwise one registry
status lookup. `gremlin/compaction.rs` owns manual compaction on the taken
worker and persists history before cleanup. The supervisor owns selection,
eligibility and reinsertion.

## State and artifacts

### Storage seam

`Namespace` and `StateStore` (with the types in `state::contracts`) are
the only storage interfaces. Gremlin selects backing keys; other callers open,
create and delete runs only through Gremlin under the run's ID lock. Read-only
views and projections take no lock. The filesystem is the production
implementation, and there is no second production backend to catch leaks, so the contract
has to be kept honest by review. Write every rule here as if an object store
such as S3 were the backing:

- **Contract terms only.** Callers deal in opaque keys, blob names, byte images,
  checkpoint versions, append streams and prefix listings. Outside `state/`,
  nothing builds, joins, canonicalizes or opens a path into a run's storage,
  and nothing relies on directories, renames, hard links, `flock`, file modes,
  file descriptors or directory listing order.
- **Presence is fallible.** `StateStore`'s only presence probe is `exists`,
  returning `Result<bool, StateError>`.
  `Ok(false)` means confirmed absence; failed probes propagate, never imply
  absence or a running attempt. During execution, storage errors fail the
  affected run, not the daemon; terminal publication is still attempted.
- **Displays are not locators.** `state_uri_display`, `artifact_uri_display` and
  `blob_uri_display` are for people. Never parse them, open them or compare them
  to a path.
- **Extend the trait, don't work around it.** When a caller needs something the
  contract lacks, add an operation an object store could also implement (for
  example a conditional whole-object replace, never a rename), and implement it
  inside `state/`. Never downcast to `FileSystemStateStore`, re-derive the state
  root from config, or reach past the trait.
- **Name semantics, not mechanisms.** Trait docs and AGENTS text say what is
  promised (atomic visibility, ordering, conflict on a stale version), not how
  the filesystem achieves it. Filesystem mechanics belong in `state/filesystem.rs`,
  `state/durable.rs` and their docs.
- **Tests go through the seam too.** Gremlin tests may use the ownership-private
  Namespace; supervisor tests use Gremlin operations and `gremlin::Attempt`.
  Selected-backing tests use `StateStore`. Physical
  setup and fault injection that need the filesystem stay in `state` behind
  hooks keyed by run ID and attempt key, never paths.

### Checkpoints

- `read_checkpoint()` returns bytes and an exact-content version.
  `replace_checkpoint(&version, bytes)` replaces only if the contents still
  match, and is durable when it returns.
- Every checkpoint edit is read, edit, conditional replace. Only explicit
  version conflicts retry, with a fresh read; the guarded fields of the first
  observation must still match. `create_checkpoint` is the conditional write
  for a backing with no checkpoint yet.
- No contract type holds a lock or lease across calls. Concurrent writers
  within a run meet only at conditional writes.
- Storage never interprets checkpoint fields.

### Progress and cursor

`Gremlin::enter_cursor` and `complete_cursor` own cursor meaning. Private
`gremlin/progress.rs` builds frames and plans transitions; `gremlin/history.rs`
encodes and replays the progress history stream. A transition appends one
history entry and replaces the checkpoint together through
`replace_checkpoint_with_append`; the checkpoint records the committed history
boundary. Writers never replay history.

Output publication (`Gremlin::publish_primitive_outputs` for agent and exec
stages, branch publication for parallel children) reads the checkpoint and
selects keys before writing any payload. Primitive outputs reject an already
listed key with `DuplicateArtifact`. Branch outputs skip occupied primary or
bare-key alias keys, preserving the alias rule. A branch whose cursor already
says `done` is not published again.

The chosen payloads are written by key with `write_artifact`, then their keys,
the cursor transition and the history entry commit together through
`replace_checkpoint_with_append`. A conflict rereads the checkpoint and repeats
selection and writes. Previously written payloads that are no longer selected
remain unlisted and therefore unpublished. Run-ID exclusion leaves the parent
Gremlin as its attempt’s only writer; parallel branches are published one at a
time. The checkpoint commit, not the payload write, is the publication point.

`Gremlin::resolve_parallel_try` and `finalize_parallel_group` keep the parallel
try ordinal and finalization in the same checked candidate as the cursor.
Child cleanup runs only after successful finalization.

### Artifacts

An artifact is addressed by its own `artifact://scope/key` URI inside its
attempt. Gremlin owns `artifacts`, a sorted JSON array of published URIs in the
checkpoint. This list is the only record of publication: an unlisted payload
cannot be read through `ArtifactReader`, enumerated by `keys()` or checked out.

- `gremlin/artifact_reads.rs::ArtifactReader` borrows the exact retained store
  and owns interpretation of `artifacts`. Its narrow `ArtifactRead` interface
  exposes `contains` and `content`, never a payload location.
- State owns where each key’s payload lives and never interprets `artifacts`.
  `write_artifact(uri, ArtifactSource::File/Bytes)` writes the payload and returns
  nothing. `read_artifact`, `copy_artifact_to` and `regular_artifacts` access
  payloads by key; a missing payload read is `MissingArtifact`.
- Direct byte/file publishers write first, then conditionally add the key to
  `artifacts`. Republishing a listed key rewrites its payload. Stage publication
  instead follows the collision and combined progress-commit rules above.
- Child construction copies the parent’s payload namespace and puts the parent’s
  listed keys in the child’s first checkpoint. Those keys are inherited inputs,
  not new child publications.
- Rewind selects the keys to carry. `publish_successor` copies exactly those
  payloads and accepts the successor checkpoint whose `artifacts` lists exactly
  those keys; a selected key with no payload is an error. Recorded-child seeds
  name their source run and history, not payloads or locations. Imports reopen
  that source and publish the selected bytes into the successor.
- Payloads cross stores only as bytes, or through a store’s own namespace-copy
  operations. No reader or publisher receives a payload reference from state.
- `Checkout` (`checkout.rs`) is a private temporary workspace for one stage,
  not a storage backend. It validates keys, owns its local paths and never
  mutates the source store. Bare-URI interpolation uses its explicit key → local
  path map; content interpolation uses `ArtifactRead`.
- The history stream is reserved: generic stream writes reject it.
- `LandPreparation::prepare` uses a checkout for land-command substitution and
  must stay alive until the commands finish.

Bootstrap: `Gremlin::bind_argument` interprets bootstrap sources (existing files
are copied, other values are inline bytes, never resolved against the daemon
cwd). `gremlin/bootstrap_outputs.rs` keeps a checkout alive through launch and
per-worktree commands, then imports produced regular files on launch only.
Missing required outputs fail by name.

### Blobs, streams and logs

- Blobs are whole values. `publish_blob_if_absent` never replaces an existing
  blob; `Ok(false)` only means another writer won. `delete_blob` succeeds on
  durable removal or confirmed absence. Errors don't promise rollback.
- Command logs are append-only streams with one writer each.
  `run_logged_commands` writes header, live output and footer, flushing for
  concurrent readers. Failure to open a log is not fatal.
- `RunLog` is the single lazy owner of the run log stream. It batches display
  events and durable appends; batch errors are not sticky. Before appending
  after an unterminated tail it writes `!\n`, so a partial line can't become
  valid JSON and double-charge usage.
- `AccountingCollector` owns the usage journal, projection and checkpoint.
  Accounting failures are sticky across barriers.
- `StateStore::drain_writers` waits for every registered write, including ones
  whose callers were cancelled. `storage_work_scope` keeps the run's ID lock
  alive for detached storage work.

Domain owners define their persisted blob and stream names beside their serialization
and lifecycle rules: run logs in `run_log`, usage companions in accounting, markers
and diagnostics in Gremlin, saved scripts in `gremlin/scripts`, and command logs
in `gremlin/workspace`. State owns checkpoint and reserved history storage, not a
central registry of domain names or slot wrappers. Tool runtimes get only
`ToolStreams`, never a store.

Checkpoint companion replacements carry validated names and complete bytes.
Storage rejects duplicate names and reserved checkpoint/history names before
publication, replaces companions in request order, then replaces the checkpoint.
Cleanup covers only checkpoint temporaries and companions named in that request.
Successor publication copies only explicitly requested blob names; the caller
selects saved scripts and other inherited data.

### Finished-marker guarantee

If the completion marker exists, the attempt is done: every blob publication
has completed, every stream the run started is flushed and closed, and its
terminal fields are set. This holds for success, failure, stop and kill, but
persistence is not infallible. Clients check the marker, read once and trust
it. Never add sleeps, retries or length checks; incomplete data behind a marker
is a writer-side ordering bug.

To keep it:

- `transfer_registered_completion` hands a non-cloneable `TerminalOwner` to
  registry membership before dispatch. It holds the exact backing, accounting
  and run log, so abort can destroy the worker without losing terminal
  authority.
- `TerminalOwner::finish` drains writers, releases accounting, closes the log,
  then publishes terminal fields and the marker, marker last.
- Never detach store-writing tasks. Stop and kill wait for the run task, its
  producers, background commands and log writer.

Terminal publication is a conditional replacement guarding `attempt`, `status`,
`exit_code`, `ended_at` and `active_invocations`, followed by the marker. The
writes are not atomic: terminal fields can be committed without a marker. On
failure the registry produces a failed receipt, stopped watch state and one
failure event.

`Gremlin::run(self, …)` consumes the worker and returns a `DirectRunResult`
that can only read its own backing. Preparation and root-cursor completion
errors bypass the worker accounting cut; registered runs then record the error
as exit 1 and the registry winner attempts terminal publication.

## Supervisor

The supervisor owns the accept loop and a shared `RunRegistry`. Each live run is
a `RunHandle` (cancel token, task, abort flag, `RunState` watch, interactive
handle and `TerminalOwner`). See `supervisor/AGENTS.md`.

### Run-ID exclusion

Concurrency between writers of one run is protected at the run-ID level and
nowhere finer. The rules:

- Mutating a run requires a writable `Gremlin`. Views (`GremlinView`) and
  projections are read-only and take no lock.
- A writable `Gremlin` is opened (`Gremlin::open`) or created (fresh launch,
  chat, child fork) only while holding that ID's lock. `RunRegistry` keeps one
  `tokio::sync::Mutex` per run ID: `acquire_id_lock(id)` waits for it,
  `lock_inactive(id)` waits for it and then requires the run not to be live, and
  `IdLock` is the guard. Registration (`launch_locked`, `launch_child`,
  `register_chat`) hands exclusion over to live membership; the lock is then
  released.
- Detached storage work that may outlive its caller (a cancelled parallel child
  preparation) keeps the lock alive by sharing it through `storage_work_scope`.
- Cross-process exclusion is the daemon's `executor.lock` (`socket.rs`); there is
  one daemon, so one registry, per state root.
- Join and cleanup of a finished parallel child take no lock, as do registered
  runs' own writes: the live worker is the only writer while it is registered.

Do not add claim, lease, ticket, reservation, generation or "authority" types on
top of this, nor per-operation busy signals.
If a new race appears, first check that the writer holds a `Gremlin` opened under
the ID lock; widen what the lock covers before inventing a finer-grained one.

Lock ordering:

- Never await an ID lock while holding the run map, never join stop work under
  the map, and never wait for another ID while holding a stop's ID lock.
- Launch does all setup, spawn, insertion and receipt installation under one
  map write guard with no await, then unlocks, emits `RunStarted`, releases the
  ID lock and sends go. Don't split these across lock scopes.
- `handle_run_finished` removes the winning entry and keeps the map lock through
  owner finish and receipt resolution, so observers never see an inactive run
  before persistence.

### Stop and removal

- Control stop (`stop_for_control`) takes the ID lock, then removes the live run.
  Only a failed removal proves the run is inactive, and only then does
  `Gremlin::stop_orphan` mark the persisted run stopped.
- A winning removal hands the handle and ID lock to a registry-owned task. That
  task joins the executor, producers and background commands, flushes
  accounting, calls `finish(1)`, sends watch `stopped` and resolves the receipt,
  even if the caller has gone away.
- Removal compares the registration's `aborted` `Arc` with `Arc::ptr_eq`, never
  the run ID, so a stale request can't stop a successor. Parallel children use a
  launch-bound `ChildStop` and track launches by key, not ID.
- Persisted stop constructs no worker and does no marker, replay or reap.
- Teardown marks `closed`, runs best-effort cleanup commands, removes the
  workspace and scratchpad, and on purge removes confirmed attempts. The ID lock
  is held through teardown and the single `RunRemoved` notification.
- The daemon is idle only with zero connections, an empty run map and zero
  in-flight stops, observed together under the map read lock.

`LaunchResult` is observation-only: status, terminal cursor, stored-exit
assessment, a single-child join and consuming cleanup. Stored exit zero alone
does not mean supervisor success. Parallel joins run for every retained child
workspace, including failed ones; cleanup runs only after the group is durably
finalized.

The daemon lock protocol: the parent CLI acquires `executor.lock`, dups the fd
and spawns `gremlins serve <fd>`; the child reconstructs the lock from the fd.

### Watch and logs

- Passive `watch` shows only live bus events, tolerates lag with explicit
  `lagged` records, and never backpressures producers.
- `log` follow reads only `GremlinView::open_log()` and stops on
  `GremlinView::is_finished()`. It has no bus subscription and no fallback to
  persisted tails.

## Key invariants

- **Checkpoints change only through `StateStore`.** Never write `state.json`
  directly from run-loop code; use the owning Gremlin operation or `StateStore`
  for independently owned storage. Nothing outside `state/` may assume a
  filesystem behind the trait (see "Storage seam").
- **Bail classes are byte-stable.** `reviewer_requested_changes`,
  `security`, `secrets`, `other` are persisted and read cross-process.
  See top-level `AGENTS.md`.
- **Stage names in `state.json` are pipeline-owned.** The harness must not
  invent or rename them.
- **Framework keys are runtime-injected.** `cwd` and `base_ref` (and other
  `FRAMEWORK_KEYS`) are stripped from user options before substitution.
  See `stage_spec/constants.rs`.
- **Repeating sequences scope `loop_iter`.** Each iteration saves the incoming
  `loop_iter` and appends `~<sequence>~<iteration>` for its body, restoring the
  saved value on success or error. Cancellation is checked before each iteration
  and interrupts interval sleeps.
- **Environment rules.** `resolve_env` seeds the `GREMLIN*` system variables
  for the run ID, project root and workdir before sourcing `bootstrap.env`,
  then re-asserts them on top — bootstrap can shape the environment but cannot
  redirect harness paths. Definition authors should use declared artifact
  bindings for file exchange and the worktree for disposable installs.
- **Bootstrap/exec failures must not crash the daemon.** They surface as
  `RunError::BootstrapFailed` / `RunError::StageFailed`, recorded via
  Gremlin's stage-error record policy; terminal-state publication is attempted
  and its failures must surface too.
- **Terminal publication is checked and fallible.** Cleanup alone is not proof
  of persisted completion.

## Where to look for…

| You want to … | Look at |
|---|---|
| Change the run loop / stage sequencing | `run.rs::Gremlin::run`, `run_stage_scoped`, `run_sequence` |
| Change model selection / client preparation | `gremlin/primitives.rs::Gremlin::{resolve_model_spec, resolve_client}`; `model_resolution.rs::Gremlin::resolve_agent_client` retains preparation and displays the resolved client |
| Add or change storage/artifact behavior | `state/contracts.rs::StateStore` trait + `state/filesystem.rs`, `state/artifacts.rs` |
| Understand child inheritance and missing-field defaults | `gremlin/fork.rs::Gremlin::write_fork_state` |
| Change environment assembly | `gremlin.rs::resolve_env`, `system_env`, `framework_subs` |
| Understand forking | `gremlin/fork.rs`, `parallel.rs::run_parallel` |
| Change parallel error policy / merging | `parallel.rs` — `apply_error_policy`, `publish_child_outputs` |
| Add a supervisor op | `supervisor/ops/` — `control.rs` (launch/stop/resume/rm), `model.rs` (model/chat_model/compact), `query.rs` (ls/status/info/artifact/snapshot). Wire new ops through `dispatch_op` in `supervisor/mod.rs`. |
| Add or change live stage display / input | `stage_boundary.rs` (boundary producer), `supervisor/attachment.rs` (live-only passive watch), and `supervisor/input.rs` (separate exact execution input) |
| Add or change agent stage execution | `run_agent.rs` + `agent_runner.rs`; worker preparation in `gremlin/primitives.rs` |
| Change conversation scope / restore / persistence | `gremlin/conversations.rs`; chat storage helpers in `chat_conversation.rs` |
| Change run preparation / skip guards / bootstrap eligibility | `gremlin/runtime.rs` |
| Add or change exec stage execution | `run_exec.rs` + `exec_runner.rs` |
| Change the daemon socket/lock protocol | `executor::socket::GremlinsDaemonLock`, `bind_socket`, `connect_socket` |
| Change bootstrap behavior / bindings / outputs | `bootstrap.rs::run_definition_bootstrap` (timing/defaults), `Gremlin::bind_argument` (source interpretation), `gremlin/bootstrap_outputs.rs` (checkout/import) |
| Change exec/agent leaf execution | `exec_runner.rs` / `agent_runner.rs` (`prepare_*` + `commit_*`) |
| Change agent system prompt | `agent_runner.rs` (`prepare_agent`'s `system_prompt`) and `clients/system_prompts.rs` |
| Change the `Landscape` tool | `gremlins-landscape/src/lib.rs` (`format_landscape_block_tool`) and `clients/tools/handlers/landscape.rs` |
| Change `{var}` substitution | `vars.rs::substitute_vars`, `substitute_vars_to_env` |


## Error taxonomy

`RunError` (in `mod.rs`) is deliberately coarse:

- `Bail` — stop the run with a typed `BailClass` and operator-facing reason; pipeline agent markers supply the class, while operator and missing-artifact bails use `other`.
- `BootstrapFailed` — a bootstrap command exited non-zero.
- `StageFailed` — a stage failed, named for the operator; post-client accounting failures retain a boxed `AccountingError` source, while ordinary stage failures have no source.
- `Accounting` — accounting's typed request conflict, transparent storage/shared causes, direct JSON error or plain diagnostic. Accounting alone owns request identity; storage retains physical `StateError` causes, including shared RunLog failures.
- `Message` — diagnostics constructed by the executor or converted from other errors.
- `Io`, `State` — lower-layer errors passed through unchanged.
- `TerminalPublication` and `Finalization` — executor wrappers retaining typed causes. Conflict lookup traverses accounting and attributed stages through these wrappers, never storage or diagnostic text. Completion preserves stage attribution only for matching present request IDs; compound or terminal finish failures take precedence.

Leaf runners additionally have their own error types (`AgentError`,
`ExecError`) that wrap resolution and artifact-verification failures;
the run loop records those and maps them to `RunError::StageFailed`
rather than leaking runner-specific types to the daemon.

## `done_check` option (DSL agents)

An agent stage may set `options.done_check` to a nonblank shell command
(`executor/dsl_done.rs`). On every standalone `Done`, required outputs are
checked first. Supervised runs query the real `gremlins artifact <id> --exists
<uri>...` CLI under a pending-output scope; in-process runs without a supervisor
check the resolved checkout files directly. Only when this check passes is the command run (interpolated with
stage substitutions, cwd = stage cwd, `GREMLINS_DONE_SUMMARY` and
`GREMLINS_OUTPUT_<KEY>` in env). Exit 0 accepts, exit 1 returns bounded output
to the model as a retry (consumes the reminder budget; when spent, `Done`
completes), any other status/timeout/cancel fails the run. Text-only turns use
the same artifact predicate for the missing-artifact reminder; the custom
command is never run. The scope token is in the generated CLI's env only and
is revoked afterwards. Cancellation kills and reaps the whole process group.
