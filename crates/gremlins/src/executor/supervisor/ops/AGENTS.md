# ops/ — socket op handlers

The ops sub-module contains handlers for every opcode that can arrive on
the daemon's Unix socket. Handlers are grouped by category: lifecycle
mutations, queries, and model configuration.

`mod.rs` re-exports all handlers and also contains `handle_create_session`,
the coordinating factory that creates a new TUI session.

## File map

| File | Role |
|---|---|
| `mod.rs` | Re-exports all handlers from sub-modules. Contains `handle_create_session`: binds a per-session Unix socket, spawns a session task (`SessionState` / `SessionTaskHandle`), reserves a chat run ID in the session actor, reports it as `chat_run_id`, and starts the session listener. |
| `control.rs` | Lifecycle-mutating ops: `handle_launch`, `handle_stop`, `handle_resume`, `handle_rm`, `handle_session_stop`, `stop_session_chat_gremlin`. Also launch helpers: `parse_stage_inputs`, `resolve_filepath_source_values`, and `validate_launch_inputs`. |
| `query.rs` | State inspection ops: `handle_status`, `handle_artifact` (read + write path), `handle_snapshot`. Shared live-first read-only view resolution lives in `supervisor/store.rs`. |
| `model.rs` | TUI model configuration ops: `handle_model` (show/set/clear the TUI chat model override), `handle_chat_model` (read the effective chat model for a session), `handle_compact` (compact conversation history). |

## Architecture

### Op dispatch

`supervisor/mod.rs::dispatch_op` routes by the JSON `"op"` field. Each
handler receives the request JSON, the state root path, and optionally a
socket reader/writer (for streaming ops like `log`, passive `watch`, and
exact execution `input`). Wire `attach` is retired and rejected; watch/input
connection handoff lives in `supervisor/mod.rs` and `session.rs`. Handlers
return a JSON response value; streaming handlers write directly to the
shared writer.

### Launch flow

`handle_launch` (in `control.rs`):
1. Validates the request (`validate_launch_inputs`).
2. Resolves filepath source values relative to the project root
   (`resolve_filepath_source_values`).
3. Loads the pipeline definition.
4. Awaits `Gremlin::prepare_daemon`, receiving opaque `PreparedPipeline`, which
   pairs the worker with its run-ID lock. Gremlin owns validation, candidate
   generation, collision retries, exclusive creation and assembly; creation errors
   retain the `failed to create gremlin` response.
5. Passes the already escaped command and validated optional `RunLogLevel` to
   consuming `PreparedPipeline::save_options`. It calls `save_launch_options` on
   that worker; Gremlin owns schema, identity and checked exact-backing publication.
   Control never receives storage, the lock or an extracted worker.
6. On persistence failure, consumes the returned preparation with awaited
   `cleanup_failed_options()` before the existing `failed to persist launch
   options` response; Gremlin purges and then releases the lock. Neither failure
   activates policy, delivers a receipt, emits an event or starts a task;
   cancellation adds no rollback or detached launch.
7. Success alone yields opaque `ReadyPipeline`, consumed by
   `RunRegistry::launch_ready_with_outcome`, which hands worker and lock to
   `launch_locked`. Insertion requires vacant membership before any
   `launch_common` effect. Failure returns an error without replacing or cleaning
   an incumbent or reporting a successful ID.
8. Under the insertion write guard, synchronously activate policy, set up channels
   and the lossless prefix subscription, transfer terminal authority, spawn the
   go-gated task, insert membership and install the optional first-launch receipt.
   Unlock, emit one correlated `RunStarted`, release the ID lock, then send go,
   with no intervening suspension. Cancellation while waiting starts nothing.
   Launch and launch-wait share this ordering; never wait for completion while
   holding the ID lock.

### Session chat creation

`handle_create_session` reserves a chat run ID with
`RunRegistry::reserve_chat_id` and installs it with
`SessionTaskHandle::reserve_chat_run_id`; replies contain the ID as
`chat_run_id`. Reservation creates no backing, ID lock or live membership.
Creation failure tears down the session and listener resources. Replacement drains
old chat work before installing a newly reserved ID through `CompleteReplacement`;
closed sessions reject installation.

Fresh launch, construction and the single mailbox parking commit belong to
`chat/` and `session_task`, not these handlers. Setup failure keeps the reserved
ID even after checkpoint creation. Removal, retirement and teardown clear it.

### Supplied-ID mutation exclusion

Snapshot, artifact put, resume (ordinary or stage), removal (including purge) and
control stop take the run's ID lock in the registry for the whole operation (see
"Run-ID exclusion" in `executor/AGENTS.md`). Handlers never take or receive the
lock; they propagate the registry's owned String error through the existing wire
response, preserving distinct live diagnostics and validation order. Read-only
queries and artifact reads/exists take no lock.

### Stop flow

`handle_stop` validates the ID first and awaits `RunRegistry::stop_for_control`,
borrowing only the live-or-persisted outcome. Reaping and events belong to the
registry-owned stop task, not the wire caller. The registry holds the ID lock
across live removal or synchronous persisted stop; only failed map removal leads
to `Gremlin::stop_orphan(id)` under that same lock. Control never opens or
interprets storage.

Before delivering a live outcome, the registry task reaps once using the exact
captured model, even if empty, and emits one correlated `RunStopped` only on
successful publication. These effects survive cancellation of `handle_stop`.
The handler only replies `stopping` for live success or returns the publication
failure diagnostic without persisted fallback. Control targets the ID after
waiting for any resume, without a pre-wait registration snapshot. Direct stops
instead snapshot the exact registration before the ID lock; child cleanup uses a
launch-bound `ChildStop` retaining the exact `aborted` Arc identity, separate from
observation-only `LaunchResult`. Neither may stop a successor by ID. Parallel
schedulers keep stop capabilities and retire completions by unique launch keys,
not reused child IDs. A dropped
waiter or cleanup-task failure never authorizes orphan handling. On absence, Gremlin's
orphan stop owns raw terminal eligibility, identity validation and the
protected latest-object edit. Private Gremlin discovery requests only the editable
checkpoint for that ID, selecting the greatest full physical
key with an exactly matching raw string ID. It cannot yield a general store.
Storage resolves scoped test ownership or supplies observations, then owns
exclusion and atomic bytes, not ordinary winner policy. Terminal responses need
no writer lock; a nonterminal edit strictly rechecks the latest object's ID under
continuous writer protection through installation, without a second terminal
decision, worker construction or recovery.
Persisted terminal/marked replies and unknown/update errors are translated without
live side effects. Session/global chat relinquishment and turn waits precede
`handle_stop`, outside its ID lock. Global control uses `stop_session_chat_gremlin`
to relinquish at the owning actor before stop.
`handle_session_stop` first removes local ownership, takes the parked worker and
drains the local turn. If removal found no local ownership, it invokes the same
global helper using the daemon's actual shared `SessionRegistry`, then calls
`handle_stop` exactly once. Thus a stop from another session also relinquishes a
pending launch or reserved ID at its owner. Session IO carries that registry only for
this lookup and still validates dispatcher session IDs. The helper snapshots
session handles before awaits; neither session-map nor run-map locks cover turn
waits or mailbox calls. Never move a turn-done wait into live stop cleanup or
reacquire an ID lock already held by the registry.

### Resume flow

`handle_resume` only validates the ID, decodes the optional stage and typed
`ResumeModelInput` (`Absent`/`Selection`/`Invalid`), calls
`RunRegistry::resume_run`, and formats the returned stage or owned error. It
neither initializes config nor opens storage, takes the ID lock or receives a
writable Gremlin.

The registry takes the run's ID lock and rejects live membership before
config/storage access. `Gremlin::prepare_resume(id, …)` owns
config, recovery, one full expected-state snapshot, persisted eligibility,
committed definition/model semantics, cursor validation and rewind planning.
Invalid model input is rejected after eligibility; rewinds also validate the saved
cursor. Ordinary resume calls the private Gremlin definition publisher on its
retained backing. Explicit-stage rewind awaits `StateStore::begin_namespace` once
on the exact borrowed predecessor. Its opaque `ProtectedNamespace` allows only
the private authorization child to run Gremlin's synchronous settlement decision;
disk retains the same writer lock through evidence, settlement and subsequent
paired checkpoint capture before yielding `LockedNamespace`. Settlement failure
permits no capture or successor. Explicit recovery uses mandatory
`begin_checkpoint_recovery` and opaque `ProtectedRecovery` under the same ownership
rule; storage never interprets run fields. Gremlin compares the whole checked planning projection
and consumes that very capability to publish the complete successor. Read errors
and conflicts fail without retry, replanning or a release/relock gap. Storage owns
physical exclusion on disk, or a pinned memory observation with a shared publication
gate and atomic identity, checkpoint and observed-prefix validation; neither store
compares plans. Storage's separate protected latest-attempt admission remains under
the writer lock before replacement or hidden staging, including journal ordering,
recorded identity, canonical namespace checks and numbering/exhaustion checks.
Ordinary discovery and test registrations cannot replace those checks. Gremlin
transfers resources directly to the returned backing's worker without reopening or
awaiting after selection. The registry holds the ID lock through preparation and
`launch_locked` insertion, shared with ready fresh admission. Resume adds no
options edit or first-launch receipt. Vacancy is checked before live effects.

### Removal flow

`handle_rm` validates wire fields and calls `RunRegistry::remove_run`. The
registry excludes membership under the ID lock, calls `Gremlin::remove(id, purge)`
for cleanup, and publishes `RunRemoved` before releasing the lock. Gremlin alone
opens the run and loads clean commands without runtime initialization. The handler
only formats the reply; it receives neither a writable run nor the lock.

### Query path

`handle_status` uses `state_view_for_id`: registered `GremlinView::status_view`
first, then `GremlinView::from` to preserve persisted status errors and orphan
classification. Artifact reads use `supervisor/store.rs::resolve_view_for_id`
and the view's `artifact_keys`, `content`, and `missing_artifacts` methods.
The resolver returns `Result<GremlinView<Result<GremlinStatus, RunError>>, Value>`:
registered backing returns immediately even on a status error; otherwise it uses
`GremlinView::persisted`, whose outer result contains an optional view. Persisted
`None` maps to `unknown gremlin {id:?}` and outer errors to `gremlin {id}: {e}`
wire responses. Callers propagate those responses without wrapping them again.
Artifact and definition reads do not depend on successful status validation.
Definition reads use the same resolver and call `definition_bytes` in a blocking
task. These readers do not open mutable state or downcast stores. Persisted views
use private Gremlin optional discovery: state resolves scoped test registrations
once or supplies physical observations, and Gremlin chooses the greatest full key
whose raw string ID exactly matches. Owned absence and errors do not fall through
to disk. Selection absence stays distinct from a selected view's status error.

Run listing instead consumes one physical catalogue scan, never an open by ID.
Gremlin groups by nonempty raw string ID verbatim, otherwise the supplied physical
base or whole key, keeps the greatest full key and only then omits closed or empty
winners. Older entries are never resurrected. Status projects each survivor from
its single raw snapshot; state supplies marker probes and three independent display
locations. Listing performs no blob read, history replay, recovery, lock or write.

`handle_snapshot` is a mutation: it validates the ID, initializes global config,
and calls `RunRegistry::snapshot_run`. The registry excludes registered runs under
the ID lock and calls `Gremlin::refresh_snapshot(id)`. Gremlin owns persisted
eligibility, recorded source interpretation, and conditional publication against
the whole expected state, with the lock held throughout. The handler formats the
returned path and byte count or error; it never opens writable backing, reads raw
state, takes the lock, or publishes snapshots.

Artifact puts only decode
wire fields and call `RunRegistry::put_artifact`, formatting its path or owned
error string. The registry takes the ID lock and rejects live membership before
calling `Gremlin::put_finished_artifact(id, …)`. Gremlin alone opens backing for
that ID, requires persisted `done` or `stopped` before checking the artifact
spelling, parses the URI, and awaits publication with the lock held. The handler
must not open stores, decide terminal eligibility, parse put URIs, or take the lock.

## Manual compaction

Each attempt tries eligible server compaction first, then a local handoff on the
same messages if the server is skipped or unsuccessful. The summary replaces the
whole committed history, including short chats; no recent-turn tail is retained.

`handle_compact` owns session selection, same-ID turn exclusion, taking the parked
worker, and checking its `ChatDefinition` for interruption. Interrupted workers
are reinserted before rejection. Otherwise it passes the shared compaction state
and static chat-system fallback to `Gremlin::compact_chat`, then awaits guarded
reinsertion exactly once on every ordinary result before formatting a response.

The private `gremlin/compaction.rs` operation owns client construction from the
worker definition's default model, full history reconstruction on that worker's
backing, accounting correlation, one manual compaction attempt and persistence.
Saved request context is preserved verbatim, including an absent system; the
fallback applies only when the whole context is absent. Conversation owns the
strategy and chat persistence owns replacement-before-cleanup ordering. Only a
persisted summary returns `Ok(Some(CompactionReport))`; `NothingToCompact` alone
returns `Ok(None)`. All other failures return owned strings without attempting
persistence on pre-persistence failure or no-op.

`None` returns an `ok` no-op with `{"compacted": false, "reason": "nothing to
compact"}`. `NoBackend` and `LocalSummaryFailed` retain their Display errors,
including the server decision. Reports retain `server_decision` for the TUI's
local-fallback explanation.

## Key invariants

- **Controls mutate; queries inspect.** Control ops change `RunRegistry` and
  gremlin state. Query ops are read-only (except `handle_artifact`'s write
  path, whose registry operation rejects registered runs and whose Gremlin owner
  requires persisted `done` or `stopped` status; `handle_snapshot` also publishes
  state and requires those statuses).
- **Stop relinquishes at the owner before taking the ID lock.** `handle_session_stop`
  relinquishes locally, or uses `stop_session_chat_gremlin` against the actual
  shared session registry when the requesting session does not own the ID.
  Global control uses the same helper, before the single `handle_stop` call.
- **Resume planning belongs to Gremlin.** Production resume uses cursor/history
  rewind planning, not the test-only `parallel_runtime_keys` helper.
- **Model ops are session-scoped.** `handle_model` sets a global TUI config
  override; `handle_chat_model` reads the effective model for a specific
  session, selecting the parked key before the active turn ID. Gremlin interprets
  a nonempty parked recorded label first and lazily asks the registry for that
  exact session key's live status model only when the parked label is absent.

## Where to look for…

| You want to … | Look at |
|---|---|
| Add a new op handler | Add the function in the appropriate sub-module, re-export via `mod.rs`, wire in `supervisor/mod.rs::dispatch_op`. |
| Change launch behavior / inputs | `control.rs::handle_launch`, `parse_stage_inputs`, `validate_launch_inputs` |
| Change stop behavior | `control.rs::handle_stop` (wire only), `../run_registry.rs::RunRegistry::stop_for_control` (ID lock, membership and caller-independent live effects), `../../gremlin/orphan_stop.rs` (persisted policy); `stop_session_chat_gremlin` retains session retirement |
| Change resume behavior | `control.rs::handle_resume` (wire only), `../run_registry.rs::RunRegistry::resume_run`, `../../gremlin/resume.rs::Gremlin::prepare_resume` |
| Change status output fields | `query.rs::handle_status` |
| Change model resolution for TUI | `model.rs::handle_model`, `handle_chat_model` |
| Change manual compaction | `model.rs::handle_compact` (eligibility and responses), `../../gremlin/compaction.rs` (worker operation) |
| Change artifact read/write | `query.rs::handle_artifact` |