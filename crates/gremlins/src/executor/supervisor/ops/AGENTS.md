# ops/ — socket op handlers

The ops sub-module contains handlers for every opcode that can arrive on
the daemon's Unix socket. Handlers are grouped by category: lifecycle
mutations, queries, and model configuration.

`mod.rs` re-exports all handlers and also contains `handle_create_session`,
the coordinating factory that creates a new TUI session.

## File map

| File | Role |
|---|---|
| `mod.rs` | Re-exports all handlers from sub-modules. Contains `handle_create_session`: binds a per-session Unix socket, spawns a session task (`SessionState` / `SessionTaskHandle`), moves an opaque registry-issued chat reservation into the session actor, reports its borrowed ID as `chat_run_id`, and starts the session listener. |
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
4. Initializes a `Gremlin`, then calls its `save_launch_options` with the already
   escaped command and optional validated `RunLogLevel`. Gremlin owns schema,
   identity, guarded conflict merging and checked publication on exact backing;
   the handler constructs no checkpoint maps.
5. On persistence failure, awaits `clean(true)` and returns the existing
   `failed to persist launch options` error. It never registers, sends a receipt
   or activates policy on this path.
6. On success, awaits `RunRegistry::launch_run_with_outcome`. Pipeline launch
   acquires the run-map write lock before any `launch_common` effects. Under that
   one guard it synchronously activates persisted policy, sets up channels and the
   lossless run-prefix subscription, transfers terminal authority, spawns the
   go-gated task, inserts membership and installs the optional first-launch receipt.
   No await follows lock acquisition in this launch path. Unlock, emit `RunStarted`,
   release the child claim if present, then send go. Launch and launch-wait share
   this ordering; no separate awaited insertion or receipt installation is allowed.

### Session chat creation

`handle_create_session` allocates a non-cloneable `ChatReservation` from the
shared `RunRegistry` and moves it into `SessionTaskHandle::reserve_chat_run_id`.
The actor checks the issuing registry and owns the advertisement; replies contain
only its string ID. Allocation creates no backing, ID claim or live membership.
Creation failure tears down the session and listener resources. Replacement drains
old chat work before moving a newly issued reservation through
`CompleteReplacement`; closed sessions reject installation.

Fresh launch selection, claimed construction and the single mailbox parking commit
belong to `chat/` and `session_task`, not these handlers. Setup failure preserves
an advertised reservation even after checkpoint creation. Removal, retirement and
teardown revoke it; closing the session prevents parking without itself discarding
the advertisement.

### Stop flow

`handle_stop` validates the ID first and awaits `RunRegistry::stop_for_control`.
It retains the entire opaque guarded result through response construction,
borrowing only the live-or-persisted outcome. Reaping and events belong to the
registry-owned stop task, not the wire caller. The registry owns one
exact-ID gate across live removal or synchronous persisted stop and the reply; only
failed map removal authorizes its same-gate inactive claim. Control never receives
a claim or opens/interprets storage.

Before delivering a live outcome, the registry task reaps once using the exact
captured model, even if empty, and emits one correlated `RunStopped` only on
successful publication. These effects survive cancellation of `handle_stop`.
The handler only replies `stopping` for live success or returns the publication
failure diagnostic without persisted fallback. Control targets the ID after
waiting for any resume, without a pre-wait registration snapshot. Direct stops
instead snapshot the exact registration before the gate; child cleanup uses a
launch-bound `ChildStop` retaining the exact `aborted` Arc identity, separate from
observation-only `LaunchResult`. Neither may stop a successor by ID. Parallel
schedulers keep stop capabilities and retire completions by unique launch tickets,
not reused child IDs. A dropped
waiter or cleanup-task failure never authorizes orphan handling. On absence, Gremlin's
claimed operation owns raw terminal eligibility, identity validation and the
protected latest-object edit. Private Gremlin discovery requests only the editable
checkpoint using that same inactive claim, selecting the greatest full physical
key with an exactly matching raw string ID. It cannot yield a general store.
Storage resolves scoped test ownership or supplies observations, then owns
exclusion and atomic bytes, not ordinary winner policy. Terminal responses need
no writer lock; a nonterminal edit strictly rechecks the latest object's ID under
continuous writer protection through installation, without a second terminal
decision, worker construction or recovery.
Persisted terminal/marked replies and unknown/update errors are translated without
live side effects. Session/global chat relinquishment and turn waits precede
`handle_stop`, outside its ID gate. Global control uses
`stop_session_chat_gremlin` to revoke at the owning actor before gated stop.
`handle_session_stop` first removes local ownership, takes the parked worker and
drains the local turn. If removal found no local ownership, it invokes the same
global helper using the daemon's actual shared `SessionRegistry`, then calls
`handle_stop` exactly once. Thus a stop from another session also revokes a pending
launch or advertised retry at its owner. Session IO carries that registry only for
this lookup and still validates dispatcher session IDs. The helper snapshots
session handles before awaits; neither session-map nor run-map locks cover turn
waits or mailbox calls. Never move a turn-done wait into live stop cleanup or
reacquire a gate already retained by the registry.

### Resume flow

`handle_resume` only validates the ID, decodes the optional stage and typed
`ResumeModelInput` (`Absent`/`Selection`/`Invalid`), calls
`RunRegistry::resume_run`, and formats the returned stage or owned error. It
neither initializes config nor opens storage, acquires claims or receives a
writable Gremlin.

The registry acquires one exact-ID `InactiveRunClaim` and rejects live membership
before config/storage access. `Gremlin::prepare_resume_claimed` borrows it to own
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
transfers resources directly to the returned backing's worker without reopening or awaiting after selection. The registry retains the
unchanged claim through preparation, handoff and awaited `launch_run` registration,
never a detached wrapper or lock reacquisition.

### Removal flow

`handle_rm` validates wire fields and calls `RunRegistry::remove_run`. The
registry excludes membership under the exact ID lock, lends its checked
`InactiveRunClaim` to Gremlin for cleanup, and publishes `RunRemoved` before
releasing authority. Gremlin alone opens the claimed identity and loads clean
commands without runtime initialization. The handler only formats the reply;
it receives neither a writable run nor a claim.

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
one exact-ID inactive claim and transfers it to `Gremlin::snapshot_claimed`.
Gremlin owns persisted eligibility, recorded source interpretation, and conditional
publication against the whole expected state, retaining the claim throughout.
The handler formats the returned path and byte count or error; it never opens
writable backing, reads raw state, acquires claims, or publishes snapshots.

Artifact puts only decode
wire fields and call `RunRegistry::put_artifact`, formatting its path or owned
error string. The registry serializes by exact ID and rejects live membership
before transferring a checked claim directly to `Gremlin::put_claimed_artifact`.
Gremlin alone opens backing by that claim's identity, requires persisted `done`
or `stopped` before checking the artifact spelling, parses the URI, and awaits
publication with authority retained. The handler must not open stores, decide
terminal eligibility, parse put URIs, or receive a write claim.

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
- **Stop revokes at the owner before taking the gate.** `handle_session_stop`
  relinquishes locally, or uses `stop_session_chat_gremlin` against the actual
  shared session registry when the requesting session does not own the ID.
  Global control uses the same helper. Pending attempts and advertised retries
  are revoked before the single `handle_stop` call, including before registration.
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
| Change stop behavior | `control.rs::handle_stop` (wire only), `../run_registry.rs::RunRegistry::stop_for_control` (gate, membership and caller-independent live effects), `../../gremlin/orphan_stop.rs` (persisted policy); `stop_session_chat_gremlin` retains session retirement |
| Change resume behavior | `control.rs::handle_resume` (wire only), `../run_registry.rs::RunRegistry::resume_run`, `../../gremlin/resume.rs::Gremlin::prepare_resume_claimed` |
| Change status output fields | `query.rs::handle_status` |
| Change model resolution for TUI | `model.rs::handle_model`, `handle_chat_model` |
| Change manual compaction | `model.rs::handle_compact` (eligibility and responses), `../../gremlin/compaction.rs` (worker operation) |
| Change artifact read/write | `query.rs::handle_artifact` |