# supervisor/ — the daemon layer

The supervisor is the single-instance daemon that owns the global run map,
the socket accept loop, and all op dispatch. It runs as `gremlins serve` and
is spawned by the CLI for every command that needs a daemon (`launch`, `stop`,
`resume`, etc.).

The module was split from a monolithic `supervisor.rs` during the
`break-executor` refactor. `mod.rs` remains the hub: it holds the accept loop,
`dispatch_op`, shared helpers (`ok_response`/`error_response`),
and re-exports. The `RunHandle`/`RunState` types live in `run_registry.rs`, and
`CurrentTurn` in `chat/mod.rs`.

## File map

| File | Role |
|---|---|
| `mod.rs` | Hub: module declarations, accept loop (`run_supervisor`, `handle_connection`), `dispatch_op`, `ok_response`/`error_response`, and all pub(crate) re-exports. |
| (event bus) | `gremlins-magic-bus` supplies generic `Bus<P>` primitives. `gremlins::events` owns `EventKind`, the global `Bus<EventKind>`, `init_bus`, subscription helpers, emitters, and usage stats. |
| `connection.rs` | Supervisor-local `SharedWriter` socket writes and closure-based `ConnectionGuard` connection accounting. |
| `rpc.rs` | `ReplyWriter`: request-local reply correlation over `connection.rs`'s `SharedWriter`. Only unidentified `ok`/`error` replies inherit the request id; events and explicit receipt ids are unchanged. |
| `lifecycle.rs` | Child gremlin lifecycle: `setup_gremlin_channels`, `run_gremlin_task` and `reap_client_for`; setup installs the shared `executor/run_log.rs::RunLog`. |
| `run_registry.rs` | `RunHandle`/`RunState`/`LaunchResult` types plus `RunRegistry`: run map, exact claims, checked admission, connection counter and chat-id sequence; private `run_registry/allocation.rs` owns transient scans and allocation lifetimes. |
| `attachment.rs` | Live-only passive `handle_watch`: filtered run/stage/invocation bus display and lifecycle. |
| `input.rs` | Exact execution input IO: use the session/global binder, then deliver commands/receipts independently of display. |
| `session.rs` | Client session IO layer: `run_session_listener`/`run_session_dispatcher`, `handle_session_main`/`handle_session_op`/`handle_session_aux`, and `verify_session_id`. Uses `SessionTaskHandle` for session state and `RunRegistry` for run operations. |
| `session_task.rs` | Per-session state owner: `SessionState`, `SessionTaskMsg`, `SessionTaskHandle`, `spawn_session_task`/`run_session_task`, and teardown. Owns exact input resolution (`bind_global` / `SessionTaskHandle::bind_input`), `BoundInput`, session input claims, parked chat gremlins, current turn, opaque advertised chat reservation, pending attempt revocation, atomic fresh/redrive parking and handles, listener and auxiliary tasks. |
| `prompt_msg.rs` | `PromptMsg` shared by the session and chat turn loop. |
| `store.rs` | Live-first `resolve_view_for_id` returns a fallible-status `GremlinView` or a wire error, preferring registered backing over persisted backing; `read_definition` reads committed definition bytes through that view in a blocking task. |
| `chat/` | TUI chat turn lifecycle. See `chat/AGENTS.md`. |
| `ops/` | Socket op handlers. See `ops/AGENTS.md`. |
| `tests.rs` | Integration tests for supervisor internals: channel losslessness, chat gremlin reuse, model resolution, artifact reads, env fallback, compaction, etc. |

## Architecture

### Daemon lifecycle

1. `gremlins serve` calls `run_supervisor`, which binds the Unix-domain
   socket, initializes the event bus and connection counter, and enters the accept loop.
2. Each connection spawns `handle_connection`, which reads JSON-line
   requests, dispatches via `dispatch_op`, and writes JSON-line responses.
3. Session-bearing connections (`handle_session_main`) additionally spawn
   the session listener and dispatcher for sideline sockets (log, watch,
   input).

### Chat identity allocation

`RunRegistry::reserve_chat_id` subscribes a distinct transient scan set before
submitting one blocking `state::occupied_families("chat-")` scan. The set starts
with outstanding pipeline IDs. One private synchronous allocation mutex owns
outstanding fresh pipeline/chat IDs and active scan evidence: installing a
pipeline reservation records its ID in every then-active set in that same
mutation. Release never erases those observations, since even failed setup may
have created a directory. Each scan detaches only its own set on selection,
failure, cancellation or unwind. There is no historical cache, rescan or extra
probe; scan failure consumes no sequence value.

After scan success, selection retains the checked monotonic sequence, lowercase
hexadecimal spelling, validation and persisted skips. Every candidate pins live
absence under the run-map read guard, then synchronously checks its scan evidence
and outstanding reservations and installs chat exclusion before releasing either
protection. Subscription survives all skips and awaits. Lock order is map then
allocation; never take the map from the coordinator. Never hold the allocation
mutex across I/O, suspension, events, actor calls or destruction of a hold that
re-locks it. Unrelated launches do not wait for a scan.

Allocation returns a non-cloneable `ChatReservation` with issuer, borrowed ID and
a private shared allocation lifetime, not writable authority. Last-drop removal
is synchronous. Holds share only registry-local allocation state, never retain
the registry, and form no ownership cycle. Idle advertisement takes no ID gate,
disk entry or membership. Session installation checks issuer and replies report
only the ID; reservations cannot be reconstructed from text.

Daemon pipelines use `Gremlin::prepare_daemon`: Gremlin validates and generates
candidates, then asks `claim_pipeline_candidate` to reject known reservations
before waiting, acquire the original exact inactive claim and atomically recheck
allocation at installation. An opaque non-cloneable `PipelineClaim` contains
both protections. Gremlin derives the creation ID from it and shares exclusive
physical creation and assembly with standalone `Gremlin::init`. Live/allocation
collisions and disk `AlreadyExists` discard the candidate and draw again; other
creation errors propagate before workspace creation. Ephemeral creation reserves
no directory. Later setup failure does not purge an already created entry.

### Fresh chat admission and parking

After reuse/redrive resolution, the actor selects one unique non-cloneable
`ChatAttempt` for its outstanding reservation while retaining the advertisement.
Its private `ChatRevocation` holds a weak peer to the attempt's liveness marker;
dropping the endpoint revokes queued attempts, and dropping the attempt frees the
slot for retry. The reservation and each bound attempt internally share only
allocation lifetime; the weak revocation peer retains none. Thus an unadvertised
attempt excludes pipelines even after its supplied reservation is dropped,
through gate waits, setup and prepared parking or rejection. Successful insertion
installs membership before the final allocation hold can disappear. Revocation
grants no authority, and unadvertised failure grants no retry entitlement.
No usable attempts coexist. Matching removal, retirement and
session loss invalidate selection; marking closed revokes pending authority and
prevents parking but preserves the advertisement by itself. Setup failure retains
the same advertised ID, even after a checkpoint write, until successful initial
parking consumes it. A stale reply cannot clear newer authority.

Only genuine selection absence allocates again. The actor binds that reservation
as a pending unadvertised attempt before construction, without startup advertising
or early input ownership. Failure grants no retry entitlement. Mailbox loss,
rejection and revoked selection are `session closed`, never absence or a reason to
try another ID in the request; allocator and constructor diagnostics remain intact.

Outside the actor, the issuing registry consumes the attempt into
`ClaimedChatAttempt`, taking the exact inactive ID claim and rechecking authorization
after waiting. Gremlin checks it again immediately before synchronous initialization.
`Gremlin::init_chat` consumes this chat-specific authority and returns `PreparedChat`,
which keeps worker and original gate inseparable. Only the registry's zero-data
witness can unpack it; only the session's zero-data witness can bind attempts or
invoke production fresh registration. No registry fields or session handle cross
these witness boundaries.

Chat submits the preparation and proposed `ChatGremlinHandle` in one fresh-only
mailbox request, transferring the gate. The actor requires the exact pending
identity, still-owned advertisement when applicable, eligible open/non-retiring
session, matching handle ID and vacant parked slot. It may await the registry map,
never acquire an ID gate. Registry registration verifies issuer, claim and worker
identity and rejects occupied membership under its insertion write lock before
stale-invocation clearing, policy activation, channel setup, terminal transfer or
any event. The incumbent is never replaced or stopped.

From live setup through insertion, one correlated chat `RunStarted` and guard
downgrade there is no suspension. An opaque `ChatParkingLease` pins membership and
the original gate through synchronous actor parking. The actor installs ownership
for an unadvertised launch, parks, consumes matching reservation/attempt and stores
the handle with its exact registered token together; there is no second acceptance
or later handle publication. It releases lease and gate before replying or waiting.
Rejected/undelivered preparations drop without live setup or orphan publication.
Removal before commit prevents registration; removal after commit sees fully owned
live state. Control stop serializes behind all initialization writes on the original
gate, which never spans a turn, retirement, driver wait or stop call.

Chat owns the bounded prompt channel, persistent token, finished flag and driver.
A chat-owned handoff task awaits the commit decision and starts exactly one driver
on acceptance, none on rejection, independently of the requesting wire waiter's
survival after submission. The actor never waits for a task requiring that actor,
and no mailbox await holds the run map.

Redrive is a separate existing-worker operation: existing live membership without
active producers keeps its backing, accounting and log, clears stale invocations
and swaps cancellation. The registry returns a redriven worker carrying private
pinning identity and a separate, non-cloneable exact-registration cleanup ticket.
The actor consumes the redriven worker to pin that identity and atomically parks
with the new handle only under existing session ownership; it never receives stop
authority, adds ownership or consumes a reservation. The chat-owned handoff retains
the sole cleanup ticket outside the mailbox. Acceptance drops the ticket without
stopping; rejected or undelivered return consumes it to await exact
`stop_registration` with plain effects, independently of the requesting waiter.
No fresh ID lookup can stop a successor. Ordinary
`ReinsertGremlin` checks live membership, eligible ownership, worker ID and vacancy
under its lease; it cannot perform initial parking. Handle operations outside these
commits can clear, get, take or cancel-if-matching, never unconditionally install.

### Run map

The shared `RunRegistry` owns a lock-protected `HashMap<String, RunHandle>`
and is the single source of truth for running gremlins. It also owns the
connection counter, in-flight stop count, per-id locks, chat-id sequence,
registry-local fresh allocation coordinator and pending-output scopes.
`stop`, `resume`, and `rm` hold a non-cloneable per-ID claim for the whole
operation; snapshot refresh uses the same serialization. The registry alone
constructs claims, binding the exact map key to the owned mutex guard after
releasing the lock-table lock before waiting.

`Gremlin::id() -> &GremlinId` borrows the worker's fixed construction identity,
paired with its backing for the worker's lifetime. The borrowed validated value
is not authority to open a run, an inactive-run claim, or live registration
identity. The registry alone owns claims, gate exclusion and registration identity.
At registration, it checks independently supplied IDs against the worker’s ID.
For a child, the receiving registry also verifies that it issued the claim itself.
Live operations retain their registration-identity checks.

Writable reconstruction requires `Gremlin::open_claimed(&claim)`. The owning
registry's `Arc` issues the non-cloneable `InactiveRunClaim` through
`RunRegistry::claim_inactive_run(id)`, checking inactive membership while holding
the exact ID mutex. The token privately retains both the guard and issuer; IDs
and raw ID locks cannot authorize an open. Callers retain one claim through
snapshot/artifact publication, removal notification, resume registration, and
recovery reloads, dropping stale workers before reopening. Private Gremlin discovery
selects ordinary persisted backing: state resolves scoped test registrations once,
or supplies physical family observations; Gremlin retains the greatest full leaf
key whose raw string ID exactly matches the requested ID. Owned registration
absence and errors are final. Required, optional and editable lookup share that
ranking without exposing backing or locations to supervisor callers. Clean recovery
keeps its worker; recovered state requires exactly one fresh claimed open under the
same claim. Published successors transfer directly and are never reselected.

Parallel children acquire the same checked authority before preparation. Both claim
types remain non-cloneable: only the original owned mutex guard is privately shared.
The borrowed `InactiveRunClaim::scope_preparation` polls the existing fresh or restored
preparation future inline under an opaque storage lifetime, including commands,
admission, rewind, cursor entry and awaited setup-failure cleanup. The erased guard
hold has no identity, worker access or registration authority. Dropping preparation
still cancels it normally; the exact-ID mutex unlocks only when the original claim
and every submitted-work hold are gone. There is no second acquisition or lookup.
The scope ends before completed-child publication, awaited registration, result waits
or later launches. The original claim alone covers completed-child publication or
transfers with the prepared worker to `launch_claimed_child(claim, gremlin)`. Launch
consumes it and rejects a mismatched Gremlin identity or issuing registry. Workers
and launch tickets retain no preparation hold. Waiting for the claim remains
cancellation-biased rather than stalling behind another owner. Standalone parallel
execution shares the same registry for claims and launches, including nested
children. Registration hands exclusion to live membership and releases the claim
before callers await child completion.

Child launch returns separate authorities: a launch-bound `ChildStop` retains
exact registration identity (the fresh `aborted` Arc), while `LaunchResult` is
observation-only and keeps both receivers private. Child stop/reap uses that retained
capability, never a fresh ID lookup. Stop identity does not authorize terminal
workspace joins or teardown. Parallel schedulers assign unique launch
tickets and retire running entries by ticket, not reused child IDs; stale
completion must not discard a successor's stop capability.

Child transport is narrow: `LaunchResult` keeps both receivers private.
`current_status()` clones a read-only status snapshot; consuming `wait()` gates
its optional `ChildResult` on a terminal watch notification or disconnection. Executor completion
queues `Gremlin::into_child_result(ticket)` before registry cleanup, preserving the
existing ownership and send order without handing a writable Gremlin to the
parent. The queued result cannot escape while the watch remains live and nonterminal,
even if stop already removed membership but is still joining producers or draining
writers. A disconnected nonterminal observation never authorizes success or outputs.
An aborted executor can close the result channel, so terminal wait returns `None`
rather than hanging. Stop never waits for this transport: it aborts and joins the
task before publishing, preserving a queued workspace when send won the race.
The child capability supplies assessment, terminal cursor observation, a named
single-child join and consuming guarded cleanup; it exposes no workspace path,
runtime or store.

Each private exact-ID gate couples its Tokio mutex's replaceable weak generation
slot with a retained busy watch signal, initially false. The slot is briefly
accessed through a synchronous interior lock for shared borrows. A shared private
guard hold pins the outer gate as well as its owned mutex guard, releasing the
mutex before that pin. Only a registry-issued inactive claim can retire or issue a
generation. Issuance uses fresh allocation identity, never attempt text, checkpoint
data or a counter.
A noncloneable `ChildWorkspaceTicket` retains that identity, exact key, issuing
registry and original gate, not its guard. Neither the slot nor gate table owns a
ticket or registry. Tickets, queued waiters, guards and submitted storage holds
pin the same gate against pruning; no historical table is kept.

Launch issues a ticket under the original claim after issuer/worker checks and
before execution, passing it with the child sender through `spawn_run_task`'s
optional child transport. Top-level launches have no such transport. Restored
completed and terminal children issue their tickets under the preparation claim
before publication or release. Result conversion checks the ticket's worker ID
and binds it privately to teardown; waiting or retrying an old result cannot
mint new authority.

Every join and cleanup attempt reacquires the ticket's original gate, compares
the current identity by pointer and checks absence from the issuing live map
under that gate. Mismatch or live membership grants nothing. The map is released
immediately; only an opaque `ChildWorkspaceLease` escapes, retaining the actual
guard. Its scoped inline future drops commands and captures under exclusion,
including cancellation. `state::contracts::storage_work_scope` gives outstanding
submissions only an erased guard lifetime, not ticket or registry authority.
No map, gate-table or slot lock spans commands; no second ID, parent wait or
reacquisition of the held gate is allowed under a lease.

Only successful ticket validation and live absence under that mutex publish busy,
before any authorized join or cleanup effect. RAII clears it under exclusion after
the protected future and captures drop, including cancellation, unwind and an
unused lease. Submitted work surviving the lease still retains ordinary exclusion.
The registry's distinct daemon admission subscribes to the pinned gate before
checking busy or queuing one mutex wait. It rejects current busy and overlapping
transitions, including for requests already queued before the operation; it checks
unseen transitions again on acquisition and never executes rejected work later.
Snapshot, artifact put, ordinary/stage resume, removal/purge and control stop can
therefore return `gremlin {id} is busy with child workspace commands` to any caller
targeting that child, not just the hook itself. The registry alone owns the signal,
queue and error decision; handlers only propagate the owned error. Internal claims
and waiters still queue normally on the same gate. Stale tickets, execution,
sibling waits, the interval between join and cleanup and unrelated gates do not
signal busy. This is same-registry protection, not cross-process coordination.

Parallel attempts configured joins best-effort for retained nonempty workspaces,
including failed children. Stale authority warns with group and child and skips
only that join without changing the group outcome. The lease precedes command
setup and parent log opening and spans stream close. Leases end before the next
child or group finalization. Only successful durable finalization allows cleanup,
which obtains a fresh lease independently of any join. Stale cleanup skips the
entire teardown, including closed marker, logs, hooks and persistent workspace or
scratchpad mutation. Group or finalization failure never cleans children.

Owners report handoffs through named claim operations, not gate acquisition.
Resume retires after validation/planning immediately before ordinary publication
or entering claimed rewind publication; fork after ID/model validation before
workspace creation or destination staging; restored relaunch after cursor
eligibility before model edits, runtime preparation or marker removal. Removal
retires after successful authorized open, ordinary or purge. `PipelineClaim`
retires only after `create_launch_entry` wins; `ClaimedChatAttempt` retires after
authorization and ID validation before initialization. Once handoff starts, old
authority never returns on dispatch failure, cancellation, stop or finish. Thus
independent resume protects its workspace even after it finishes. Plain inactive
claims, opens/views, snapshot/artifact writes, rejected resumes/candidates, disk
collisions, advertised reservations and chat redrive do not revoke it.

Resume uses `RunRegistry::resume_run`: acquire one exact-ID `InactiveRunClaim`,
reject live membership before config/storage access, then lend it to
`Gremlin::prepare_resume_claimed`. Gremlin owns config, recovery, one full
expected-state snapshot, eligibility, committed definition/model interpretation,
cursor validation and rewind planning. Ordinary resume uses the private Gremlin
definition publisher on its retained backing. Explicit-stage rewind awaits
`StateStore::begin_namespace` once on the exact borrowed predecessor, receiving
an opaque `ProtectedNamespace`. Only the private authorization child drives
Gremlin's synchronous recovery decision. Disk retains one writer lock through
journal evidence, settlement and the paired post-settlement checkpoint capture;
only success yields `LockedNamespace`, with no capture on settlement failure.
Explicit recovery likewise begins with mandatory `begin_checkpoint_recovery` and
an opaque `ProtectedRecovery`; storage supplies physical operations, not run-field
interpretation. Gremlin compares
the entire checked planning projection, replaying only the committed prefix, then
consumes that same storage capability to publish a complete successor. Read errors
and conflicts fail without retry or a release/relock gap; storage compares no plans.
Storage's protected admission remains separate from ordinary discovery: journal and
latest-attempt validation stay under the writer lock, including recorded identity,
namespace naming and numbering, canonical parent/root checks and exact predecessor
checks before replacement or hidden staging. No registration lookup substitutes
for those protected checks.
Filesystem protection holds physical exclusion through recovery, reads and promotion;
memory protection pins identity, checkpoint and observed prefixes behind a shared
publication gate and atomically revalidates them at selection despite ordinary edits.
Gremlin hands resources directly to the worker built from the returned backing,
without reopening or awaiting after selection. The registry retains the unchanged
claim through preparation and registry-private checked top-level insertion, with no
detached wrapper or lock reacquisition. The handler only
validates/decodes wire fields (including typed `ResumeModelInput`) and formats
the returned stage or owned error; no writable Gremlin, store or claim returns.

Artifact puts call `RunRegistry::put_artifact`, which acquires that claim and
rejects registered runs before opening backing, even if disk says terminal.
It transfers the shared checked `InactiveRunClaim` directly to
`Gremlin::put_claimed_artifact`. Only the registry can construct this authority;
Gremlin borrows its identity to open persisted backing without runtime setup or
recovery, checks `done`/`stopped`, validates the URI, and publishes through
Gremlin's private binding publication owner on the same borrowed backing with
`content.as_bytes()`, retaining the exact claim across the entire awaited placement
and registration. Storage's `place_bytes` returns an opaque binding without registry
access; Gremlin reserves the exact destination afterward and submits one protected
edit. Placement can survive a later conflict, failure or cancellation; handlers do
not interpret the returned binding to choose a backend.
Handlers receive only the path or an owned error string, never storage authority.

Explicit binding conflict/reconciliation policy belongs to private
`gremlin/binding_edits.rs`, not supervisor or storage. One registered blocking job
acquires `CheckpointDestination::lock_registry`: strict base then raw checkpoint,
without history, under registry-then-checkpoint locks on disk or the exact memory
data mutex. Gremlin computes final images and consumes the guard synchronously;
no await, callback edit, second observation or unlock/relock is involved. Storage
owns slot identity, encoding and final original-lease admission. Existing output
object cells become final strings or null tombstones without new override keys;
missing/non-object outputs leave checkpoint bytes completely alone.

Ordinary child preparation stages one relocated map with an already reserved
writer and the exact prepared box. Gremlin immediately submits whole-map replacement
and reconciliation, requiring both checked destination reads even on reused disk
storage, before distinct initialization and worker handoff. Disk reserves while
sharing source writers, then gives future child operations an independent group;
the reserved destination clone retains the identical root and source registration
through drain. Fresh memory destinations reserve only on their own group. Hidden
rewind seeding instead installs its selected map with no checkpoint in a separate
registered hidden-destination job; successor promotion and claim ownership are unchanged.
None of those separate drain groups is destination exclusion. State captures opaque
scoped lifetimes on the submitting side before any covered physical blocking queue,
including independent destination placement and flock acquisition. A queued or
running job retains them even after the caller disappears. Captures release before
the ordinary drain permit, followed by the lifetime hold; a returned result transfers
the hold into its completion so abandoned values (including locks and temporary
backings) are destroyed first. Normal delivery unwraps inside state without leaving
a hold on the returned value or writer group. Nested retained-checkout ownership
keeps nonhistorical source files alive through the last detached copy. None of this
replaces original-lease admission: cancellation still rejects unadmitted work and
never interrupts already admitted registry/checkpoint installation.

Conversation finalize, clear and compact use the same Gremlin byte publication
owner while preserving their existing awaited cleanup and best-effort/fatal error
boundaries. Supervisor receives no worker backing handle and does not reconstruct
publication choices.

Snapshot refresh uses `RunRegistry::snapshot_run`, rejecting registered runs with
stop-first guidance even when their persisted status is terminal. It transfers
one checked `InactiveRunClaim` to `Gremlin::snapshot_claimed`, with no separate
target argument or lock reacquisition. Gremlin opens only the claimed identity,
captures the whole expected state, requires `done`/`stopped`, loads the recorded
source with overlay config and model override, and serializes it before conditional
publication. It retains authority through success or failure, never retries stale
state, clears completion, initializes runtime, or recovers resume. Only the recorded
path and serialized byte count return to the handler after successful publication.
The handler owns ID validation, global config initialization, and wire responses.

Removal uses `RunRegistry::remove_run` and the same checked inactive-run claim.
The registry lends that authority to `Gremlin::remove_claimed`, which opens only
its identity, loads cleanup commands without runtime initialization, and consumes
the run in teardown. The registry retains the claim through cleanup and emits
`RunRemoved` once before unlocking. Rejection and open failures emit nothing.
Both CLI `rm` and `clean` require this daemon operation; neither cleans locally.
Each `RunHandle` carries:
- A cancel token and abort flag
- The tokio task handle
- A `watch::Sender<RunState>` for status broadcasts
- One non-cloneable `TerminalOwner` retaining registered backing and terminal authority
- An `InteractiveHandle` for observation and exact execution inbox lookup
- An optional shared `BackgroundCommands` table (session chat only)

Fresh pipeline control receives opaque `PreparedPipeline`, never a worker/claim
pair. Its consuming `save_options` calls the worker's `save_launch_options` with
the finished command and typed level; success alone yields `ReadyPipeline`.
Failure returns the still-bound preparation for control to await consuming
`cleanup_failed_options()` before the existing persistence-error reply, without
policy activation, receipt, event or task. Gremlin fixes purge internally under
the original `PipelineClaim::scope_preparation`, retaining gate and allocation
through submitted storage work that outlives a cancelled waiter.
Abandonment destroys an unregistered worker before its protections.

`launch_ready_with_outcome` consumes only readiness and retains it intact while
waiting for the map. Only its registry-private witness can unpack readiness.
Resume instead transfers its original inactive claim to private `launch_checked`;
it adds no fresh allocation, options edits or first-launch receipt. Both reach
`insert_top_level`, which requires the issuing registry, matching fixed worker ID
and vacant membership under the insertion write guard before `launch_common`.
Invariant failures return errors without replacing or cleaning an incumbent,
retrying after writes, panicking or reporting a successful ID. No production
worker-only top-level registration exists; checked fixtures transfer matching
original inactive claims through the same insertion. Child and chat registration
remain distinct.

Under that guard, live setup synchronously activates persisted policy, installs
channels and the lossless run-prefix subscription, transfers `TerminalOwner`,
spawns the go-gated task, inserts membership and installs the optional first-launch
receipt. No suspension occurs from setup through unlock, one correlated
`RunStarted`, release of fresh allocation and original gate, and go. Cancellation
while waiting for the map starts nothing. Never await completion under exclusion
or reacquire the original gate.

After `setup_gremlin_channels` installs interactive channels and the run log,
`launch_common` asks Gremlin to transfer one `TerminalOwner`, before
worker dispatch or chat parking. Gremlin defines this non-cloneable owner and
its persistence policy. The registry keeps no separate writable backing carrier.
The owner retains the exact backing store, the shared lazy
accounting `OnceLock` (so a later-created collector is still covered), and the
same run log. Membership retains it even when abort destroys the worker; no
returned worker or child-result transport is required to finish. Lifecycle uses
only the internal `drive_registered` entry, which asserts that authority was
transferred. Its borrowed execution body returns the execution and accounting-cut
results separately, preserving lifecycle's panic handling, bail precedence and
final accounting barrier. Registered tasks never call public `Gremlin::run`.

The direct `Gremlin::run(self, …)` API consumes the worker and asserts that its
authority has not transferred before setup or writes. After the worker cut it
moves the accounting slot and optional log into the same `TerminalOwner`. Its
`DirectRunResult` retains the exact read backing and temporary workspace owners,
not the worker or terminal authority. Preparation and root-cursor errors drain
and close started direct resources without publishing terminal state, preserving
the primary error and chaining any close failure. Setup failure before transfer
uses Gremlin's `publish_setup_failure`, not a raw-store publisher. Gremlin owns
run-error recording and persistence; the registry owns diagnostic terminal events.

Chat turns hold a shared admitted lifetime from setup through terminal cleanup,
not just stage execution. Registry admission atomically checks live membership
and cancel-token identity and grants exclusion against stop; an ID alone is not
authority. Stop cancels producers before waiting on the admitted-lifetime barrier,
so blocked setup and execution can wake and release their lifetimes.

Live stop entry points operate on the owning `Arc<RunRegistry>`. Plain
`stop_run` and supervisor-only `stop_for_retirement` first snapshot the
registration under a short map read, retaining its fresh `aborted` Arc as identity,
not its boolean value or replaceable cancel token. Child stop/reap instead uses
`ChildStop`, bound to that exact Arc at launch insertion; it never snapshots a
possibly newer registration by ID. Release the map before awaiting the exact-ID
gate, then compare identity with `Arc::ptr_eq` and remove only that registration
under one map write. Initial direct absence and stale child capabilities are
no-ops, without waiting for a future launch. Disappearance or replacement while queued is a lost race: it
never permits stopping a successor, inspecting disk or reaping.

Control intentionally targets the ID after waiting for any resume. Its
`stop_for_control` uses busy-aware admission to take the gate once and returns an
owned error on conflict, before `take_stop`, persisted edits or scheduling effects.
`handle_stop` immediately formats that failure with `error_response`, never as
absence, orphan handling or success. Session/global chat relinquishment and turn
draining still precede this admission, outside the gate. Admitted stop uses the
shared removal path without a pre-wait snapshot or reacquisition. Only control's
failed removal authorizes binding that same guard and issuing Arc into
`InactiveRunClaim` for synchronous `Gremlin::stop_orphan_claimed`. The opaque
`GuardedControlStop` exposes only a
borrowed outcome and retains the original gate through response construction.
Live errors, task failures and abandoned waiters never become absence.

Winning removal increments private in-flight stop work under the map write
lock, before absence can be observed. With no further await, the registry
releases the map, sets `aborted`, cancels the installed token, aborts the
executor, and transfers the entire handle, exact gate and registry lifetime to
a registry-owned Tokio task. Cancellation before winning leaves no queued stop;
after winning, dropping the waiter abandons only answer delivery, not cleanup.
The task retains exclusion through publication and required live effects.
Direct, child and retirement gates are released there, not by consuming a
possibly unpolled result. Control alone transfers its original gate with the
outcome; abandoned delivery releases it after cleanup. Unexpected cleanup-task
failure is surfaced to a waiting caller, never reported as success or absence.

Daemon idleness requires zero connections, an empty map and zero in-flight
stops together while observing membership under the map read lock. Both fast
and contended `check_idle` paths use this predicate; contention retries and
repeated notifications remain meaningful. A private lifetime guard decrements
stop work exactly once, including on unwind, and rechecks idle when cleanup
drains independently of receipts or result consumption. The counter is work,
not membership: no fake connections or waiting clients preserve liveness.
The accept loop rechecks `is_idle` on shutdown hints and listener recovery.

Persisted stop requests only the editable checkpoint selected by private Gremlin
discovery for the same inactive claim, never a general store capability.
Gremlin owns literal terminal eligibility and matching string-ID checks; terminal
reads need no writer lock. Nonterminal edits strictly reread under continuous
storage protection, preserving the latest siblings while changing only status and
end time, with no second terminal decision. Gremlin owns ordinary selection; storage
owns exclusion and exact-byte atomic replacement, not lifecycle
policy or durability here. This path has no worker, recovery, marker, live finish,
model lookup, client reap or notification. Control only formats the typed outcome.

The registry-owned stop task joins the already aborted executor, recording
non-cancellation join errors, then joins every admitted chat producer. Never join them under the map
lock: completion callbacks also acquire it. Stop then stops table-owned commands.
The table signals every process group before awaiting any pump; pumps reap,
drain output, and close streams. Only after these joins does the retained owner
establish an extra accounting cut through the shared lazy collector. Immediately
before consuming finish, stop captures the owner's current recorded model using
its string-read semantics, without constructing a client. Consuming
`TerminalOwner::finish` drains store writers, including abandoned queued/running
binding edits and hidden payload/install work, releases its accounting slot,
closes/joins the run log, removes the registered run log-level override even if
close fails, and invokes Gremlin's private publisher exactly once:
validate the checkpoint's string ID against its owning run on the exact retained
backing, then conditionally replace the full checkpoint with terminal fields and
cleared active invocations. The original `attempt`, `status`, `exit_code`,
`ended_at` and `active_invocations` are guarded, including missing versus null.
Only explicit version conflicts trigger fresh reads and merges of unrelated
sibling edits; guarded-field changes fail. Marker absence is checked before each
write; only `Applied` permits marker-last `publish_blob_if_absent`, requiring
`true`. Errors never retry, including uncertain durability and marker failures
or `false` collisions. These separate writes are not atomic: terminal fields,
even `exit_code = 0`, may remain committed without a marker.
Registration precedes blocking-pool queueing and the original lease is checked
before a queued job runs, after protection acquisition, and immediately before
mutation. Future abandonment denies admission, not an already admitted write.
Owned destinations, temporary roots and other captures outlive the job's work and
are released before its exact shared drain permit; join errors retain the scheduler's
mapping. Drain waits without permanently closing admission. Disk registry and
optional checkpoint replacement have no cancellation point between them after
admission; storage errors propagate without rollback even after partial persistence.
Session teardown and chat replacement
use this same stop path, so old commands cannot survive into a replacement chat.
Registered close failure is logged externally and alone does not alter the exit
or fail publication. The typed finish result retains publication failure separately
from direct accounting/close errors; the registry uses the exact publication
result to resolve receipts. Publication failure never skips cleanup or restores
live membership: watch receives
`stopped`, and any first-launch receipt receives `Failure`, not `Stopped`.
`stop_run` keeps `Option<StoppedRun>`: initial absence and lost races return
`None`; a winning live stop returns `StoppedRun::Published { model }` or
`StoppedRun::PublicationFailed { model, message }`. Publication failure invokes
`terminal_publication_failure` exactly once for its diagnostic and correlated
failure event. Closed watch, receipt or result receivers never skip effects.

Live effects are fixed privately by the registry entry point, not callbacks or
caller flags. Plain stop neither reaps nor emits success. Launch-bound `ChildStop` cleanup
reaps once on either publication outcome, without a success event. Control and
live retirement reap once on either outcome, then emit one correlated
`RunStopped` only for `Published`. All use the captured model verbatim, even
empty, without reopening by ID; lifecycle owns parsing, the empty-model skip,
warnings and `reap_all`. These effects finish inside the task before returning
an answer, independently of the caller's lifetime. Control only translates its
borrowed outcome: published live replies `stopping`, failure returns its
diagnostic, and persisted replies remain distinct without live effects.

Session retirement immediately withdraws the advertisement and revokes pending
selection, but transfers the reservation into the retirement job. The job retains
allocation exclusion through delayed scheduling, previous-retirement and turn
waits, and every stop/reap call, releasing it after parked workers on completion
or when the job is dropped. Retirement retains validation, sequential order, and
parked workers until all retirements settle. It delegates
each valid ID to `stop_for_retirement`; publication failure does not interrupt
the rest. Only initially absent retirement permits the registry's best-effort
`GremlinView::from` recorded-model reap. It acquires the ID gate, rechecks absence
under the map read lock, skips a newly registered run, releases the map before
inspection and holds the gate through reap. Missing/unreadable state is skipped;
this exception performs no persisted mutation or success event. Lost identity,
live failure and empty live model never trigger it.

Lock order and waits: never await an ID mutex while holding the map, join stop
work under the map, or wait for another ID under a stop gate. Session/global
chat relinquishment and turn waits precede `handle_stop`. Global control uses
`stop_session_chat_gremlin`; a session stop preserves local removal/take/drain and,
when local removal finds no owner, uses that same helper against the daemon's actual
shared `SessionRegistry` before its single `handle_stop` call. Session listener,
main connection and dispatcher carry this registry for owner lookup only. Snapshot
handles before awaits; never wait under either map or the ID gate. Replacement and
teardown waits stay outside the session loop and ID gate. Admission, token
restoration and guarded parking retain their existing identity checks. Lost-worker
self-stop releases admitted producers first and signals turn completion afterward;
live cleanup must not wait for that turn-done signal. Both parallel `join_all`
cleanup paths still await child stops, but each already-taken child finishes
independently if its parent disappears. Stop aborts/joins the executor, not its
inline child-stop futures or child-result transport.

The `RunLog` worker owns the lossless bus subscription and lazily opens the sole
run log append stream for a nonempty batch. It batches queued durable appends
and nonusage display records; usage bus events are skipped. Display-only batches
flush; batches containing `durable_append` bytes sync once before acknowledging
all append callers with the batch result.

Batch errors are nonsticky: the writer is dropped and the next nonempty batch
retries opening, without replaying the failed batch. The worker warns once per
failure streak, resetting suppression after a successful nonempty batch. Close
reports final stream close errors, not earlier batch errors.

`executor/accounting.rs::AccountingCollector` owns the lazily loaded
`NativeJournal`. It validates and prepares usage, sends accepted bytes through
`durable_append`, projects usage, and emits committed totals. Its flush barrier
drains queued usage and checkpoints the journal. Only collector accounting
failures remain sticky at later barriers; errors invalidate the cached journal
so subsequent work reloads persisted state.

Close is clone-safe: the first caller stops admission and queues close after
admitted appends; all callers await the same worker completion. The worker
unsubscribes, drains queued display events, closes the stream, then completes.
Join this completion during normal, stop, and kill cleanup; terminal and
finished-marker ordering remain unchanged.

Before appending to an unterminated log, `RunLog` preserves the tail and writes
`!\n`. This invalidates the torn record instead of letting a bare newline commit
valid but unterminated JSON. The seal shares the batch's flush or sync; it is
not synced separately.

Normal workers establish the accounting barrier before
`RunRegistry::handle_run_finished`; unlike stop, normal registry finish needs no
extra collector cut. Completion acquires the map write lock and removes the
winning entry first, retaining that same continuous lock through consuming owner
finish (writer drain, log close/join, terminal publication) and resolving the
launch receipt, even on publication failure. Only then does it release the lock
before publishing watch state and the terminal bus event. No observer can acquire
the map lock and treat the removed run as inactive while persistence is pending.
Successful publication preserves the execution outcome (including bail); failed
publication forces watch `stopped` and launch receipt `Failure`, even for success
or bail. The registry owns the single diagnostic `RunFailed` event for publication
failure, emitted outside the map lock; consumers must not emit a second failure
or `RunStopped`. Normal completion emits its usual terminal event only after
successful publication. If stop already removed the entry, completion is a no-op;
the registry-owned stop task owns publication, cleanup and the entry point
selected live effects.

### Op dispatch

`dispatch_op` routes by the JSON `"op"` field:

| Op | Handler | Module |
|---|---|---|
| `launch` | `handle_launch` | `ops/control.rs` |
| `stop` | `handle_stop` | `ops/control.rs` |
| `resume` | `handle_resume` | `ops/control.rs` |
| `rm` | `handle_rm` | `ops/control.rs` |
| `status` | `handle_status` | `ops/query.rs` |
| `artifact` | `handle_artifact` | `ops/query.rs` |
| `snapshot` | `handle_snapshot` | `ops/query.rs` |
| `model` | `handle_model` | `ops/model.rs` |
| `chat_model` | `handle_chat_model` | `ops/model.rs` |
| `compact` | `handle_compact` | `ops/model.rs` |
| `watch` | `handle_watch` | `attachment.rs` (connection handoff) |
| `input` | `handle_input` | `input.rs` (connection handoff) |
| `attach` | Rejected as retired on global and session sockets | `mod.rs`, `session.rs` |
| `chat` | `handle_chat` | `chat/mod.rs` |
| `create_session` | `handle_create_session` | `ops/mod.rs` |
| `session_stop` | `handle_session_stop` | `ops/control.rs` |
| `replace_chat` | `SessionTaskHandle::replace_chat` (session main socket only) | `session.rs`, `session_task.rs` |
| `background` | `handle_session_background` (session main socket only) | `session.rs` |

`replace_chat` replies `{ "type": "ok", "chat_run_id": "chat-…" }` after
retiring the old chat. It preserves the session id, main socket, listener and
auxiliary sockets. Retirement cancels the persistent chat task, waits for the
turn's done signal, removes/stops/reaps old run ids, then reserves a new id
without creating a run. `CompleteReplacement` carries the opaque reservation and
validates its issuer before installation; the reply reports only its ID. Retirement
revokes old advertisement and pending selection before draining. Closed/torn-down
sessions reject replacement.

### Session background control

`{"op":"background","action":"list"}` returns `commands`, including an
empty list before chat starts. Each row has `id`, `command`, `state` (`running`,
`exit N`, `killed`, or `stopped`), and numeric `duration_secs`: elapsed while
running, fixed at completion. `action: "output"` or `"stop"` requires `id`, a
full command ID or unique prefix, never a URI; replies contain `output` or
`message`. Unknown/ambiguous IDs fail rather than choosing a command.

Only the owning session's current chat table is accessible. Ignore any
request-supplied `run_id` as authority. Resolve the run via `get_chat_handle`;
the driver owns the gremlin outside the parked map during a turn. Read the
shared table from the registry without accessing or locking that gremlin.
Without a handle, return the reserved chat ID with the empty startup list.
Capture the chat identity before awaits
and return that `run_id` even if replacement happens during the operation, so
clients can reject stale results. This adds no global op or headless/Task
background ownership.

The table publishes run-level, turnless `BackgroundStarted` (ID, command, PGID)
and `BackgroundExited` (ID, command, state, duration) events. These never wake
the model or attach completion to an old turn. TUI `/bg`, `/bg <id>`, and
`/bg stop <id>` use this op; authoritative list refreshes reconcile the running
count after startup, lifecycle events, gaps/reconnect, and clear/replacement.
Retired-run events and stale replies must be ignored.

### Live-only passive watch

- `watch` uses a dedicated connection: `watched` comes before live frames.
  It does not load prior output or persisted tails.
- Delivery is lag-tolerant: explicit `lagged` records report gaps without
  backpressuring producers.
- History comes from the run's StateStore blobs, not watch. Operational log
  follow reads through `GremlinView::open_log()`; its live marker and exit reads observe completion
  without obtaining write authority or initializing recovery.

## Key invariants

- **`RunRegistry` is the only authority on liveness.** A gremlin is "live" iff
  it has an entry in the map. `contains_run` answers membership without reading
  state. `get_run_view` asks `TerminalOwner` to capture owned identity and shared
  exact backing under the run-map lock without storage reads, status construction
  or runtime setup. After releasing the lock it consumes that opaque read-only
  observation into a fallible-status `GremlinView` exactly once. Artifact and
  definition readers resolve registered backing first, returning it even if status
  validation failed, then fall back to `GremlinView::persisted`. Persisted opens
  return an optional view; the resolver returns a view or wire error, mapping
  absence to `unknown gremlin {id:?}` and outer read errors to `gremlin {id}: {e}`.
  Status queries separately use `GremlinView::from` for persisted status/error semantics. No read resolver
  obtains mutable store authority or reconstructs a `Gremlin`. Daemon views are
  `GremlinView<Result<GremlinStatus, RunError>>`: status errors do not prevent
  artifact or definition reads. Validated `GremlinView::from` keeps the default
  `GremlinStatus` parameter and infallible `status_view`.
- **Listings are observations, not opens.** Gremlin groups state-supplied catalogue
  observations by nonempty raw string ID, otherwise physical base or whole key,
  retains the greatest full key, then omits closed or empty winners without falling
  back. Status projects each survivor from that one object. Marker probes and the
  three independent display locations belong to state; no listing opens by ID,
  reads a blob, replays history, recovers, locks or writes.
- **Run completion must reach registry cleanup.** Every normal task exit
  reaches `RunRegistry::handle_run_finished`; winning stops transfer cleanup
  to registry-owned tasks, with reaping selected by the registry entry point. Both paths publish terminal state and release log
  subscriptions.
- **Session sockets are per-session.** Each TUI session gets a dedicated
  Unix socket (`<session_id>.sock`) for sideline channels (log, watch,
  input). The session id uses a `sess-` prefix to never collide with gremlin
  ids.
- **Chat gremlins are session-scoped.** A session owns its chat
  gremlins (in `session_task.rs::SessionState`). The driver takes a parked worker,
  waits for wake release if applicable, then obtains registry admission before
  conditionally installing the current turn. Installation requires eligible session
  ownership and a vacant turn slot. The admitted producer lifetime spans setup
  through cleanup; only the session actor acquires a separate live-membership
  lease during reinsert, checking eligible ownership, worker identity and vacancy
  before parking. Run-map token restoration and session turn clearing check token
  identity; stale cleanup cannot overwrite a replacement. Lost-worker cleanup
  releases all admitted lifetimes before self-stop, avoiding a wait on itself.
- **Display is not input authority.** Bus display/lifecycle frames carry identity
  and descriptive `stage_type`, never a writable capability. Agent type does not
  guarantee backend input support or continued liveness.
- **Control is exclusive per exact execution.** `RunRegistry::get_live_input`
  captures the interactive handle and its exact registered backing in one map
  lookup under one read lock. After releasing the lock, it consumes the local
  pending observation's status projection to classify only kind `chat` as
  chat; empty checkpoints, missing kinds and non-string kinds remain non-chat.
  Only a classified interactive handle escapes, never a store, view or run watch.
  The registry owns kind classification, not session authorization: `SessionState`
  owns the trusted chat IDs. The binder checks chat ownership before resolving
  any inbox or claiming control; global callers have no trusted chat set.
  `session_task::bind_global` and `SessionTaskHandle::bind_input` resolve that
  same registration's live inbox and claim canonical `(run_id, stage_run_id)` in `RunRegistry`; competing
  global/session input and targeted chat receive `controller_busy`. The claim's
  release/drop only releases ownership; session closure also releases its claims.
  A bound `detach` releases the claim immediately: `detached` acknowledges release,
  and the socket remains open to deliver outstanding final receipts. Neither
  detach nor disconnect sends resume or other controls.
- **Input commands are explicit.** A bound connection accepts only `message`,
  `pause`, `step`, `resume`, and `bail`; it cannot retarget a successor execution.
  Chat input requires the trusted owning session, not a request-supplied session id.
- **The domain event bus is global.** `gremlins::events::init_bus` constructs a
  single `Bus<EventKind>` on first access without starting background tasks.
  Subscribers filter by run id via `subscribe_run`. Log lines carry an explicit
  severity; the event layer does not forward them into the `log` crate.
  The generic `gremlins-magic-bus` crate has no singleton policy.

## Where to look for…

| You want to … | Look at |
|---|---|
| Add a new op handler | Add a function in the appropriate `ops/` sub-module, wire it in `dispatch_op` (`mod.rs`). |
| Change child preparation/launch/stop | `run_registry.rs::RunRegistry::claim_inactive_run` / `launch_claimed_child` / `ChildStop` |
| Change claimed resume | `run_registry.rs::RunRegistry::resume_run`, `../gremlin/resume.rs::Gremlin::prepare_resume_claimed` |
| Change the event bus | `gremlins::events` (`events/concrete.rs`: `init_bus`, subscriptions, emitters); generic routing in `gremlins-magic-bus` |
| Understand session lifecycle | `session.rs::run_session_listener` / `handle_session_main`; state in `session_task.rs::SessionState`, accessed through `SessionTaskHandle` |
| Debug a chat turn | `chat/turn.rs::run_turn` + `chat_handle.rs::ChatGremlinHandle` / `prompt_msg.rs::PromptMsg` |
| Understand passive watch / exact input | `attachment.rs::handle_watch`, `session_task.rs::bind_global` / `SessionTaskHandle::bind_input`, `input.rs::handle_input`, `run_registry.rs::ControllerClaim` |
| Read gremlin state for a query | `ops/query.rs::state_view_for_id`, `store.rs::resolve_view_for_id`, `RunRegistry::get_run_view` |
| Change socket/lock protocol | `supervisor` delegates to `crate::executor::socket` |